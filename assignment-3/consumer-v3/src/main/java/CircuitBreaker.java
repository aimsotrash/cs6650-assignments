// circuit breaker for the database (week 5 resilience), shared by all the DB writers.
//   CLOSED: writes go to the database; BREAKER_FAILURES failed tries in a row -> OPEN
//   OPEN: no writes are tried for BREAKER_OPEN_MS (batches go straight to the DB dead-letter queue), then HALF_OPEN
//   HALF_OPEN: one writer gets to try (the probe); success -> CLOSED, failure -> OPEN again
// so while the database is down the writers don't each wait out their retries against it, and the consumers keep
// taking messages (the leaderboard stays live)
public class CircuitBreaker {
  enum State { CLOSED, OPEN, HALF_OPEN }

  private final int failureThreshold;
  private final long openMillis;
  private State state = State.CLOSED;
  private int failures;
  private long openedAt;

  public CircuitBreaker(int failureThreshold, long openMillis) {
    this.failureThreshold = failureThreshold;
    this.openMillis = openMillis;
  }

  // may this writer try the database now?
  public boolean allow() {
    return allow(System.currentTimeMillis());
  }

  public void failure() {
    failure(System.currentTimeMillis());
  }

  public synchronized State state() {
    return state;
  }

  // the clock is a parameter so the self-check can move time
  synchronized boolean allow(long now) {
    if (state == State.OPEN && now - openedAt >= openMillis) {
      state = State.HALF_OPEN;   // this caller is the probe
      return true;
    }
    return state == State.CLOSED;
  }

  public synchronized void success() {
    state = State.CLOSED;
    failures = 0;
  }

  synchronized void failure(long now) {
    if (state == State.OPEN) {
      return;   // a late failure from a slow writer must not push the probe time back
    }
    if (state == State.HALF_OPEN || ++failures >= failureThreshold) {
      state = State.OPEN;
      openedAt = now;
      failures = 0;
    }
  }

  // self-check: java -cp consumer.jar CircuitBreaker
  public static void main(String[] args) {
    CircuitBreaker b = new CircuitBreaker(3, 1000);
    check(b.allow(0) && b.state() == State.CLOSED, "starts closed");
    b.failure(0);
    b.failure(0);
    check(b.allow(0) && b.state() == State.CLOSED, "2 failures of 3: still closed");
    b.success();
    b.failure(0);
    b.failure(0);
    check(b.state() == State.CLOSED, "a success resets the count");
    b.failure(10);
    check(b.state() == State.OPEN && !b.allow(500), "3 failures in a row: open, nobody may try");
    check(b.allow(1010) && b.state() == State.HALF_OPEN, "after the open time: one probe");
    check(!b.allow(1011), "only one probe at a time");
    b.failure(1020);
    check(b.state() == State.OPEN && !b.allow(2000), "probe failed: open again, the time starts over");
    b.failure(2010);
    check(b.allow(2020), "next probe after another open time (a failure while open doesn't restart the time)");
    b.success();
    check(b.state() == State.CLOSED && b.allow(2031), "probe worked: closed");
    System.out.println("CircuitBreaker self-check passed");
  }

  private static void check(boolean ok, String what) {
    if (!ok) {
      throw new AssertionError("CircuitBreaker self-check failed: " + what);
    }
  }
}
