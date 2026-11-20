import java.util.concurrent.atomic.AtomicLongArray;

// counts of values in 1 ms buckets from 0 to 120 s (more goes in the last bucket), for latency percentiles.
// copy of consumer-v3/src/main/java/Histogram.java (the client uses it in histogram mode, see RunStats)
// record() is lock-free, so many threads can share one (the DB writers; the client's sender threads)
public class Histogram {
  private static final int MAX_MS = 120_000;
  private final AtomicLongArray counts = new AtomicLongArray(MAX_MS + 1);

  public void record(long ms) {
    counts.incrementAndGet((int) Math.max(0, Math.min(ms, MAX_MS)));
  }

  // {count, p50, p95, p99, max} of what was recorded (nearest rank, -1 if nothing); reset empties it, bucket by
  // bucket with getAndSet, so nothing recorded meanwhile is lost
  public long[] summary(boolean reset) {
    long[] copy = new long[MAX_MS + 1];
    long total = 0;
    int max = -1;
    for (int i = 0; i <= MAX_MS; i++) {
      copy[i] = reset ? counts.getAndSet(i, 0) : counts.get(i);
      total += copy[i];
      if (copy[i] > 0) {
        max = i;
      }
    }
    return new long[] {total, percentile(copy, total, 50), percentile(copy, total, 95), percentile(copy, total, 99), max};
  }

  // "p50/p95/p99/max=3/5/9/14ms"
  public String line(boolean reset) {
    long[] s = summary(reset);
    return "p50/p95/p99/max=" + s[1] + "/" + s[2] + "/" + s[3] + "/" + s[4] + "ms";
  }

  private static long percentile(long[] counts, long total, double p) {
    if (total == 0) {
      return -1;
    }
    long rank = (long) Math.ceil(p / 100.0 * total);
    long seen = 0;
    for (int i = 0; i < counts.length; i++) {
      seen += counts[i];
      if (seen >= rank) {
        return i;
      }
    }
    return counts.length - 1;
  }

  // self-check: java -cp client.jar Histogram
  public static void main(String[] args) {
    Histogram h = new Histogram();
    for (int ms = 1; ms <= 100; ms++) {
      h.record(ms);
    }
    long[] s = h.summary(true);
    check(s[0] == 100 && s[1] == 50 && s[2] == 95 && s[3] == 99 && s[4] == 100, "1..100 -> 50/95/99/100");
    check(h.summary(false)[0] == 0 && h.summary(false)[1] == -1, "reset empties it");
    h.record(-5);
    h.record(10_000_000);
    s = h.summary(false);
    check(s[0] == 2 && s[1] == 0 && s[4] == MAX_MS, "out of range values go in the first/last bucket");
    System.out.println("Histogram self-check passed: " + h.line(false));
  }

  private static void check(boolean ok, String what) {
    if (!ok) {
      throw new AssertionError("Histogram self-check failed: " + what);
    }
  }
}
