import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;

// assignment 3, histogram mode (long runs like the 30 minute endurance test): instead of a RequestRecord for every
// swipe (about 40 bytes each, so 1 GB per 25M swipes and long GC pauses on the client), only per-second counts,
// per-second latency sums and one latency histogram. memory stays the same however long the run is
public class RunStats {
  static final int MAX_SECONDS = 4 * 3600;   // later seconds are counted in the last one

  private final long startMillis;
  private final AtomicLongArray okPerSecond = new AtomicLongArray(MAX_SECONDS);
  private final AtomicLongArray latencyNanosPerSecond = new AtomicLongArray(MAX_SECONDS);
  final Histogram latencyMs = new Histogram();
  final LongAdder requests = new LongAdder();
  final LongAdder latencyNanos = new LongAdder();

  public RunStats(long startMillis) {
    this.startMillis = startMillis;
  }

  // the attempt that finished a swipe (the one that worked, or the last one), like the records in normal mode
  public void record(long startMillis, long latencyNanos, int statusCode) {
    requests.increment();
    this.latencyNanos.add(latencyNanos);
    latencyMs.record(latencyNanos / 1_000_000);
    if (statusCode == 201) {
      int second = (int) Math.min(MAX_SECONDS - 1,
          Math.max(0, (startMillis + latencyNanos / 1_000_000 - this.startMillis) / 1000));
      okPerSecond.incrementAndGet(second);
      latencyNanosPerSecond.addAndGet(second, latencyNanos);
    }
  }

  public long ok(int second) {
    return okPerSecond.get(second);
  }

  // mean latency of the swipes that finished in this second, ms
  public double meanLatencyMs(int second) {
    long n = okPerSecond.get(second);
    return n == 0 ? 0 : latencyNanosPerSecond.get(second) / 1e6 / n;
  }
}
