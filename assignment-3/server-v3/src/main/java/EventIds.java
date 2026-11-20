import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

// time-ordered event ids (the UUIDv7 layout, RFC 9562; Java 11 only has random v4 ids). the first 48 bits are the
// unix time in ms, so ids made later sort after earlier ones and postgres' primary key index on swipes.event_id
// grows at its right edge instead of getting inserts all over a 68M-entry index.
// consumer-v3/src/main/java/EventIds.java is a copy (WriteBench makes the same ids as the servers)
final class EventIds {
  private EventIds() {}

  static UUID next() {
    ThreadLocalRandom random = ThreadLocalRandom.current();
    // 48 bits time | 4 bits version (7) | 12 random bits
    long msb = (System.currentTimeMillis() << 16) | 0x7000L | (random.nextLong() & 0x0FFFL);
    // 2 bits variant (binary 10) | 62 random bits
    long lsb = (random.nextLong() & 0x3FFFFFFFFFFFFFFFL) | 0x8000000000000000L;
    return new UUID(msb, lsb);
  }

  // self-check: java -cp WEB-INF/classes EventIds (or the consumer jar)
  public static void main(String[] args) throws InterruptedException {
    long before = System.currentTimeMillis();
    UUID a = next();
    Thread.sleep(2);
    UUID b = next();
    check(a.version() == 7 && b.version() == 7, "version 7: " + a);
    check(a.variant() == 2 && b.variant() == 2, "variant 2 (RFC 9562): " + a);
    long ms = a.getMostSignificantBits() >>> 16;
    check(ms >= before && ms <= System.currentTimeMillis(), "first 48 bits are the time in ms: " + ms);
    // postgres compares uuids byte by byte, i.e. as unsigned numbers: a later id must sort after an earlier one
    check(Long.compareUnsigned(a.getMostSignificantBits(), b.getMostSignificantBits()) < 0, "later id sorts after: " + a + " " + b);
    check(UUID.fromString(a.toString()).equals(a), "round trip through the string form");
    System.out.println("EventIds self-check passed: " + a);
  }

  private static void check(boolean ok, String what) {
    if (!ok) {
      throw new AssertionError("EventIds self-check failed: " + what);
    }
  }
}
