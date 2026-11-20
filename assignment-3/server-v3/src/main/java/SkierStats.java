import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAccumulator;

// GET /skiers/{skierID}/stats, from the database (Q1, with Q3's resorts visited): runs, vertical and favorite lift
// per resort and day, and the totals. the database is behind the live leaderboard by the write-behind delay (queue
// lag + flush interval + write time), so "asOf" says how fresh the answer is: the skier's newest swipe in it.
// a caller that must see its own swipe passes ?after=<the eventId its POST got back>: see waitFor()
final class SkierStats {
  // favorite lift per resort and day: an index-only scan of the skier's entries in swipes_skier_lift
  private static final String FAVORITE_LIFTS = "SELECT DISTINCT ON (resort_id, day_id) resort_id, day_id, lift_id,"
      + " count(*) AS runs FROM swipes WHERE skier_id = ? GROUP BY resort_id, day_id, lift_id"
      + " ORDER BY resort_id, day_id, count(*) DESC, lift_id";

  // read-your-own-writes counters (this server only), shown in /metrics
  static final AtomicLong waits = new AtomicLong();      // requests with ?after=
  static final AtomicLong hadToWait = new AtomicLong();  // the swipe wasn't in the database yet at the first look
  static final AtomicLong gaveUp = new AtomicLong();     // still not there after READ_YOUR_WRITES_WAIT_MS
  static final AtomicLong waitedMsTotal = new AtomicLong();
  static final LongAccumulator waitedMsMax = new LongAccumulator(Math::max, 0);

  private SkierStats() {}

  static Map<String, Object> of(Connection c, int skierID) throws SQLException {
    List<Map<String, Object>> days = Db.rows(c, "SELECT resort_id AS \"resortID\", day_id AS \"dayID\", runs, vertical,"
        + " last_ts AS \"lastActivity\" FROM skier_day WHERE skier_id = ? ORDER BY resort_id, day_id", skierID);
    Map<String, Map<String, Object>> byDay = new LinkedHashMap<>();
    for (Map<String, Object> day : days) {
      byDay.put(day.get("resortID") + ":" + day.get("dayID"), day);
    }
    for (Map<String, Object> lift : Db.rows(c, FAVORITE_LIFTS, skierID)) {
      Map<String, Object> day = byDay.get(lift.get("resort_id") + ":" + lift.get("day_id"));
      if (day != null) {
        day.put("favoriteLift", lift.get("lift_id"));
        day.put("favoriteLiftRuns", lift.get("runs"));
      }
    }
    long runs = 0;
    long vertical = 0;
    String asOf = null;
    Map<Object, String> resorts = new LinkedHashMap<>();   // resort -> last activity there (Q3)
    for (Map<String, Object> day : days) {
      runs += ((Number) day.get("runs")).longValue();
      vertical += ((Number) day.get("vertical")).longValue();
      String last = (String) day.get("lastActivity");
      asOf = later(asOf, last);
      resorts.merge(day.get("resortID"), last, SkierStats::later);
    }
    List<Map<String, Object>> visited = new ArrayList<>();
    resorts.forEach((resort, last) -> {
      Map<String, Object> r = new LinkedHashMap<>();
      r.put("resortID", resort);
      r.put("lastActivity", last);
      visited.add(r);
    });
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("skierID", skierID);
    out.put("totalRuns", runs);
    out.put("totalVertical", vertical);
    out.put("asOf", asOf);
    out.put("days", days);
    out.put("resortsVisited", visited);
    return out;
  }

  // the later of two ISO timestamps (as instants: the strings don't sort when their fractions differ in length)
  private static String later(String a, String b) {
    return a == null || Instant.parse(b).isAfter(Instant.parse(a)) ? b : a;
  }

  // read-your-own-writes (week 10): wait until the swipe with this eventId is in the database, looking it up by
  // primary key every 50 ms for at most READ_YOUR_WRITES_WAIT_MS, and giving the connection back between looks.
  // the swipe's raw row and its skier_day update commit in one transaction, so once the row is there the stats
  // include it. returns {"after", "persisted", "waitedMs"}
  static Map<String, Object> waitFor(DataSource db, UUID eventId) throws SQLException, InterruptedException {
    long start = System.currentTimeMillis();
    boolean persisted;
    while (true) {
      try (Connection c = db.getConnection();
           PreparedStatement ps = c.prepareStatement("SELECT 1 FROM swipes WHERE event_id = ?")) {
        ps.setObject(1, eventId);
        try (ResultSet rs = ps.executeQuery()) {
          persisted = rs.next();
        }
      }
      if (persisted || System.currentTimeMillis() - start >= Config.READ_YOUR_WRITES_WAIT_MS) {
        break;
      }
      Thread.sleep(50);
    }
    long waited = System.currentTimeMillis() - start;
    waits.incrementAndGet();
    if (waited >= 50) {
      hadToWait.incrementAndGet();
    }
    if (!persisted) {
      gaveUp.incrementAndGet();
    }
    waitedMsTotal.addAndGet(waited);
    waitedMsMax.accumulate(waited);
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("after", eventId.toString());
    out.put("persisted", persisted);
    out.put("waitedMs", waited);
    return out;
  }

  static Map<String, Object> counters() {
    Map<String, Object> out = new LinkedHashMap<>();
    long n = waits.get();
    out.put("requests", n);
    out.put("hadToWait", hadToWait.get());
    out.put("gaveUp", gaveUp.get());
    out.put("avgWaitMs", n == 0 ? 0 : waitedMsTotal.get() / n);
    out.put("maxWaitMs", waitedMsMax.get());
    return out;
  }
}
