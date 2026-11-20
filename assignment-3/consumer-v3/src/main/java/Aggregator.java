import model.LeaderboardMessage;
import model.SwipeMessage;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

// the in-memory aggregation from assignment 2: every skier's vertical per resort and day, and every resort's top N
// per day (the live leaderboard). it stays in front of the database: a swipe is counted here as soon as it is taken
// off the queue, and written to the database behind it. a resort is only ever handled by its one aggregator thread;
// the maps are concurrent because different resorts (threads) share them
public class Aggregator {
  // eventIds seen, per resort, for dedupe. a redelivered message comes back within about a prefetch's worth of
  // messages, and a producer duplicate within seconds, so the last 50k per resort is plenty
  // ponytail: in-memory window, a duplicate that shows up more than 50k swipes later for that resort counts again
  private static final int DEDUPE_WINDOW = 50000;

  final ConcurrentHashMap<String, Long> skierVertical = new ConcurrentHashMap<>();       // resort:day:skier -> vertical
  final ConcurrentHashMap<String, TopN> resortLeaderboards = new ConcurrentHashMap<>();  // resort:day -> top N
  final AtomicLong swipesProcessed = new AtomicLong();
  final AtomicLong duplicates = new AtomicLong();
  // swipes per ingest server (the serverId in each message): how evenly the load balancer spread the load
  final ConcurrentHashMap<String, LongAdder> swipesPerServer = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<Integer, Set<String>> recentEventIds = new ConcurrentHashMap<>();

  // consumer lag (time from the server accepting the swipe to us applying it), reset by the stats log
  private final LongAdder lagSum = new LongAdder();
  private final LongAdder lagCount = new LongAdder();
  private final AtomicLong lagMax = new AtomicLong();

  // the leaderboard as the database has it, loaded at startup before any message is taken: a restart no longer
  // starts the leaderboard from zero. returns the number of skier-days loaded
  public long load(Connection db) throws SQLException {
    long rows = 0;
    db.setAutoCommit(false);   // so the driver streams the rows (fetch size) instead of reading them all at once
    try (Statement st = db.createStatement()) {
      st.setFetchSize(10000);
      try (ResultSet rs = st.executeQuery("SELECT resort_id, day_id, skier_id, vertical FROM skier_day")) {
        while (rs.next()) {
          String resortDay = rs.getInt(1) + ":" + rs.getInt(2);
          int skier = rs.getInt(3);
          long vertical = rs.getLong(4);
          skierVertical.put(resortDay + ":" + skier, vertical);
          resortLeaderboards.computeIfAbsent(resortDay, k -> new TopN(Config.TOP_N)).offer(skier, vertical);
          rows++;
        }
      }
    } finally {
      db.rollback();
      db.setAutoCommit(true);
    }
    return rows;
  }

  // applies one (already validated) swipe. returns the resort's new leaderboard if its top N changed,
  // null if it didn't or if this eventId was already counted (a redelivery or a duplicate publish)
  public LeaderboardMessage apply(SwipeMessage swipe) {
    Set<String> seen = recentIds(swipe.getResort());
    if (seen.contains(swipe.getEventId())) {
      duplicates.incrementAndGet();
      return null;
    }
    String resortDay = swipe.getResort() + ":" + swipe.getDay();
    long total = skierVertical.merge(resortDay + ":" + swipe.getSkier(), (long) swipe.getVertical(), Long::sum);
    // marked as seen only once it's counted (check-then-add is safe: a resort has one aggregator thread)
    seen.add(swipe.getEventId());
    swipesProcessed.incrementAndGet();
    swipesPerServer.computeIfAbsent(String.valueOf(swipe.getServerId()), k -> new LongAdder()).increment();

    long lag = System.currentTimeMillis() - swipe.getIngestMillis();
    lagSum.add(lag);
    lagCount.increment();
    lagMax.accumulateAndGet(lag, Math::max);

    TopN top = resortLeaderboards.computeIfAbsent(resortDay, k -> new TopN(Config.TOP_N));
    if (!top.offer(swipe.getSkier(), total)) {
      return null;
    }
    return new LeaderboardMessage(String.valueOf(swipe.getResort()), String.valueOf(swipe.getDay()),
        Instant.now().toString(), top.entries());
  }

  // was this swipe counted by this process? (the dedupe window)
  public boolean counted(SwipeMessage swipe) {
    return recentIds(swipe.getResort()).contains(swipe.getEventId());
  }

  // a redelivered swipe that the database already had before a restart: it is in the leaderboard loaded at startup
  public void skipPersisted(SwipeMessage swipe) {
    recentIds(swipe.getResort()).add(swipe.getEventId());
    duplicates.incrementAndGet();
  }

  // "avg=12 max=85" since the last call
  public String takeLag() {
    long count = lagCount.sumThenReset();
    long sum = lagSum.sumThenReset();
    long max = lagMax.getAndSet(0);
    return count == 0 ? "-" : "avg=" + (sum / count) + "ms max=" + max + "ms";
  }

  private Set<String> recentIds(int resort) {
    return recentEventIds.computeIfAbsent(resort, k -> Collections.synchronizedSet(Collections.newSetFromMap(
        new LinkedHashMap<String, Boolean>() {
          @Override
          protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
            return size() > DEDUPE_WINDOW;
          }
        })));
  }
}
