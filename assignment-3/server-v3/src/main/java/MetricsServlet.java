import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import model.ResponseMsg;

import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import javax.sql.DataSource;
import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

// GET /metrics: the results of the core queries (Q1-Q4) and the analytics, each with its time in ms.
//   "live": the persisted swipe count and the first/last second with swipes, read on every call (the client polls
//           it until the count stops growing, i.e. the write-behind has caught up)
//   everything else is cached for 5 s, per server (behind the load balancer every server has its own cache);
//   ?fresh=1 skips the cache. optional: skier=, resort=, day= pick Q1-Q3's subject (default: the top skier,
//   resort 1, day 1) and start=, end= (ISO instants) add a Q4 window
public class MetricsServlet extends HttpServlet {
  private static final long CACHE_MS = 5000;
  private static final Gson gson = new GsonBuilder().setPrettyPrinting().create();

  private DataSource db;
  private volatile Map<String, Object> cached;
  private volatile long cachedAt;
  private final Object lock = new Object();

  @Override
  public void init() {
    db = (DataSource) getServletContext().getAttribute(AppListener.DB_ATTR);
  }

  @Override
  protected void doGet(HttpServletRequest req, HttpServletResponse res) throws IOException {
    res.setContentType("application/json");
    res.setCharacterEncoding("UTF-8");
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("server", Config.SERVER_ID);
    try (Connection c = db.getConnection()) {
      out.put("live", Db.row(c, "SELECT coalesce(sum(swipes), 0) AS \"persistedSwipes\", min(second) AS \"firstSecond\","
          + " max(second) AS \"lastSecond\" FROM swipes_per_second"));
      boolean custom = req.getParameter("skier") != null || req.getParameter("resort") != null
          || req.getParameter("day") != null || req.getParameter("start") != null;
      boolean fresh = "1".equals(req.getParameter("fresh"));
      long asked = System.currentTimeMillis();
      Map<String, Object> queries = cached;
      if (custom) {
        queries = queries(c, req);
      } else if (fresh || queries == null || asked - cachedAt > CACHE_MS) {
        // one recompute at a time; callers that waited for the lock reuse its result (fresh=1 too, if it
        // finished after this call started)
        synchronized (lock) {
          if (cached == null || (fresh ? cachedAt < asked : System.currentTimeMillis() - cachedAt > CACHE_MS)) {
            cached = queries(c, req);
            cachedAt = System.currentTimeMillis();
          }
          queries = cached;
        }
      }
      out.putAll(queries);
    } catch (IllegalArgumentException | DateTimeParseException e) {
      res.setStatus(HttpServletResponse.SC_BAD_REQUEST);
      res.getWriter().write(gson.toJson(new ResponseMsg("invalid parameter: " + e.getMessage())));
      return;
    } catch (SQLTransientConnectionException e) {
      res.setStatus(HttpServletResponse.SC_SERVICE_UNAVAILABLE);   // the bulkhead: every database connection is busy
      res.getWriter().write(gson.toJson(new ResponseMsg("database busy, try again")));
      return;
    } catch (SQLException e) {
      res.setStatus(HttpServletResponse.SC_SERVICE_UNAVAILABLE);
      res.getWriter().write(gson.toJson(new ResponseMsg("database unavailable: " + e.getMessage())));
      return;
    }
    out.put("readYourWrites", SkierStats.counters());
    res.setStatus(HttpServletResponse.SC_OK);
    res.getWriter().write(gson.toJson(out));
  }

  private Map<String, Object> queries(Connection c, HttpServletRequest req) throws SQLException {
    Map<String, Object> analytics = new LinkedHashMap<>();
    analytics.put("swipesPerSecond", timed(() -> Db.row(c, "SELECT max(n) AS peak, round(avg(n)) AS avg,"
        + " count(*) AS seconds FROM (SELECT second, sum(swipes) AS n FROM swipes_per_second GROUP BY second) s")));
    analytics.put("swipesPerMinute", timed(() -> Db.rows(c, "SELECT date_trunc('minute', second) AS minute,"
        + " sum(swipes) AS swipes FROM swipes_per_second GROUP BY 1 ORDER BY 1")));
    Map<String, Object> topSkiers = timed(() -> Db.rows(c, "SELECT skier_id AS \"skierID\", sum(vertical) AS vertical,"
        + " sum(runs) AS runs FROM skier_day GROUP BY skier_id ORDER BY vertical DESC, skier_id LIMIT 10"));
    analytics.put("mostActiveSkiers", topSkiers);
    analytics.put("mostActiveResorts", timed(() -> Db.rows(c, "SELECT resort_id AS \"resortID\", sum(runs) AS runs,"
        + " count(*) AS \"skierDays\", sum(vertical) AS vertical FROM skier_day GROUP BY resort_id ORDER BY runs DESC")));
    Map<String, Object> participation = new LinkedHashMap<>();
    participation.put("skiersByResortDaysVisited", timed(() -> Db.rows(c, "SELECT resorts AS \"resortDays\","
        + " count(*) AS skiers FROM (SELECT skier_id, count(*) AS resorts FROM skier_day GROUP BY skier_id) s"
        + " GROUP BY resorts ORDER BY resorts")));
    participation.put("skiersByRuns", timed(() -> Db.rows(c, "SELECT runs / 10 * 10 AS \"runsFrom\", count(*) AS skiers"
        + " FROM (SELECT skier_id, sum(runs) AS runs FROM skier_day GROUP BY skier_id) s GROUP BY 1 ORDER BY 1")));
    analytics.put("participation", participation);

    // Q1-Q3's subject: the parameters, or the most active skier
    List<?> top = (List<?>) topSkiers.get("result");
    int skier = intParam(req, "skier", top.isEmpty() ? 1 : ((Number) ((Map<?, ?>) top.get(0)).get("skierID")).intValue());
    int resort = intParam(req, "resort", 1);
    int day = intParam(req, "day", 1);
    Map<String, Object> core = new LinkedHashMap<>();
    core.put("q1SkierStats", timed(() -> SkierStats.of(c, skier)));
    Map<String, Object> q2 = timed(() -> Db.rows(c, "SELECT skier_id AS \"skierID\", vertical FROM skier_day"
        + " WHERE resort_id = ? AND day_id = ? ORDER BY vertical DESC, skier_id LIMIT 100", resort, day));
    List<?> leaders = (List<?>) q2.get("result");
    q2.put("resortID", resort);
    q2.put("dayID", day);
    q2.put("rows", leaders.size());
    q2.put("result", leaders.subList(0, Math.min(10, leaders.size())));   // the top 10 of the 100 read
    core.put("q2ResortLeaderboardTop100", q2);
    core.put("q3ResortsVisited", timed(() -> Db.rows(c, "SELECT resort_id AS \"resortID\", max(last_ts) AS \"lastActivity\""
        + " FROM skier_day WHERE skier_id = ? GROUP BY resort_id ORDER BY 2 DESC", skier)));
    core.put("q4ActiveSkiers", activeSkiers(c, req));

    Map<String, Object> out = new LinkedHashMap<>();
    out.put("computedAt", Instant.now().toString());
    out.put("coreQueries", core);
    out.put("analytics", analytics);
    return out;
  }

  // Q4: unique skiers in [start, end), exact to the minute (active_skiers bitmaps). windows: the last 1 and 5 minutes
  // of data, the whole run, and start=/end= if given
  private Map<String, Object> activeSkiers(Connection c, HttpServletRequest req) throws SQLException {
    Map<String, Object> range = Db.row(c, "SELECT min(minute) AS first, max(minute) AS last FROM active_skiers");
    Map<String, Object> windows = new LinkedHashMap<>();
    if (range.get("last") == null) {
      return windows;   // no swipes yet
    }
    Instant first = Instant.parse((String) range.get("first"));
    Instant end = Instant.parse((String) range.get("last")).plusSeconds(60);
    windows.put("last1Minute", window(c, end.minusSeconds(60), end));
    windows.put("last5Minutes", window(c, end.minusSeconds(300), end));
    windows.put("wholeRun", window(c, first, end));
    if (req.getParameter("start") != null) {
      windows.put("requested", window(c, Instant.parse(req.getParameter("start")),
          Instant.parse(req.getParameter("end") == null ? end.toString() : req.getParameter("end"))));
    }
    return windows;
  }

  private Map<String, Object> window(Connection c, Instant start, Instant end) throws SQLException {
    Map<String, Object> w = timed(() -> Db.row(c, "SELECT bit_count(bit_or(skiers)) AS skiers FROM active_skiers"
        + " WHERE minute >= date_trunc('minute', ?::timestamptz) AND minute < ?", Timestamp.from(start), Timestamp.from(end)));
    w.put("start", start.toString());
    w.put("end", end.toString());
    return w;
  }

  private interface Query {
    Object run() throws SQLException;
  }

  // {"ms": how long the query took, "result": its rows}
  private static Map<String, Object> timed(Query query) throws SQLException {
    long start = System.nanoTime();
    Object result = query.run();
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("ms", Math.round((System.nanoTime() - start) / 10_000.0) / 100.0);
    out.put("result", result);
    return out;
  }

  private static int intParam(HttpServletRequest req, String name, int def) {
    String value = req.getParameter(name);
    if (value == null) {
      return def;
    }
    try {
      return Integer.parseInt(value);
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(name);
    }
  }
}
