import model.SwipeMessage;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongConsumer;

// write-behind to postgres. a consumer thread hands each swipe to its writer's buffer and goes on with the next
// message; the writer's own thread writes the buffer in batches: BATCH_SIZE swipes, or whatever is there FLUSH_MS
// after the oldest one came in. one statement per batch (the batch goes in as 8 array parameters), one transaction.
// there is exactly one writer per resort queue (so per RabbitMQ channel): no two writers ever touch the same
// aggregate row, and a writer can ack its channel up to the last swipe of a batch once that batch is safe
public class DbWriter implements Runnable {
  private static final long MAX_BACKOFF_MS = 5000;

  private final String name;
  private final int batchSize = Config.BATCH_SIZE;
  private final long flushNanos = TimeUnit.MILLISECONDS.toNanos(Config.FLUSH_MS);
  private final String sql;
  private final Stats stats;
  private final CircuitBreaker breaker;
  private final DbDeadLetters deadLetters;   // null in WriteBench (it just keeps retrying)
  // called with the delivery tag of the last swipe of every batch that is safe (committed or parked): the consumer
  // acks its channel up to it. null in WriteBench
  private final LongConsumer onCommitted;
  private final BlockingQueue<SwipeMessage> buffer;
  private volatile boolean stopped;

  private Connection connection;
  private PreparedStatement statement;

  public DbWriter(String name, int capacity, boolean skierLift, Stats stats, CircuitBreaker breaker,
                  DbDeadLetters deadLetters, LongConsumer onCommitted) {
    this.name = name;
    this.sql = sql(skierLift);
    this.stats = stats;
    this.breaker = breaker;
    this.deadLetters = deadLetters;
    this.onCommitted = onCommitted;
    this.buffer = new ArrayBlockingQueue<>(Math.max(capacity, batchSize));
  }

  // insert the batch into swipes, skipping event ids that are already there (a redelivery or a duplicate publish),
  // and add only the rows that really went in to the aggregates. it's all one statement, so the raw rows and their
  // aggregate updates commit together or not at all, and writing the same batch twice changes nothing.
  // the aggregates are grouped by their key first: ON CONFLICT DO UPDATE can't change one row twice in a statement,
  // and a batch often has a skier more than once. every aggregate key includes the resort, so a resort's live writer
  // is the only live writer of its rows; the dead-letter replayer writes the same rows too, though. so every upsert
  // locks its rows in key order (ORDER BY): two transactions can then wait for each other but never in a circle
  // (the first outage test hit "deadlock detected" between the replayer and a live writer without it)
  static String sql(boolean skierLift) {
    return "WITH ins AS ("
        + " INSERT INTO swipes (event_id, ingest_ts, skier_id, resort_id, day_id, lift_id, vertical, ride_time)"
        + " SELECT e, to_timestamp(t::float8 / 1000), s, r, d, l, v, m"
        + " FROM unnest(?::uuid[], ?::int8[], ?::int4[], ?::int2[], ?::int2[], ?::int2[], ?::int2[], ?::int2[])"
        + " AS b(e, t, s, r, d, l, v, m)"
        + " ON CONFLICT (event_id) DO NOTHING"
        + " RETURNING ingest_ts, skier_id, resort_id, day_id, lift_id, vertical),"
        + " sd AS ("
        + " INSERT INTO skier_day AS a (resort_id, day_id, skier_id, runs, vertical, last_ts)"
        + " SELECT resort_id, day_id, skier_id, count(*), sum(vertical), max(ingest_ts) FROM ins"
        + " GROUP BY resort_id, day_id, skier_id ORDER BY resort_id, day_id, skier_id"
        + " ON CONFLICT (resort_id, day_id, skier_id) DO UPDATE SET runs = a.runs + excluded.runs,"
        + " vertical = a.vertical + excluded.vertical, last_ts = greatest(a.last_ts, excluded.last_ts)),"
        + (skierLift
            ? " sl AS ("
            + " INSERT INTO skier_lift AS a (skier_id, resort_id, day_id, lift_id, runs)"
            + " SELECT skier_id, resort_id, day_id, lift_id, count(*) FROM ins GROUP BY skier_id, resort_id, day_id, lift_id"
            + " ORDER BY skier_id, resort_id, day_id, lift_id"
            + " ON CONFLICT (skier_id, resort_id, day_id, lift_id) DO UPDATE SET runs = a.runs + excluded.runs),"
            : "")
        + " sps AS ("
        + " INSERT INTO swipes_per_second AS a (second, resort_id, swipes)"
        + " SELECT date_trunc('second', ingest_ts), resort_id, count(*) FROM ins GROUP BY 1, 2 ORDER BY 1, 2"
        + " ON CONFLICT (second, resort_id) DO UPDATE SET swipes = a.swipes + excluded.swipes),"
        // the batch's skiers per minute and resort as a bitmap (hex), ORed into the minute's bitmap. made from the
        // whole batch, duplicates included: setting a bit twice changes nothing
        + " act AS ("
        + " INSERT INTO active_skiers AS a (minute, resort_id, skiers)"
        + " SELECT to_timestamp(m::float8 / 1000), r, ('x' || h)::bit(" + SKIER_BITS + ")"
        + " FROM unnest(?::int8[], ?::int2[], ?::text[]) AS x(m, r, h) ORDER BY m, r"
        + " ON CONFLICT (minute, resort_id) DO UPDATE SET skiers = a.skiers | excluded.skiers)"
        + " SELECT count(*) FROM ins";
  }

  // skier IDs are 1..100000 (the client's range, checked by SwipeMessage.validate): skier n is bit n-1
  static final int SKIER_BITS = 100000;

  // the batch's skiers as one bitmap per (minute, resort), in the hex form postgres reads as a bit string
  // ('x' + 25000 hex digits, leftmost bit first). usually one entry, two when the batch crosses a minute
  private static void activeSkiers(List<SwipeMessage> batch, List<Long> minutes, List<Short> resorts, List<String> hex) {
    List<BitSet> bitmaps = new ArrayList<>();
    for (SwipeMessage s : batch) {
      long minute = s.getIngestMillis() / 60000 * 60000;
      int i = 0;
      while (i < minutes.size() && (minutes.get(i) != minute || resorts.get(i) != s.getResort())) {
        i++;
      }
      if (i == minutes.size()) {
        minutes.add(minute);
        resorts.add((short) s.getResort());
        bitmaps.add(new BitSet(SKIER_BITS));
      }
      bitmaps.get(i).set(s.getSkier() - 1);
    }
    for (BitSet bits : bitmaps) {
      char[] digits = new char[SKIER_BITS / 4];
      for (int d = 0; d < digits.length; d++) {
        int nibble = (bits.get(4 * d) ? 8 : 0) | (bits.get(4 * d + 1) ? 4 : 0) | (bits.get(4 * d + 2) ? 2 : 0)
            | (bits.get(4 * d + 3) ? 1 : 0);
        digits[d] = Character.forDigit(nibble, 16);
      }
      hex.add(new String(digits));
    }
  }

  // called by a consumer thread (or WriteBench); waits while the buffer is full
  public void add(SwipeMessage swipe) throws InterruptedException {
    swipe.setBufferedNanos(System.nanoTime());
    buffer.put(swipe);
  }

  public int buffered() {
    return buffer.size();
  }

  // write what's still buffered, then end run()
  public void stop() {
    stopped = true;
  }

  @Override
  public void run() {
    List<SwipeMessage> batch = new ArrayList<>(batchSize);
    try {
      while (!stopped || !buffer.isEmpty()) {
        SwipeMessage first = buffer.poll(100, TimeUnit.MILLISECONDS);   // wakes up now and then to see a stop
        if (first == null) {
          continue;
        }
        batch.add(first);
        long deadline = first.getBufferedNanos() + flushNanos;
        while (batch.size() < batchSize) {
          buffer.drainTo(batch, batchSize - batch.size());
          long left = deadline - System.nanoTime();
          if (batch.size() >= batchSize || left <= 0) {
            break;
          }
          SwipeMessage next = buffer.poll(left, TimeUnit.NANOSECONDS);
          if (next == null) {
            break;
          }
          batch.add(next);
        }
        write(batch);
        batch.clear();
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      closeConnection();
    }
  }

  // writes the batch. a failed try is tried again after RETRY_BASE_MS, then twice as long each time. after
  // RETRY_ATTEMPTS tries, or straight away while the circuit breaker is open, the batch is parked in the DB
  // dead-letter queue instead (the replayer writes it once the database is back). the swipes are acked only once
  // they are safe in one of the two: if parking fails as well (broker trouble), it keeps trying both, unacked
  private void write(List<SwipeMessage> batch) throws InterruptedException {
    for (int attempt = 1; ; attempt++) {
      boolean tried = breaker.allow();
      if (tried) {
        if (tryWrite(batch)) {
          breaker.success();
          safe(batch);
          return;
        }
        breaker.failure();
      }
      if (deadLetters != null && (!tried || attempt >= Config.RETRY_ATTEMPTS) && deadLetters.park(batch)) {
        stats.parked.add(batch.size());
        safe(batch);
        return;
      }
      Thread.sleep(Math.min(MAX_BACKOFF_MS, (long) Config.RETRY_BASE_MS << Math.min(attempt - 1, 10)));
    }
  }

  private void safe(List<SwipeMessage> batch) {
    if (onCommitted != null) {
      onCommitted.accept(batch.get(batch.size() - 1).getDeliveryTag());
    }
  }

  // one try: true if the batch committed. also used by the dead-letter replayer
  boolean tryWrite(List<SwipeMessage> batch) {
    long start = System.nanoTime();
    try {
      long inserted = execute(batch);
      stats.committed(batch, inserted, (System.nanoTime() - start) / 1_000_000, System.currentTimeMillis());
      return true;
    } catch (SQLException | RuntimeException e) {
      stats.failures.increment();
      System.out.println("[" + name + "] batch of " + batch.size() + " failed: " + e.getMessage());
      closeConnection();   // the next try connects again
      return false;
    }
  }

  // one round trip: 8 arrays in, the number of new (not duplicate) swipes out
  private long execute(List<SwipeMessage> batch) throws SQLException {
    if (connection == null) {
      Properties props = new Properties();
      props.setProperty("user", Config.DB_USER);
      props.setProperty("password", Config.DB_PASS);
      props.setProperty("ApplicationName", name);   // shows in pg_stat_activity
      props.setProperty("connectTimeout", "5");
      props.setProperty("socketTimeout", "10");     // a hung database gives an error quickly (trips the breaker)
      connection = DriverManager.getConnection(Config.DB_URL, props);
      statement = connection.prepareStatement(sql);
    }
    int n = batch.size();
    UUID[] ids = new UUID[n];
    Long[] times = new Long[n];
    Integer[] skiers = new Integer[n];
    Short[] resorts = new Short[n];
    Short[] days = new Short[n];
    Short[] lifts = new Short[n];
    Short[] verticals = new Short[n];
    Short[] rideTimes = new Short[n];
    for (int i = 0; i < n; i++) {
      SwipeMessage s = batch.get(i);
      ids[i] = s.getUuid();
      times[i] = s.getIngestMillis();
      skiers[i] = s.getSkier();
      resorts[i] = (short) s.getResort();
      days[i] = (short) s.getDay();
      lifts[i] = (short) s.getLift();
      verticals[i] = (short) s.getVertical();
      rideTimes[i] = (short) s.getTime();
    }
    statement.setArray(1, connection.createArrayOf("uuid", ids));
    statement.setArray(2, connection.createArrayOf("int8", times));
    statement.setArray(3, connection.createArrayOf("int4", skiers));
    statement.setArray(4, connection.createArrayOf("int2", resorts));
    statement.setArray(5, connection.createArrayOf("int2", days));
    statement.setArray(6, connection.createArrayOf("int2", lifts));
    statement.setArray(7, connection.createArrayOf("int2", verticals));
    statement.setArray(8, connection.createArrayOf("int2", rideTimes));
    List<Long> minutes = new ArrayList<>();
    List<Short> minuteResorts = new ArrayList<>();
    List<String> hex = new ArrayList<>();
    activeSkiers(batch, minutes, minuteResorts, hex);
    statement.setArray(9, connection.createArrayOf("int8", minutes.toArray()));
    statement.setArray(10, connection.createArrayOf("int2", minuteResorts.toArray()));
    statement.setArray(11, connection.createArrayOf("text", hex.toArray()));
    try (ResultSet rs = statement.executeQuery()) {
      rs.next();
      return rs.getLong(1);
    }
  }

  private void closeConnection() {
    try {
      if (connection != null) {
        connection.close();
      }
    } catch (SQLException e) {
      // already broken
    }
    connection = null;
    statement = null;
  }

  // what all the writers did, shared by them. the *Ms histograms are "since the last log line", the totals the whole run
  public static class Stats {
    final LongAdder rows = new LongAdder();         // swipes written (including duplicates the database skipped)
    final LongAdder inserted = new LongAdder();     // swipes that were new
    final LongAdder batches = new LongAdder();
    final LongAdder failures = new LongAdder();
    final LongAdder parked = new LongAdder();       // swipes put in the DB dead-letter queue
    final Histogram batchMs = new Histogram();      // time to write one batch
    final Histogram lagMs = new Histogram();        // per swipe: commit time - time the ingest server accepted it
    final Histogram batchMsTotal = new Histogram();
    final Histogram lagMsTotal = new Histogram();

    void committed(List<SwipeMessage> batch, long newRows, long ms, long committedAt) {
      rows.add(batch.size());
      inserted.add(newRows);
      batches.increment();
      batchMs.record(ms);
      batchMsTotal.record(ms);
      for (SwipeMessage s : batch) {
        long lag = committedAt - s.getIngestMillis();
        lagMs.record(lag);
        lagMsTotal.record(lag);
      }
    }

    // "batch p50/p95/p99/max=4/7/12/30ms persistLag p50/...", since the last call
    String takeLine() {
      return "batch " + batchMs.line(true) + " persistLag " + lagMs.line(true) + " dbFailures=" + failures.sum()
          + " parked=" + parked.sum();
    }
  }
}
