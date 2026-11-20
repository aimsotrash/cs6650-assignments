import model.SwipeMessage;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.LockSupport;

// how fast postgres takes swipes through the real write path (DbWriter: same statement, same batching), with no
// RabbitMQ in front, so the database's own limit shows. run it on a host next to the database:
//   DB_URL=jdbc:postgresql://DB_HOST:5432/skitrak DB_PASS=... TOTAL=10000000 java -cp consumer.jar WriteBench
// settings (environment): WRITERS (10, one per resort), BATCH_SIZE (1000), FLUSH_MS (100), RATE (0 = as fast as
// the database takes them, else swipes/s in total), TOTAL (1,000,000), SKIERS (100,000), DUP_RATE (0: share of
// swipes sent a second time, like a redelivery), SKIER_LIFT (false; true = variant B2, also update a skier_lift
// table, see database/schema.sql), DAY (1),
// CHECK (true: compare the database's counts before and after with what was sent)
public class WriteBench {

  public static void main(String[] args) throws Exception {
    int writers = Math.max(1, Math.min(Config.envInt("WRITERS", 10), 10));
    int batchSize = Config.BATCH_SIZE;
    int flushMs = Config.FLUSH_MS;
    double rate = Double.parseDouble(Config.env("RATE", "0"));
    long total = Long.parseLong(Config.env("TOTAL", "1000000"));
    int skiers = Config.envInt("SKIERS", 100000);
    double dupRate = Double.parseDouble(Config.env("DUP_RATE", "0"));
    boolean skierLift = Boolean.parseBoolean(Config.env("SKIER_LIFT", "false"));
    int day = Config.envInt("DAY", 1);
    boolean check = Boolean.parseBoolean(Config.env("CHECK", "true"));
    System.out.println("WriteBench: writers=" + writers + " batch=" + batchSize + " flush=" + flushMs + "ms rate="
        + (rate > 0 ? (long) rate + "/s" : "max") + " total=" + total + " skiers=" + skiers + " dupRate=" + dupRate
        + " skierLift=" + skierLift + " day=" + day);

    long[] before = check ? counts(skierLift) : null;
    long[] walBefore = wal();

    DbWriter.Stats stats = new DbWriter.Stats();
    CircuitBreaker breaker = new CircuitBreaker(Config.BREAKER_FAILURES, Config.BREAKER_OPEN_MS);
    List<DbWriter> dbWriters = new ArrayList<>();
    List<Thread> writerThreads = new ArrayList<>();
    for (int w = 0; w < writers; w++) {
      // no dead-letter queue here: a failed batch is just tried again (the breaker still spaces the tries out)
      DbWriter writer = new DbWriter("bench-writer-" + (w + 1), batchSize * 4, skierLift, stats, breaker, null, null);
      dbWriters.add(writer);
      writerThreads.add(new Thread(writer, "bench-writer-" + (w + 1)));
    }
    writerThreads.forEach(Thread::start);

    LongAdder duplicates = new LongAdder();
    List<Thread> generators = new ArrayList<>();
    long start = System.nanoTime();
    for (int w = 0; w < writers; w++) {
      long count = total / writers + (w < total % writers ? 1 : 0);
      int writer = w;
      generators.add(new Thread(() -> generate(dbWriters.get(writer), writer, writers, count, rate / writers, skiers, day,
          dupRate, duplicates)));
    }
    generators.forEach(Thread::start);

    // a line every 5 s, like the consumer's
    Thread monitor = new Thread(() -> {
      long last = 0;
      while (true) {
        try {
          Thread.sleep(5000);
        } catch (InterruptedException e) {
          return;
        }
        long rows = stats.rows.sum();
        int buffered = 0;
        for (DbWriter writer : dbWriters) {
          buffered += writer.buffered();
        }
        System.out.println(LocalTime.now().truncatedTo(ChronoUnit.SECONDS) + " written=" + rows + " rate="
            + (rows - last) / 5 + "/s buffered=" + buffered + " " + stats.takeLine());
        last = rows;
      }
    });
    monitor.setDaemon(true);
    monitor.start();

    for (Thread g : generators) {
      g.join();
    }
    dbWriters.forEach(DbWriter::stop);
    for (Thread t : writerThreads) {
      t.join();
    }
    double seconds = (System.nanoTime() - start) / 1e9;
    monitor.interrupt();

    long unique = total - duplicates.sum();
    long[] batch = stats.batchMsTotal.summary(false);
    long[] lag = stats.lagMsTotal.summary(false);
    System.out.println("===== WriteBench =====");
    System.out.println("Swipes sent: " + total + " (" + duplicates.sum() + " duplicates), new rows: " + stats.inserted.sum()
        + " (expected " + unique + ")");
    System.out.printf("Time: %.1f s, throughput: %,d swipes/s%n", seconds, (long) (total / seconds));
    System.out.println("Batches: " + batch[0] + ", write time per batch p50/p95/p99/max: " + batch[1] + "/" + batch[2]
        + "/" + batch[3] + "/" + batch[4] + " ms, failed tries: " + stats.failures.sum());
    System.out.println("Persist lag (commit - created) p50/p95/p99/max: " + lag[1] + "/" + lag[2] + "/" + lag[3] + "/" + lag[4] + " ms");
    long[] walAfter = wal();
    System.out.printf("WAL: %,d MB, %d bytes per swipe, %,d full-page images%n", (walAfter[0] - walBefore[0]) >> 20,
        (walAfter[0] - walBefore[0]) / Math.max(1, total), walAfter[1] - walBefore[1]);

    if (check) {
      long[] after = counts(skierLift);
      String[] names = {"swipes rows", "skier_day runs", "skier_lift runs", "swipes_per_second"};
      boolean ok = stats.inserted.sum() == unique;
      for (int i = 0; i < names.length; i++) {
        long expected = i == 2 && !skierLift ? 0 : unique;
        long got = after[i] - before[i];
        ok &= got == expected;
        System.out.println("Check " + names[i] + ": +" + got + " (expected +" + expected + ")");
      }
      System.out.println(ok ? "CHECK PASSED" : "CHECK FAILED");
    }
  }

  // makes `count` swipes for one writer's resorts (writer w gets resorts w+1, w+1+writers, ...), `perSecond` a
  // second if that is > 0, else as fast as the writer takes them (add() waits while its buffer is full)
  private static void generate(DbWriter writer, int w, int writers, long count, double perSecond, int skiers, int day,
                               double dupRate, LongAdder duplicates) {
    ThreadLocalRandom random = ThreadLocalRandom.current();
    List<Integer> resorts = new ArrayList<>();
    for (int resort = w + 1; resort <= 10; resort += writers) {
      resorts.add(resort);
    }
    SwipeMessage[] recent = new SwipeMessage[1000];   // the last originals, to send again as duplicates
    long originals = 0;
    long start = System.nanoTime();
    try {
      for (long i = 0; i < count; i++) {
        if (perSecond > 0) {
          long ahead = start + (long) (i * 1e9 / perSecond) - System.nanoTime();
          if (ahead > 1_000_000) {
            LockSupport.parkNanos(ahead);
          }
        }
        SwipeMessage swipe;
        if (originals > 0 && dupRate > 0 && random.nextDouble() < dupRate) {
          SwipeMessage o = recent[random.nextInt((int) Math.min(originals, recent.length))];
          swipe = new SwipeMessage(o.getUuid(), o.getResort(), o.getDay(), o.getSkier(), o.getLift(), o.getVertical(),
              o.getTime(), o.getIngestMillis());
          duplicates.increment();
        } else {
          int lift = random.nextInt(40) + 1;
          swipe = new SwipeMessage(EventIds.next(), resorts.get(random.nextInt(resorts.size())), day,
              random.nextInt(skiers) + 1, lift, 50 + 9 * lift, random.nextInt(360) + 1, System.currentTimeMillis());
          recent[(int) (originals++ % recent.length)] = swipe;
        }
        writer.add(swipe);
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static Connection connect() throws SQLException {
    return DriverManager.getConnection(Config.DB_URL, Config.DB_USER, Config.DB_PASS);
  }

  // {swipes rows, skier_day runs, skier_lift runs, swipes_per_second swipes}: each goes up by one per new swipe
  private static long[] counts(boolean skierLift) throws SQLException {
    try (Connection c = connect(); Statement st = c.createStatement(); ResultSet rs = st.executeQuery(
        "SELECT (SELECT count(*) FROM swipes), (SELECT coalesce(sum(runs), 0) FROM skier_day),"
            + (skierLift ? " (SELECT coalesce(sum(runs), 0) FROM skier_lift)," : " 0,")
            + " (SELECT coalesce(sum(swipes), 0) FROM swipes_per_second)")) {
      rs.next();
      return new long[] {rs.getLong(1), rs.getLong(2), rs.getLong(3), rs.getLong(4)};
    }
  }

  // {WAL bytes, full-page images} written by the whole server so far
  private static long[] wal() throws SQLException {
    try (Connection c = connect(); Statement st = c.createStatement();
         ResultSet rs = st.executeQuery("SELECT wal_bytes, wal_fpi FROM pg_stat_wal")) {
      rs.next();
      return new long[] {rs.getLong(1), rs.getLong(2)};
    }
  }
}
