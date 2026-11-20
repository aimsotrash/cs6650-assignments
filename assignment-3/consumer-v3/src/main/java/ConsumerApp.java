import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.sun.net.httpserver.HttpServer;

import java.io.OutputStream;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.time.LocalTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

// the consumer app: queues -> message consumers -> aggregator pool (live leaderboard, broadcast to the WebSocket
// servers) and, behind it, DB writers (write-behind to postgres). three fixed thread pools, as the assignment asks:
//   message consumers: one per resort queue (the rabbit client's executor, per broker)
//   statistics aggregators: AGGREGATOR_THREADS, resort r on thread (r-1) % n
//   database writers: one per resort, each with its own database connection
public class ConsumerApp {
  private static final String[] POOLS = {"consumer-", "aggregator-", "db-writer-"};

  public static void main(String[] args) throws Exception {
    // the leaderboard as the database has it, before any message is taken (a restart keeps it). must come first:
    // a message redelivered after a crash is checked against the database, and the check assumes this snapshot
    Aggregator aggregator = new Aggregator();
    try (java.sql.Connection db = DriverManager.getConnection(Config.DB_URL, Config.DB_USER, Config.DB_PASS)) {
      long start = System.currentTimeMillis();
      long rows = aggregator.load(db);
      System.out.println("[ConsumerApp] leaderboard loaded from the database: " + rows + " skier-days in "
          + (System.currentTimeMillis() - start) + " ms");
    }

    // one connection per broker; the rabbit client runs that broker's consumer callbacks on its executor
    Map<String, Connection> connections = new LinkedHashMap<>();
    Map<String, Channel> admins = new LinkedHashMap<>();
    AtomicInteger consumerThread = new AtomicInteger();
    for (String host : Config.RABBIT_HOSTS) {
      int resorts = 0;
      for (int resortID = 1; resortID <= Topology.NUM_RESORTS; resortID++) {
        resorts += Config.brokerOf(resortID).equals(host.trim()) ? 1 : 0;
      }
      ExecutorService threads = Executors.newFixedThreadPool(resorts,
          r -> new Thread(r, "consumer-" + consumerThread.incrementAndGet()));
      Connection connection = Config.connectionFactory(host).newConnection(threads, "skitrak-consumer");
      // this channel stays open: it declares the queues (so recovery can re-declare them) and reads queue depths
      Channel admin = connection.createChannel();
      Topology.declare(admin);
      connections.put(host.trim(), connection);
      admins.put(host.trim(), admin);
    }
    // the leaderboard backplane and the DB dead-letter queue are on the first broker, on a publishing connection
    // of their own (so the consumers' acks keep flowing if rabbit blocks publishers)
    Connection publishConnection = Config.connectionFactory(Config.RABBIT_HOSTS[0]).newConnection("skitrak-consumer-publish");
    Broadcaster broadcaster = new Broadcaster(publishConnection);

    AggregatorPool aggregators = new AggregatorPool(Config.AGGREGATOR_THREADS, aggregator, broadcaster);
    CircuitBreaker breaker = new CircuitBreaker(Config.BREAKER_FAILURES, Config.BREAKER_OPEN_MS);
    DbDeadLetters deadLetters = new DbDeadLetters(publishConnection, breaker, aggregators::submit);
    Thread replayer = new Thread(deadLetters, "db-replayer");
    replayer.start();

    ConsumerPool pool = new ConsumerPool();
    DbWriter.Stats writeStats = new DbWriter.Stats();
    DbWriter[] writers = new DbWriter[Topology.NUM_RESORTS];
    AtomicInteger writerThread = new AtomicInteger();
    ExecutorService writerThreads = Executors.newFixedThreadPool(Topology.NUM_RESORTS,
        r -> new Thread(r, "db-writer-" + writerThread.incrementAndGet()));
    for (int resortID = 1; resortID <= Topology.NUM_RESORTS; resortID++) {
      int resort = resortID;
      // the buffer holds more than a channel's unacked messages, so a consumer thread never waits on it
      writers[resortID - 1] = new DbWriter("db-writer-" + resortID, Config.PREFETCH + Config.BATCH_SIZE, false,
          writeStats, breaker, deadLetters, tag -> pool.ack(resort, tag));
      writerThreads.execute(writers[resortID - 1]);
    }
    pool.start(connections, aggregators, writers);

    // health check: 200 while every broker connection is up, 503 if not (systemd restarts the app if it dies).
    // it also shows the live leaderboard's total vertical and skier-days: after a test they must equal
    // SELECT sum(vertical), count(*) FROM skier_day (nothing counted twice or lost, e.g. across a restart)
    HttpServer health = HttpServer.create(new InetSocketAddress(Config.HEALTH_PORT), 0);
    health.createContext("/health", exchange -> {
      boolean up = connections.values().stream().allMatch(Connection::isOpen);
      long vertical = aggregator.skierVertical.values().stream().mapToLong(Long::longValue).sum();
      byte[] body = ("{\"message\":\"" + (up ? "UP" : "DOWN") + "\",\"dbBreaker\":\"" + breaker.state()
          + "\",\"leaderboardVertical\":" + vertical + ",\"leaderboardSkierDays\":" + aggregator.skierVertical.size() + "}")
          .getBytes(StandardCharsets.UTF_8);
      exchange.sendResponseHeaders(up ? 200 : 503, body.length);
      try (OutputStream out = exchange.getResponseBody()) {
        out.write(body);
      }
    });
    health.start();

    // every 5 s: progress, lags, the database side and where the CPU goes
    ScheduledExecutorService monitor = Executors.newSingleThreadScheduledExecutor();
    long[] last = {0, 0};
    monitor.scheduleAtFixedRate(() -> {
      try {
        long depth = 0;
        for (int resortID = 1; resortID <= Topology.NUM_RESORTS; resortID++) {
          depth += admins.get(Config.brokerOf(resortID)).messageCount(Topology.queue(resortID));
        }
        long processed = aggregator.swipesProcessed.get();
        long written = writeStats.rows.sum();
        int buffered = 0;
        for (DbWriter w : writers) {
          buffered += w.buffered();
        }
        System.out.println(LocalTime.now().truncatedTo(ChronoUnit.SECONDS) + " processed=" + processed
            + " rate=" + (processed - last[0]) / 5 + "/s lag " + aggregator.takeLag() + " queued=" + depth
            + " | written=" + written + " rate=" + (written - last[1]) / 5 + "/s buffered=" + buffered + " "
            + writeStats.takeLine() + " breaker=" + breaker.state() + " replayed=" + deadLetters.replayed.sum()
            + " | duplicates=" + aggregator.duplicates.get() + " rejected=" + SwipeConsumer.rejected.get()
            + " broadcasts=" + broadcaster.published.get() + " broadcastFailures=" + broadcaster.failed.get()
            + " | " + cpuLine() + " | perServer=" + aggregator.swipesPerServer);
        last[0] = processed;
        last[1] = written;
      } catch (Exception e) {
        // e.g. while a connection is recovering; try again next time
        System.out.println("[monitor] " + e);
      }
    }, 5, 5, TimeUnit.SECONDS);

    // graceful shutdown (systemctl stop / Ctrl-C): stop taking messages, count and write what was taken, ack it, close
    Runtime.getRuntime().addShutdownHook(new Thread(() -> {
      monitor.shutdownNow();
      health.stop(0);
      pool.stop();
      deadLetters.stop();   // before the aggregators: a replay committed after they stop would be rejected and requeued
      try {
        replayer.join(10000);
        aggregators.stop();
        for (DbWriter w : writers) {
          w.stop();
        }
        writerThreads.shutdown();
        writerThreads.awaitTermination(30, TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      for (Connection c : connections.values()) {
        try {
          c.close();
        } catch (Exception e) {
          // already closed
        }
      }
      try {
        publishConnection.close();
      } catch (Exception e) {
        // already closed
      }
      System.out.println("consumer stopped, processed " + aggregator.swipesProcessed.get() + " swipes, wrote "
          + writeStats.rows.sum());
    }));
  }

  // CPU used since the last call, as % of one core: the whole process and each pool's threads
  // ("other" = the rest: GC, JIT, the rabbit client's I/O threads, the monitor)
  private static final ThreadMXBean THREADS = ManagementFactory.getThreadMXBean();
  private static final long[] lastCpu = new long[POOLS.length + 1];
  private static long lastWall = System.nanoTime();

  private static String cpuLine() {
    long[] cpu = new long[POOLS.length + 1];
    for (ThreadInfo t : THREADS.getThreadInfo(THREADS.getAllThreadIds())) {
      if (t == null) {
        continue;
      }
      for (int p = 0; p < POOLS.length; p++) {
        if (t.getThreadName().startsWith(POOLS[p])) {
          cpu[p] += Math.max(0, THREADS.getThreadCpuTime(t.getThreadId()));
        }
      }
    }
    cpu[POOLS.length] = ((com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean())
        .getProcessCpuTime();
    long wall = System.nanoTime() - lastWall;
    lastWall += wall;
    long total = cpu[POOLS.length] - lastCpu[POOLS.length];
    List<String> parts = new ArrayList<>();
    long pools = 0;
    for (int p = 0; p < POOLS.length; p++) {
      long used = cpu[p] - lastCpu[p];
      pools += used;
      parts.add(POOLS[p].replace("-", "") + "s=" + 100 * used / wall + "%");
    }
    System.arraycopy(cpu, 0, lastCpu, 0, cpu.length);
    return "cpu=" + 100 * total / wall + "% " + String.join(" ", parts) + " other=" + 100 * (total - pools) / wall + "%";
  }
}
