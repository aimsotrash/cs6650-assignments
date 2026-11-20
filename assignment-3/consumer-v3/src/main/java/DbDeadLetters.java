import com.google.gson.Gson;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.GetResponse;
import model.SwipeMessage;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;

// the database's dead-letter queue: skitrak.db.dead on the first broker. a batch the writers can't write (the
// circuit breaker is open, or the batch failed every retry) is parked here, so its swipes are safe and can be acked,
// and the consumers keep going. the replayer (run(), its own thread) writes the parked batches once the breaker is
// closed again. one message per batch: the swipes in their queue format, as a JSON array
public class DbDeadLetters implements Runnable {
  static final String QUEUE = "skitrak.db.dead";
  // batches that can't be read or never write (a poison batch): kept here for a person, out of the replay loop
  static final String BAD_QUEUE = "skitrak.db.bad";
  private static final int MAX_TRIES = 5;
  // this process's id, on every batch it parks. this process counted those swipes in the leaderboard when it took
  // them off the queue; a batch parked by an earlier run (before a restart) is in neither the database nor the
  // leaderboard loaded at startup, so the replayer counts it
  private static final String RUN_ID = UUID.randomUUID().toString();
  private static final Gson gson = new Gson();

  private final Connection connection;
  private final CircuitBreaker breaker;
  private final Consumer<SwipeMessage> count;   // hands a replayed swipe to the aggregator pool
  private final DbWriter writer;                // for its tryWrite (its own connection); never run as a thread
  private Channel publish;                      // confirm mode, used by the writers one at a time (synchronized)
  private java.sql.Connection lookup;           // replayer thread only: which ids of a batch are already written
  private volatile boolean stopped;
  final LongAdder replayed = new LongAdder();

  public DbDeadLetters(Connection connection, CircuitBreaker breaker, Consumer<SwipeMessage> count) throws IOException {
    this.connection = connection;
    this.breaker = breaker;
    this.count = count;
    this.writer = new DbWriter("db-replayer", 0, false, new DbWriter.Stats(), breaker, null, null);
    try (Channel ch = connection.createChannel()) {
      ch.queueDeclare(QUEUE, true, false, false, null);
      ch.queueDeclare(BAD_QUEUE, true, false, false, null);
    } catch (Exception e) {
      throw new IOException("can't declare " + QUEUE, e);
    }
  }

  // called by a writer; true once the broker has confirmed the batch (persistent)
  public boolean park(List<SwipeMessage> batch) {
    return publish(QUEUE, gson.toJson(batch).getBytes(StandardCharsets.UTF_8), Map.of("run", RUN_ID, "tries", 0));
  }

  private synchronized boolean publish(String queue, byte[] body, Map<String, Object> headers) {
    try {
      if (publish == null || !publish.isOpen()) {
        publish = connection.createChannel();
        publish.confirmSelect();
      }
      AMQP.BasicProperties props = new AMQP.BasicProperties.Builder().deliveryMode(2).headers(headers).build();
      publish.basicPublish("", queue, props, body);
      publish.waitForConfirmsOrDie(5000);
      return true;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    } catch (Exception e) {
      System.out.println("[db-dead-letters] can't publish to " + queue + ": " + e);
      return false;
    }
  }

  // which of these swipes are already in the database (an earlier run wrote them before the batch was parked)
  private Set<String> written(List<SwipeMessage> batch) throws SQLException {
    if (lookup == null) {
      Properties props = new Properties();
      props.setProperty("user", Config.DB_USER);
      props.setProperty("password", Config.DB_PASS);
      props.setProperty("connectTimeout", "5");
      props.setProperty("socketTimeout", "10");   // same as DbWriter
      lookup = DriverManager.getConnection(Config.DB_URL, props);
    }
    String[] ids = new String[batch.size()];
    for (int i = 0; i < ids.length; i++) {
      ids[i] = batch.get(i).getUuid().toString();
    }
    Set<String> found = new HashSet<>();
    try (PreparedStatement ps = lookup.prepareStatement("SELECT event_id FROM swipes WHERE event_id = ANY(?)")) {
      ps.setArray(1, lookup.createArrayOf("uuid", ids));
      try (ResultSet rs = ps.executeQuery()) {
        while (rs.next()) {
          found.add(rs.getString(1));
        }
      }
    } catch (SQLException e) {
      try {
        lookup.close();
      } catch (SQLException ignored) {
        // already broken
      }
      lookup = null;
      throw e;
    }
    return found;
  }

  public void stop() {
    stopped = true;
  }

  // the replayer: one parked batch at a time, only while the breaker is closed (the database is taking writes)
  @Override
  public void run() {
    Channel channel = null;
    while (!stopped) {
      try {
        if (channel == null || !channel.isOpen()) {
          channel = connection.createChannel();
        }
        GetResponse parked = breaker.state() == CircuitBreaker.State.CLOSED ? channel.basicGet(QUEUE, false) : null;
        if (parked == null) {
          Thread.sleep(1000);
          continue;
        }
        long tag = parked.getEnvelope().getDeliveryTag();
        Map<String, Object> headers = parked.getProps().getHeaders();
        if (headers == null) {
          headers = Map.of();
        }
        String run = String.valueOf(headers.get("run"));
        boolean otherRun = !RUN_ID.equals(run);
        int tries = headers.get("tries") instanceof Number ? ((Number) headers.get("tries")).intValue() : 0;
        List<SwipeMessage> batch = new ArrayList<>();
        try {
          for (SwipeMessage s : gson.fromJson(new String(parked.getBody(), StandardCharsets.UTF_8),
              SwipeMessage[].class)) {
            s.validate();
            batch.add(s);
          }
        } catch (RuntimeException e) {
          System.out.println("[db-replayer] unreadable batch moved to " + BAD_QUEUE + ": " + e);
          if (publish(BAD_QUEUE, parked.getBody(), Map.of("run", run, "tries", tries))) {
            channel.basicAck(tag, false);
          } else {
            channel.basicNack(tag, false, true);
            Thread.sleep(5000);
          }
          continue;
        }
        if (otherRun) {
          // an earlier run may have committed part of this batch before it was parked: those swipes are in the
          // leaderboard loaded at startup (AggregatorPool skips the marked ones), the rest are counted below
          try {
            Set<String> found = written(batch);
            for (SwipeMessage s : batch) {
              s.setPersistedBefore(found.contains(s.getUuid().toString()));
            }
          } catch (SQLException e) {
            System.out.println("[db-replayer] can't look up a parked batch: " + e.getMessage());
            channel.basicNack(tag, false, true);
            Thread.sleep(5000);
            continue;
          }
        }
        if (writer.tryWrite(batch)) {
          if (otherRun) {
            batch.forEach(count);
          }
          channel.basicAck(tag, false);
          replayed.add(batch.size());
        } else {
          // a batch that keeps failing goes to the bad queue, else to the back of the queue with its count up,
          // so it can't block the ones behind it. a failure that tripped the breaker is the database being down,
          // not the batch, so it doesn't count
          if (breaker.state() == CircuitBreaker.State.CLOSED) {
            tries++;
          }
          boolean bad = tries >= MAX_TRIES;
          if (bad) {
            System.out.println("[db-replayer] batch of " + batch.size() + " failed " + MAX_TRIES + " times, moved to "
                + BAD_QUEUE);
          }
          if (publish(bad ? BAD_QUEUE : QUEUE, parked.getBody(), Map.of("run", run, "tries", tries))) {
            channel.basicAck(tag, false);
          } else {
            channel.basicNack(tag, false, true);
          }
          Thread.sleep(5000);
        }
      } catch (InterruptedException e) {
        return;
      } catch (Exception e) {
        // a broken channel (recovering connection): logged, the channel is reopened, its unacked batch is requeued
        System.out.println("[db-replayer] " + e);
        try {
          if (channel != null) {
            channel.close();   // its unacked batch goes back to the queue
          }
        } catch (Exception ignored) {
          // already closed
        }
        channel = null;
        try {
          Thread.sleep(5000);
        } catch (InterruptedException ie) {
          return;
        }
      }
    }
  }
}
