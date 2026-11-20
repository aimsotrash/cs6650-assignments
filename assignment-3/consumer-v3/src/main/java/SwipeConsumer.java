import com.google.gson.Gson;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.Envelope;
import model.SwipeMessage;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

// consumes one resort's queue (manual acks, week 6). for each swipe: parse it, hand it to the aggregator pool (the
// live leaderboard) and to the resort's DB writer, and go on with the next message. the swipe is acked later, by
// the writer, once its batch is in the database (or parked in the DB dead-letter queue): a crash before that means
// rabbit delivers it again, and the database and the aggregator both skip what they already have
public class SwipeConsumer extends DefaultConsumer {
  private static final Gson gson = new Gson();
  static final AtomicLong rejected = new AtomicLong();

  private final AggregatorPool aggregators;
  private final DbWriter writer;
  private final CountDownLatch cancelled = new CountDownLatch(1);
  private Connection db;   // only for redelivered messages, see persisted()
  private long retryAfter;   // no lookups before this time (millis) after a failed one

  public SwipeConsumer(Channel channel, AggregatorPool aggregators, DbWriter writer) {
    super(channel);
    this.aggregators = aggregators;
    this.writer = writer;
  }

  @Override
  public void handleDelivery(String consumerTag, Envelope envelope, AMQP.BasicProperties properties, byte[] body)
      throws IOException {
    long tag = envelope.getDeliveryTag();
    SwipeMessage swipe;
    try {
      swipe = gson.fromJson(new String(body, StandardCharsets.UTF_8), SwipeMessage.class);
      swipe.validate();
    } catch (RuntimeException e) {
      // can't be read, retrying won't help: reject it and the queue dead-letters it to skitrak.dead
      rejected.incrementAndGet();
      synchronized (this) {
        getChannel().basicReject(tag, false);
      }
      return;
    }
    swipe.setDeliveryTag(tag);
    swipe.setRedelivered(envelope.isRedeliver());
    if (envelope.isRedeliver()) {
      // asked here, before this process's writer has the swipe: "in the database" can then only mean an earlier
      // run wrote it (the first crash test lost 6,556 swipes from the leaderboard when the aggregator
      // asked instead: by then our own writer had sometimes written them already)
      swipe.setPersistedBefore(persisted(swipe));
    }
    aggregators.submit(swipe);
    try {
      writer.add(swipe);   // the buffer holds more than PREFETCH, so this doesn't wait
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  // a primary key lookup on this consumer's own connection (opened on the first redelivery; redeliveries only come
  // after a crash or a dropped connection). if the database can't be asked, the swipe counts as not persisted
  // (a leaderboard that may count it twice after a crash during a database outage, rather than one that stops)
  private boolean persisted(SwipeMessage swipe) {
    if (System.currentTimeMillis() < retryAfter) {
      return false;   // can double-count in memory only, never in the DB (its writes skip duplicates)
    }
    try {
      if (db == null) {
        Properties props = new Properties();
        props.setProperty("user", Config.DB_USER);
        props.setProperty("password", Config.DB_PASS);
        props.setProperty("connectTimeout", "5");
        props.setProperty("socketTimeout", "10");   // same as DbWriter
        db = DriverManager.getConnection(Config.DB_URL, props);
      }
      try (PreparedStatement ps = db.prepareStatement("SELECT 1 FROM swipes WHERE event_id = ?")) {
        ps.setObject(1, swipe.getUuid());
        try (ResultSet rs = ps.executeQuery()) {
          return rs.next();
        }
      }
    } catch (SQLException e) {
      System.out.println("[consumer] can't check a redelivered swipe in the database: " + e.getMessage());
      try {
        if (db != null) {
          db.close();
        }
      } catch (SQLException ignored) {
        // already broken
      }
      db = null;
      retryAfter = System.currentTimeMillis() + 5000;
      return false;
    }
  }

  // called by this resort's DB writer: everything up to tag is safe. multiple = true acks all of this channel's
  // messages up to it; they were handed to the writer in order and it writes them in order. the lock keeps the
  // writer's ack and the consumer thread's reject from writing to the channel at the same time
  public synchronized void ack(long tag) {
    try {
      getChannel().basicAck(tag, true);
    } catch (IOException | RuntimeException e) {
      // channel closed or recovering: these messages are delivered again and both the database and the
      // aggregator skip them (after recovery, the client drops acks for tags from before it)
    }
  }

  @Override
  public void handleCancelOk(String consumerTag) {
    cancelled.countDown();
  }

  // stop getting messages and wait until the ones already delivered are handed over: the client calls
  // handleCancelOk only after every earlier delivery on this channel
  void cancelAndWait() {
    try {
      getChannel().basicCancel(getConsumerTag());
      cancelled.await(10, TimeUnit.SECONDS);
    } catch (IOException | RuntimeException e) {
      // channel already closed: its unacked messages go back to the queue
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
