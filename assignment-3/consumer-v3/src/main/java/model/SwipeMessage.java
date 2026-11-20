package model;

import java.time.Instant;
import java.util.UUID;

// a swipe as it comes off the queue (same format server-v3 publishes)
public class SwipeMessage {
  private String eventId;
  private String resortID;
  private String dayID;
  private String skierID;
  private String liftID;
  private int vertical;
  private int time;
  private String timestamp;
  private String serverId;

  // parsed by validate()
  private transient UUID uuid;
  private transient int resort;
  private transient int day;
  private transient int skier;
  private transient int lift;
  private transient long ingestMillis;
  // set by the consumer and the DB writer: the RabbitMQ delivery tag (acked once the swipe is in the database),
  // whether RabbitMQ delivered it before (and if so, whether the database already had it when it came back), and
  // when it went into the writer's buffer (for the flush interval)
  private transient long deliveryTag;
  private transient boolean redelivered;
  private transient boolean persistedBefore;
  private transient long bufferedNanos;

  public SwipeMessage() {}   // gson

  // a swipe made up by WriteBench, already parsed
  public SwipeMessage(UUID uuid, int resort, int day, int skier, int lift, int vertical, int time, long ingestMillis) {
    this.uuid = uuid;
    this.resort = resort;
    this.day = day;
    this.skier = skier;
    this.lift = lift;
    this.vertical = vertical;
    this.time = time;
    this.ingestMillis = ingestMillis;
  }

  // throws if the message is missing something or a value doesn't fit its database column; a message that fails
  // here can't ever be processed. checked here because one bad row would make the whole batch's insert fail
  public void validate() {
    if (eventId == null || resortID == null || dayID == null || skierID == null || liftID == null || timestamp == null) {
      throw new IllegalArgumentException("incomplete swipe message");
    }
    uuid = UUID.fromString(eventId);
    resort = Integer.parseInt(resortID);
    day = Integer.parseInt(dayID);
    skier = Integer.parseInt(skierID);
    lift = Integer.parseInt(liftID);
    ingestMillis = Instant.parse(timestamp).toEpochMilli();
    // smallint columns (resort, day, lift, vertical, time), skier 1-100000 (a bit each in active_skiers), same
    // limits as the server checks
    if (resort < 1 || resort > Short.MAX_VALUE || day < 1 || day > 366 || skier < 1 || skier > 100000
        || lift < 1 || lift > 40 || vertical < 1 || vertical > Short.MAX_VALUE || time < 1 || time > 360) {
      throw new IllegalArgumentException("swipe value out of range");
    }
  }

  public String getEventId() { return eventId; }
  public String getResortID() { return resortID; }
  public String getDayID() { return dayID; }
  public String getSkierID() { return skierID; }
  public String getServerId() { return serverId; }

  public UUID getUuid() { return uuid; }
  public int getResort() { return resort; }
  public int getDay() { return day; }
  public int getSkier() { return skier; }
  public int getLift() { return lift; }
  public int getVertical() { return vertical; }
  public int getTime() { return time; }
  public long getIngestMillis() { return ingestMillis; }

  public long getDeliveryTag() { return deliveryTag; }
  public void setDeliveryTag(long deliveryTag) { this.deliveryTag = deliveryTag; }
  public boolean isRedelivered() { return redelivered; }
  public void setRedelivered(boolean redelivered) { this.redelivered = redelivered; }
  public boolean isPersistedBefore() { return persistedBefore; }
  public void setPersistedBefore(boolean persistedBefore) { this.persistedBefore = persistedBefore; }
  public long getBufferedNanos() { return bufferedNanos; }
  public void setBufferedNanos(long bufferedNanos) { this.bufferedNanos = bufferedNanos; }
}
