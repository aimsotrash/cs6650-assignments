import com.rabbitmq.client.ConnectionFactory;

// settings come from environment variables (deployment/consumer.env), defaults are for running locally
final class Config {
  static final String RABBIT_HOST = env("RABBIT_HOST", "localhost");
  // more than one broker (comma separated, the same list as the servers'): the resorts are split between them,
  // resort r is on broker (r-1) % n. the first one also carries the leaderboard backplane and the DB dead-letter queue
  static final String[] RABBIT_HOSTS = env("RABBIT_HOSTS", RABBIT_HOST).split(",");
  static final String RABBIT_USER = env("RABBIT_USER", "guest");
  static final String RABBIT_PASS = env("RABBIT_PASS", "guest");

  // unacked messages per resort channel. a swipe is acked only once its batch is in the database, so this has to
  // be well above BATCH_SIZE or a channel stops getting messages before its writer's batch is full
  static final int PREFETCH = envInt("PREFETCH", 2000);
  // the aggregator pool: resort r is always aggregated by thread (r-1) % AGGREGATOR_THREADS (keeps each resort in order)
  static final int AGGREGATOR_THREADS = envInt("AGGREGATOR_THREADS", 2);
  // leaderboard size; 20 is the course's starting value
  static final int TOP_N = envInt("TOP_N", 20);
  static final int HEALTH_PORT = envInt("HEALTH_PORT", 8081);

  // postgres, and the write-behind batches: a writer writes when it has BATCH_SIZE swipes, or FLUSH_MS after the
  // oldest swipe in its buffer arrived, whichever comes first (chosen with WriteBench, load-tests/bench/2*)
  static final String DB_URL = env("DB_URL", "jdbc:postgresql://localhost:5432/skitrak");
  static final String DB_USER = env("DB_USER", "skitrak");
  static final String DB_PASS = env("DB_PASS", "skitrak");
  static final int BATCH_SIZE = envInt("BATCH_SIZE", 1000);
  static final int FLUSH_MS = envInt("FLUSH_MS", 100);

  // what a writer does when a batch fails: tries it RETRY_ATTEMPTS times, waiting RETRY_BASE_MS, then twice as long
  // each time (100, 200, 400 ms ...), then parks it in the DB dead-letter queue. BREAKER_FAILURES failed tries in a
  // row (any writer) open the circuit breaker for BREAKER_OPEN_MS: batches go straight to the dead-letter queue
  static final int RETRY_ATTEMPTS = envInt("RETRY_ATTEMPTS", 3);
  static final int RETRY_BASE_MS = envInt("RETRY_BASE_MS", 100);
  static final int BREAKER_FAILURES = envInt("BREAKER_FAILURES", 5);
  static final int BREAKER_OPEN_MS = envInt("BREAKER_OPEN_MS", 5000);

  private Config() {}

  // the broker a resort's queue is on
  static String brokerOf(int resortID) {
    return RABBIT_HOSTS[(resortID - 1) % RABBIT_HOSTS.length].trim();
  }

  static ConnectionFactory connectionFactory(String host) {
    ConnectionFactory factory = new ConnectionFactory();
    factory.setHost(host.trim());
    factory.setUsername(RABBIT_USER);
    factory.setPassword(RABBIT_PASS);
    // automatic recovery is on by default: after a dropped connection the client reconnects and re-creates the
    // channels, qos and consumers. the unacked messages are redelivered: the database skips the ones it already
    // has (event_id is the primary key) and the aggregator skips the ones it already counted
    factory.setNetworkRecoveryInterval(2000);
    return factory;
  }

  static String env(String name, String def) {
    String value = System.getenv(name);
    return value == null || value.isEmpty() ? def : value;
  }

  static int envInt(String name, int def) {
    return Integer.parseInt(env(name, String.valueOf(def)));
  }
}
