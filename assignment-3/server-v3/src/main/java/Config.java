import com.rabbitmq.client.ConnectionFactory;

import java.net.InetAddress;

// settings come from environment variables (set them in /opt/tomcat9/bin/setenv.sh), defaults are for running locally
final class Config {
  static final String RABBIT_HOST = env("RABBIT_HOST", "localhost");
  // more than one broker (comma separated, the same list as the consumer's): the resorts are split between them,
  // resort r goes to broker (r-1) % n. the first one also carries the leaderboard backplane. default: just RABBIT_HOST
  static final String[] RABBIT_HOSTS = env("RABBIT_HOSTS", RABBIT_HOST).split(",");
  static final String RABBIT_USER = env("RABBIT_USER", "guest");
  static final String RABBIT_PASS = env("RABBIT_PASS", "guest");
  static final int CHANNEL_POOL_SIZE = Integer.parseInt(env("CHANNEL_POOL_SIZE", "64"));

  // postgres, for /skiers/{id}/stats and /metrics. the pool is also the bulkhead: at most DB_POOL_SIZE database
  // reads at once per server, and a request that can't get a connection within DB_WAIT_MS gets a 503 straight away,
  // so a slow database can't tie up the Tomcat threads that take swipes
  static final String DB_URL = env("DB_URL", "jdbc:postgresql://localhost:5432/skitrak");
  static final String DB_USER = env("DB_USER", "skitrak");
  static final String DB_PASS = env("DB_PASS", "skitrak");
  static final int DB_POOL_SIZE = Integer.parseInt(env("DB_POOL_SIZE", "8"));
  static final int DB_WAIT_MS = Integer.parseInt(env("DB_WAIT_MS", "1000"));
  // /stats?after=<eventId>: how long to wait for that swipe to reach the database, checking every 50 ms
  static final int READ_YOUR_WRITES_WAIT_MS = Integer.parseInt(env("READ_YOUR_WRITES_WAIT_MS", "1000"));

  // goes into every queue message as serverId
  static final String SERVER_ID = env("SERVER_ID", hostname());

  private Config() {}

  static ConnectionFactory connectionFactory(String host) {
    ConnectionFactory factory = new ConnectionFactory();
    factory.setHost(host.trim());
    factory.setUsername(RABBIT_USER);
    factory.setPassword(RABBIT_PASS);
    // the defaults (60 s connect, 60 s heartbeat, 10 min channel RPC) mean that if the broker host disappears
    // without closing the TCP connection, request threads hang for minutes before the pool notices and reconnects
    factory.setConnectionTimeout(5000);
    factory.setRequestedHeartbeat(10);
    factory.setChannelRpcTimeout(5000);
    return factory;
  }

  private static String env(String name, String def) {
    String value = System.getenv(name);
    return value == null || value.isEmpty() ? def : value;
  }

  private static String hostname() {
    try {
      return InetAddress.getLocalHost().getHostName();
    } catch (Exception e) {
      return "unknown";
    }
  }
}
