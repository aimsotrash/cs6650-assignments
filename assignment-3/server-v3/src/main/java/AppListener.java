import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import javax.servlet.ServletContextEvent;
import javax.servlet.ServletContextListener;

// opens the rabbit pieces (a channel pool per broker, the backplane listener) and the database pool when the app is
// deployed, and closes them when it's undeployed
public class AppListener implements ServletContextListener {
  static final String DB_ATTR = "dataSource";   // ServletContext attribute name

  private ChannelPool[] pools;   // one per broker, pools[(resort-1) % n]
  private LeaderboardRelay relay;
  private HikariDataSource dataSource;

  @Override
  public void contextInitialized(ServletContextEvent sce) {
    pools = new ChannelPool[Config.RABBIT_HOSTS.length];
    for (int i = 0; i < pools.length; i++) {
      pools[i] = new ChannelPool(Config.connectionFactory(Config.RABBIT_HOSTS[i]), Config.CHANNEL_POOL_SIZE);
      try {
        pools[i].init();
      } catch (Exception e) {
        // not fatal: the first swipe that borrows a channel connects again
        System.err.println("[AppListener] rabbit " + Config.RABBIT_HOSTS[i] + " not ready at startup: " + e);
      }
    }
    sce.getServletContext().setAttribute(ChannelPool.ATTR, pools);

    relay = new LeaderboardRelay();
    relay.start();

    HikariConfig db = new HikariConfig();
    db.setJdbcUrl(Config.DB_URL);
    // the driver is in the webapp's WEB-INF/lib, which DriverManager (Hikari's default way to find it from the URL)
    // doesn't see under Tomcat: name the class so Hikari loads it itself
    db.setDriverClassName("org.postgresql.Driver");
    db.setUsername(Config.DB_USER);
    db.setPassword(Config.DB_PASS);
    db.setMaximumPoolSize(Config.DB_POOL_SIZE);
    db.setConnectionTimeout(Math.max(250, Config.DB_WAIT_MS));   // Hikari's minimum is 250 ms
    db.addDataSourceProperty("options", "-c statement_timeout=5000");   // a slow query can't hold a connection for long
    db.setPoolName("skitrak-db");
    db.setReadOnly(true);   // the server only reads; the consumer writes
    // not fatal if the database isn't up yet: the pool keeps trying, and /stats answers 503 until it is
    db.setInitializationFailTimeout(-1);
    dataSource = new HikariDataSource(db);
    sce.getServletContext().setAttribute(DB_ATTR, dataSource);
  }

  @Override
  public void contextDestroyed(ServletContextEvent sce) {
    relay.stop();
    for (ChannelPool pool : pools) {
      pool.close();
    }
    dataSource.close();
  }
}
