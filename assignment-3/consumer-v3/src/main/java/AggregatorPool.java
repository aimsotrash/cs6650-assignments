import model.LeaderboardMessage;
import model.SwipeMessage;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

// the statistics aggregator pool: AGGREGATOR_THREADS single threads, resort r always on thread (r-1) % n, so each
// resort's swipes are counted in queue order (the leaderboard relies on it, like in assignment 2). the consumer
// threads hand swipes over and go on; the database writes happen separately, behind (DbWriter)
public class AggregatorPool {
  private final ExecutorService[] threads;
  private final Aggregator aggregator;
  private final Broadcaster broadcaster;

  public AggregatorPool(int size, Aggregator aggregator, Broadcaster broadcaster) {
    this.aggregator = aggregator;
    this.broadcaster = broadcaster;
    threads = new ExecutorService[size];
    for (int i = 0; i < size; i++) {
      String name = "aggregator-" + (i + 1);
      threads[i] = Executors.newSingleThreadExecutor(r -> new Thread(r, name));
    }
  }

  public void submit(SwipeMessage swipe) {
    threads[(swipe.getResort() - 1) % threads.length].execute(() -> aggregate(swipe));
  }

  private void aggregate(SwipeMessage swipe) {
    try {
      // a redelivered swipe this process hasn't counted, that the database already had when the consumer thread
      // took it back (SwipeConsumer, before our own writer could have written it): an earlier run's batch had
      // committed it, so it's in the leaderboard loaded at startup
      if (swipe.isPersistedBefore() && !aggregator.counted(swipe)) {
        aggregator.skipPersisted(swipe);
        return;
      }
      LeaderboardMessage update = aggregator.apply(swipe);
      if (update != null) {
        broadcaster.publish(String.valueOf(swipe.getResort()), update);
      }
    } catch (RuntimeException e) {
      // the swipe is still written to the database (that's separate); only the live count misses it
      System.out.println("[aggregator] skipped a swipe: " + e);
    }
  }

  // finish what was handed over, then stop
  public void stop() throws InterruptedException {
    for (ExecutorService t : threads) {
      t.shutdown();
    }
    for (ExecutorService t : threads) {
      t.awaitTermination(10, TimeUnit.SECONDS);
    }
  }
}
