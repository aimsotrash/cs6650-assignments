import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

// assignment 3: measures read-your-own-writes while the load test runs. every 100 ms: POST a swipe, read the skier's
// stats straight away (is the swipe in them yet?), then again with ?after=<the swipe's eventId> (the server waits
// until it is in the database: for how long?). probes use day 2 and a new skier each time, and the load uses day 1,
// so "the swipe is in the stats" just means "day 2 is in the stats"
public class ReadYourWritesProbe implements Runnable {
  private static final Pattern EVENT_ID = Pattern.compile("\"eventId\":\"([0-9a-f-]+)\"");
  private static final Pattern TOTAL_RUNS = Pattern.compile("\"totalRuns\":(\\d+)");
  private static final Pattern WAITED = Pattern.compile("\"waitedMs\":(\\d+)");
  private static final int PROBE_DAY = 2;

  private final String serverUrl;
  private final HttpClient client;
  private volatile boolean stopped;
  private int probes;
  private int staleRightAway;
  private int missingAfterWait;
  private final List<Long> waits = new ArrayList<>();

  public ReadYourWritesProbe(String serverUrl, HttpClient client) {
    this.serverUrl = serverUrl;
    this.client = client;
  }

  public void stop() {
    stopped = true;
  }

  @Override
  public void run() {
    int skierID = ThreadLocalRandom.current().nextInt(90000);   // a new skier per probe, from a random start
    while (!stopped) {
      try {
        probe(++skierID % 100000 + 1);
        Thread.sleep(100);
      } catch (InterruptedException e) {
        return;
      } catch (Exception e) {
        // a failed request: skip this probe
      }
    }
  }

  private void probe(int skierID) throws Exception {
    int resortID = ThreadLocalRandom.current().nextInt(SkierClient.numResorts) + 1;
    // a skier from an earlier run may already have the probe day, so "fresh" = more runs than before the POST
    long runsBefore = totalRuns(stats(skierID, ""));
    HttpResponse<String> post = client.send(HttpRequest.newBuilder()
        .uri(URI.create(serverUrl + "/skiers/" + resortID + "/seasons/" + SkierClient.SEASON_ID + "/days/" + PROBE_DAY
            + "/skiers/" + skierID))
        .header("Content-Type", "application/json").timeout(Duration.ofSeconds(10))
        .POST(HttpRequest.BodyPublishers.ofString("{\"time\": 100, \"liftID\": 5}")).build(),
        HttpResponse.BodyHandlers.ofString());
    Matcher id = EVENT_ID.matcher(post.body());
    if (post.statusCode() != 201 || !id.find()) {
      return;
    }
    String rightAway = stats(skierID, "");
    String afterWait = stats(skierID, "?after=" + id.group(1));
    Matcher waited = WAITED.matcher(afterWait);
    synchronized (this) {
      probes++;
      if (totalRuns(rightAway) <= runsBefore) {
        staleRightAway++;
      }
      if (!afterWait.contains("\"persisted\":true")) {
        missingAfterWait++;
      }
      if (waited.find()) {
        waits.add(Long.parseLong(waited.group(1)));
      }
    }
  }

  private String stats(int skierID, String query) throws Exception {
    return client.send(HttpRequest.newBuilder().uri(URI.create(serverUrl + "/skiers/" + skierID + "/stats" + query))
        .timeout(Duration.ofSeconds(10)).GET().build(), HttpResponse.BodyHandlers.ofString()).body();
  }

  private static long totalRuns(String stats) {
    Matcher m = TOTAL_RUNS.matcher(stats);
    return m.find() ? Long.parseLong(m.group(1)) : 0;   // a skier with no swipes yet has none
  }

  public synchronized void print() {
    System.out.println("===== Read your own writes (probe during the main phase) =====");
    if (probes == 0) {
      System.out.println("no probes");
      return;
    }
    long[] w = waits.stream().mapToLong(Long::longValue).sorted().toArray();
    System.out.printf("Probes: %d, stats read right after the POST missed the swipe: %d (%.1f%%)%n", probes,
        staleRightAway, 100.0 * staleRightAway / probes);
    System.out.println("With ?after=<eventId>: missing after the wait: " + missingAfterWait
        + (w.length == 0 ? "" : ", server wait ms p50/p95/p99/max: " + SkierClient.percentile(w, 50) + "/"
        + SkierClient.percentile(w, 95) + "/" + SkierClient.percentile(w, 99) + "/" + w[w.length - 1]));
  }
}
