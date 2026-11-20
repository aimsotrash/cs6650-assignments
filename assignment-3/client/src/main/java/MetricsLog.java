import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

// assignment 3: after the load test, wait until the database has caught up with the write-behind (the persisted
// count stops growing), then call the metrics API and log the result (also saved as metrics.json)
public class MetricsLog {
  private static final Pattern PERSISTED = Pattern.compile("\"persistedSwipes\":\\s*(\\d+)");
  private static final long MAX_WAIT_MS = 120_000;

  public static void log(String serverUrl, HttpClient client, String outputFolder, long lastSwipeMillis)
      throws IOException, InterruptedException {
    long last = -1;
    int unchanged = 0;
    long start = System.currentTimeMillis();
    long changedAt = start;   // when the count last went up
    // the count is read on every call (only the slow analytics are cached): two reads in a row a second apart
    // with the same count = caught up
    while (unchanged < 2 && System.currentTimeMillis() - start < MAX_WAIT_MS) {
      Matcher m = PERSISTED.matcher(get(serverUrl + "/metrics", client));
      long persisted = m.find() ? Long.parseLong(m.group(1)) : -1;
      if (persisted == last) {
        unchanged++;
      } else {
        unchanged = 0;
        changedAt = System.currentTimeMillis();
      }
      last = persisted;
      if (unchanged < 2) {
        Thread.sleep(1000);
      }
    }
    String metrics = get(serverUrl + "/metrics?fresh=1", client);
    System.out.println("===== Metrics API (" + serverUrl + "/metrics) =====");
    System.out.println("Database caught up about " + Math.max(0, changedAt - lastSwipeMillis) / 1000.0
        + " s after the last swipe was accepted (polled every second); persisted swipes: " + last);
    System.out.println(metrics);
    Files.write(Paths.get(outputFolder, "metrics.json"), metrics.getBytes(StandardCharsets.UTF_8));
  }

  private static String get(String url, HttpClient client) throws IOException, InterruptedException {
    return client.send(HttpRequest.newBuilder().uri(URI.create(url)).timeout(Duration.ofSeconds(60)).GET().build(),
        HttpResponse.BodyHandlers.ofString()).body();
  }
}
