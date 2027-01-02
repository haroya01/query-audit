package example.crossjvm;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.platform.engine.discovery.DiscoverySelectors;
import org.junit.platform.launcher.LauncherDiscoveryRequest;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;

/**
 * Child-process entry point for {@link CrossJvmFindingIdStabilityTest}. Runs the cross-JVM
 * scenarios in this JVM and writes their QueryAudit JSON report to the directory in {@code args[0]}.
 */
public final class CrossJvmFindingIdLauncher {

  static final String ENABLED = "queryaudit.test.crossJvmFindingIds";

  private CrossJvmFindingIdLauncher() {}

  public static void main(String[] args) throws Exception {
    if (args.length != 1) {
      System.err.println("Usage: CrossJvmFindingIdLauncher <report-output-dir>");
      System.exit(2);
    }
    Path output = Path.of(args[0]);
    Files.createDirectories(output);
    System.setProperty(ENABLED, "true");
    System.setProperty("queryAudit.reportFormat", "json");
    System.setProperty("queryAudit.reportOutputDir", output.toString());
    LauncherDiscoveryRequest request =
        LauncherDiscoveryRequestBuilder.request()
            .selectors(DiscoverySelectors.selectClass(CrossJvmFindingIdScenarios.class))
            .configurationParameter("junit.jupiter.execution.parallel.enabled", "false")
            .build();
    LauncherFactory.create().execute(request);
    if (!Files.isRegularFile(output.resolve("report.json"))) {
      System.err.println("QueryAudit did not write report.json under " + output);
      System.exit(1);
    }
  }
}
