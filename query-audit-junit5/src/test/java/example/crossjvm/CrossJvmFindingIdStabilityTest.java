package example.crossjvm;

import static org.assertj.core.api.Assertions.assertThat;

import com.jayway.jsonpath.JsonPath;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Runs the same audited scenarios in two separate JVMs and compares the finding IDs in their JSON
 * reports. Real Hibernate proxy classes carry a random per-JVM suffix, so any such name that leaks
 * into a finding's call site makes the IDs differ between the two runs.
 */
class CrossJvmFindingIdStabilityTest {

  private static final Pattern FINDING_ID = Pattern.compile("qa-finding-v1:[0-9a-f]{64}");
  private static final List<String> SCENARIOS =
      List.of(
          "lazyManyToOneInLoop()",
          "lazyCollectionInLoop()",
          "streamLambdaLoadsLazyAssociation()");

  @TempDir Path tempDir;

  @Test
  void findingIdsAreStableAcrossSeparateJvms() throws Exception {
    Map<String, List<String>> firstJvm = runScenariosInFreshJvm("jvm-1");
    Map<String, List<String>> secondJvm = runScenariosInFreshJvm("jvm-2");

    assertThat(firstJvm.keySet()).containsExactlyInAnyOrderElementsOf(SCENARIOS);
    assertThat(secondJvm.keySet()).containsExactlyInAnyOrderElementsOf(SCENARIOS);
    for (String scenario : SCENARIOS) {
      assertThat(firstJvm.get(scenario))
          .as(scenario + " in the first JVM")
          .isNotEmpty()
          .allMatch(id -> FINDING_ID.matcher(id).matches());
    }
    assertThat(firstJvm)
        .as("finding IDs must not depend on the JVM that produced them")
        .isEqualTo(secondJvm);
  }

  private Map<String, List<String>> runScenariosInFreshJvm(String name) throws Exception {
    Path output = tempDir.resolve(name);
    Files.createDirectories(output);
    Path log = output.resolve("child.log");
    Process process =
        new ProcessBuilder(
                javaExecutable(),
                "-cp",
                runtimeClasspath(),
                CrossJvmFindingIdLauncher.class.getName(),
                output.toString())
            .redirectErrorStream(true)
            .redirectOutput(log.toFile())
            .start();
    boolean finished = process.waitFor(3, TimeUnit.MINUTES);
    if (!finished) {
      process.destroyForcibly();
    }
    assertThat(finished)
        .as("fresh JVM timed out; child log:%n%s", log(log))
        .isTrue();
    assertThat(process.exitValue())
        .as("fresh JVM failed; child log:%n%s", log(log))
        .isZero();
    return findingIdsByScenario(output.resolve("report.json"));
  }

  private static Map<String, List<String>> findingIdsByScenario(Path report) throws Exception {
    assertThat(report).isRegularFile();
    String json = Files.readString(report);
    List<?> incompleteReasons = JsonPath.read(json, "$.incompleteReasons");
    assertThat(incompleteReasons).as("incomplete audit reasons in " + report).isEmpty();
    List<?> reports = JsonPath.read(json, "$.reports");
    Map<String, List<String>> ids = new LinkedHashMap<>();
    for (Object entry : reports) {
      Map<?, ?> testReport = (Map<?, ?>) entry;
      String testName = String.valueOf(testReport.get("testName"));
      List<String> findingIds = new ArrayList<>();
      for (Object item : (List<?>) testReport.get("confirmedIssues")) {
        Map<?, ?> finding = (Map<?, ?>) item;
        assertThat(finding.get("type")).as(testName).isEqualTo("n-plus-one");
        findingIds.add(String.valueOf(finding.get("findingId")));
      }
      ids.put(testName, findingIds);
    }
    return ids;
  }

  private static String javaExecutable() {
    boolean windows = System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("win");
    return Path.of(System.getProperty("java.home"), "bin", windows ? "java.exe" : "java")
        .toString();
  }

  private static String runtimeClasspath() {
    String configured = System.getProperty("queryAudit.testRuntimeClasspath");
    return configured != null && !configured.isBlank()
        ? configured
        : System.getProperty("java.class.path");
  }

  private static String log(Path log) throws Exception {
    // The child JVM writes its console with the platform encoding; decode leniently for diagnostics.
    return Files.isRegularFile(log)
        ? new String(Files.readAllBytes(log), StandardCharsets.UTF_8)
        : "(no log)";
  }
}
