package example.crossjvm;

import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Test-only application for the cross-JVM finding ID test. The entities live outside the {@code
 * io.queryaudit} package, as in a real consumer project, so generated Hibernate proxy class names
 * are not skipped as framework frames by their package prefix.
 */
@SpringBootApplication
public class CrossJvmTestApplication {}
