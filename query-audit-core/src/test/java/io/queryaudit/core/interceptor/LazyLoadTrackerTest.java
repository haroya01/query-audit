package io.queryaudit.core.interceptor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import example.app.LazyLoadStackTestCaller;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

/** Tests for {@link LazyLoadTracker}'s proxy detection and class name deproxying. */
class LazyLoadTrackerTest {

  // ====================================================================
  //  deproxyClassName tests
  // ====================================================================

  @Test
  void stopsRecordingAtTheEventLimitAndCountsWhatItDropped() {
    LazyLoadTracker tracker = new LazyLoadTracker(true, 3);
    tracker.start();
    for (int id = 0; id < 4; id++) {
      tracker.recordProxyResolved("com.example.User", id);
    }
    tracker.recordExplicitLoad("com.example.Team", 1, "Service.load:1");

    assertThat(tracker.getRecords()).hasSize(3);
    assertThat(tracker.getExplicitLoads()).isEmpty();
    assertThat(tracker.getDroppedEventCount()).isEqualTo(2);

    tracker.start();
    assertThat(tracker.getDroppedEventCount()).isZero();
  }

  @Test
  void appendingEventsAllocatesLinearly() {
    java.lang.management.ThreadMXBean threads =
        java.lang.management.ManagementFactory.getThreadMXBean();
    org.junit.jupiter.api.Assumptions.assumeTrue(
        threads instanceof com.sun.management.ThreadMXBean bean
            && bean.isThreadAllocatedMemorySupported());
    com.sun.management.ThreadMXBean bean = (com.sun.management.ThreadMXBean) threads;
    bean.setThreadAllocatedMemoryEnabled(true);

    long small = allocatedWhileRecording(bean, 10_000);
    long large = allocatedWhileRecording(bean, 20_000);

    assertThat((double) large / small).isLessThan(3.0);
  }

  private static long allocatedWhileRecording(com.sun.management.ThreadMXBean bean, int events) {
    LazyLoadTracker tracker = new LazyLoadTracker(true, events);
    tracker.start();
    long thread = Thread.currentThread().getId();
    long before = bean.getThreadAllocatedBytes(thread);
    for (int id = 0; id < events; id++) {
      tracker.recordProxyResolved("com.example.User", id);
    }
    long allocated = bean.getThreadAllocatedBytes(thread) - before;
    assertThat(tracker.getRecords()).hasSize(events);
    return allocated;
  }

  @Test
  void deproxyClassName_hibernateProxy_strippedCorrectly() {
    String proxied = "com.example.User$HibernateProxy$abc123def";
    assertThat(LazyLoadTracker.deproxyClassName(proxied)).isEqualTo("com.example.User");
  }

  @Test
  void deproxyClassName_byteBuddy_strippedCorrectly() {
    String proxied = "com.example.User$ByteBuddy$xyz789";
    assertThat(LazyLoadTracker.deproxyClassName(proxied)).isEqualTo("com.example.User");
  }

  @Test
  void deproxyClassName_cglib_strippedCorrectly() {
    String proxied = "com.example.User$$EnhancerByCGLIB$$abc";
    assertThat(LazyLoadTracker.deproxyClassName(proxied)).isEqualTo("com.example.User");
  }

  @Test
  void deproxyClassName_plainClass_unchanged() {
    String plain = "com.example.User";
    assertThat(LazyLoadTracker.deproxyClassName(plain)).isEqualTo("com.example.User");
  }

  @Test
  void deproxyClassName_simpleClass_unchanged() {
    String plain = "User";
    assertThat(LazyLoadTracker.deproxyClassName(plain)).isEqualTo("User");
  }

  // ====================================================================
  //  isProxyResolution tests
  // ====================================================================

  @Test
  void isProxyResolution_normalCall_returnsFalse() {
    // A normal call (like this test) should not be detected as proxy resolution
    assertThat(LazyLoadTracker.isProxyResolution()).isFalse();
  }

  @Test
  void isProxyResolution_hibernateProxyFrame_returnsTrue() {
    assertThat(FakeEntity$HibernateProxy$abc123.invoke(LazyLoadTracker::isProxyResolution))
        .isTrue();
  }

  @Test
  void isProxyResolution_byteBuddyFrame_returnsTrue() {
    assertThat(FakeEntity$ByteBuddy$xyz789.invoke(LazyLoadTracker::isProxyResolution)).isTrue();
  }

  @Test
  void isProxyResolution_cglibFrame_returnsTrue() {
    assertThat(FakeEntity$$EnhancerByCGLIB$$abc.invoke(LazyLoadTracker::isProxyResolution))
        .isTrue();
  }

  @Test
  void isProxyResolution_javassistFrame_returnsTrue() {
    assertThat(FakeEntity$$_jvst123.invoke(LazyLoadTracker::isProxyResolution)).isTrue();
  }

  @Test
  void isProxyResolution_byteBuddyInterceptor_requiresInterceptMethod() {
    assertThat(FakeByteBuddyInterceptor.intercept(LazyLoadTracker::isProxyResolution)).isTrue();
    assertThat(FakeByteBuddyInterceptor.otherMethod(LazyLoadTracker::isProxyResolution)).isFalse();
  }

  @Test
  void isProxyResolution_abstractLazyInitializer_requiresInitializeMethod() {
    assertThat(FakeAbstractLazyInitializer.initialize(LazyLoadTracker::isProxyResolution)).isTrue();
    assertThat(FakeAbstractLazyInitializer.otherMethod(LazyLoadTracker::isProxyResolution))
        .isFalse();
  }

  private static final class FakeEntity$HibernateProxy$abc123 {
    static <T> T invoke(Supplier<T> supplier) {
      return supplier.get();
    }
  }

  private static final class FakeEntity$ByteBuddy$xyz789 {
    static <T> T invoke(Supplier<T> supplier) {
      return supplier.get();
    }
  }

  private static final class FakeEntity$$EnhancerByCGLIB$$abc {
    static <T> T invoke(Supplier<T> supplier) {
      return supplier.get();
    }
  }

  private static final class FakeEntity$$_jvst123 {
    static <T> T invoke(Supplier<T> supplier) {
      return supplier.get();
    }
  }

  private static final class FakeByteBuddyInterceptor {
    static <T> T intercept(Supplier<T> supplier) {
      return supplier.get();
    }

    static <T> T otherMethod(Supplier<T> supplier) {
      return supplier.get();
    }
  }

  private static final class FakeAbstractLazyInitializer {
    static <T> T initialize(Supplier<T> supplier) {
      return supplier.get();
    }

    static <T> T otherMethod(Supplier<T> supplier) {
      return supplier.get();
    }
  }

  // ====================================================================
  //  PROXY_ROLE_PREFIX constant
  // ====================================================================

  @Test
  void proxyRolePrefix_isCorrect() {
    assertThat(LazyLoadTracker.PROXY_ROLE_PREFIX).isEqualTo("proxy:");
  }

  // ====================================================================
  //  Basic tracker lifecycle
  // ====================================================================

  @Test
  void startAndStop_lifecycle() {
    LazyLoadTracker tracker = new LazyLoadTracker();
    assertThat(tracker.isActive()).isFalse();
    assertThat(tracker.getRecords()).isEmpty();

    tracker.start();
    assertThat(tracker.isActive()).isTrue();

    tracker.stop();
    assertThat(tracker.isActive()).isFalse();
  }

  @Test
  void start_clearsExistingRecords() {
    LazyLoadTracker tracker = new LazyLoadTracker();
    // Manually add a record via collection event wouldn't work without Hibernate,
    // but we can verify start() clears after a stop/start cycle
    tracker.start();
    tracker.stop();
    tracker.start();
    assertThat(tracker.getRecords()).isEmpty();
  }

  // ====================================================================
  //  hasFindByIdInStack tests
  // ====================================================================

  @Test
  void hasFindByIdInStack_normalCall_returnsFalse() {
    assertThat(LazyLoadTracker.hasFindByIdInStack()).isFalse();
  }

  @Test
  void hasFindByIdInStack_withFindByIdInStack_returnsTrue() {
    // Simulate a call from a method named findById
    boolean result = callFromFindById();
    assertThat(result).isTrue();
  }

  @Test
  void hasFindByIdInStack_similarMethodName_returnsFalse() {
    assertThat(findByIds()).isFalse();
  }

  @Test
  void hasFindByIdInStack_jdkDynamicProxyFindById_returnsTrue() {
    RepositoryLike proxy =
        (RepositoryLike)
            Proxy.newProxyInstance(
                RepositoryLike.class.getClassLoader(),
                new Class<?>[] {RepositoryLike.class},
                (p, method, args) -> LazyLoadTracker.hasFindByIdInStack());

    assertThat(proxy.findById()).isTrue();
  }

  private interface RepositoryLike {
    boolean findById();
  }

  /** Helper that mimics a call stack containing {@code findById}. */
  @SuppressWarnings("unused")
  private boolean findById() {
    return LazyLoadTracker.hasFindByIdInStack();
  }

  private boolean findByIds() {
    return LazyLoadTracker.hasFindByIdInStack();
  }

  private boolean callFromFindById() {
    return findById();
  }

  // ====================================================================
  //  captureApplicationStack tests
  // ====================================================================

  @Test
  void captureApplicationStack_formatsApplicationFramesAndFiltersFrameworkFrames() {
    String captured =
        LazyLoadStackTestCaller.Simulated$HibernateProxy$1.invoke(
            () ->
                LazyLoadStackTestCaller.Simulated$ByteBuddy$1.invoke(
                    LazyLoadStackTestCaller::captureDirect));

    String[] lines = captured.split("\n");
    assertThat(lines).isNotEmpty();
    assertThat(lines[0])
        .matches(
            "^example\\.app\\.LazyLoadStackTestCaller\\.captureDirect\\(LazyLoadStackTestCaller\\.java:\\d+\\)$");
    for (String line : lines) {
      assertThat(line)
          .doesNotStartWith("io.queryaudit.")
          .doesNotStartWith("java.")
          .doesNotStartWith("javax.")
          .doesNotStartWith("jdk.")
          .doesNotStartWith("sun.")
          .doesNotStartWith("com.sun.")
          .doesNotStartWith("org.hibernate.")
          .doesNotStartWith("org.springframework.")
          .doesNotContain("$HibernateProxy$")
          .doesNotContain("$ByteBuddy$");
    }
  }

  @Test
  void captureApplicationStack_capsAtTenFrames() {
    String captured = LazyLoadStackTestCaller.captureAtDepth(15);

    String[] lines = captured.split("\n");
    assertThat(lines).hasSize(10);
    assertThat(captured).doesNotStartWith("\n").doesNotEndWith("\n");
    for (String line : lines) {
      assertThat(line)
          .matches(
              "^example\\.app\\.LazyLoadStackTestCaller\\.captureAtDepth\\(LazyLoadStackTestCaller\\.java:\\d+\\)$");
    }
  }

  @Test
  void captureApplicationStack_matchesGetStackTraceReferenceOutput() {
    String[] results =
        LazyLoadStackTestCaller.invoke(
            () -> {
              // Both calls share identical enclosing frames below this lambda.
              String actual = LazyLoadStackTestCaller.captureDirect();
              String expected = referenceCaptureApplicationStack();
              return new String[] {actual, expected};
            });

    // Drop the top frame (captureDirect vs referenceCaptureApplicationStack/lambda line delta)
    // and verify exact frame-by-frame parity on the remaining captured frames.
    List<String> actualLines = List.of(results[0].split("\n"));
    List<String> expectedLines = List.of(results[1].split("\n"));
    assertThat(actualLines.get(0)).startsWith("example.app.LazyLoadStackTestCaller.captureDirect(");
    assertThat(actualLines.subList(1, actualLines.size()))
        .isEqualTo(expectedLines.subList(0, actualLines.size() - 1));
  }

  @Test
  void captureApplicationStack_throughLambda_capturesEnclosingAppMethod() {
    String captured = LazyLoadStackTestCaller.captureThroughLambda();

    assertThat(captured).contains("example.app.LazyLoadStackTestCaller.captureThroughLambda(");
  }

  private static String referenceCaptureApplicationStack() {
    StackTraceElement[] stack = Thread.currentThread().getStackTrace();
    StringBuilder sb = new StringBuilder();
    int count = 0;
    for (StackTraceElement frame : stack) {
      String cls = frame.getClassName();
      if (cls.startsWith("java.") || cls.startsWith("javax.") || cls.startsWith("jdk.")) continue;
      if (cls.startsWith("org.hibernate.") || cls.startsWith("org.springframework.")) continue;
      if (cls.contains("$HibernateProxy$") || cls.contains("$ByteBuddy$")) continue;
      if (cls.startsWith("io.queryaudit.")) continue;
      if (cls.startsWith("sun.") || cls.startsWith("com.sun.")) continue;

      if (count > 0) sb.append('\n');
      sb.append(cls)
          .append('.')
          .append(frame.getMethodName())
          .append('(')
          .append(frame.getFileName())
          .append(':')
          .append(frame.getLineNumber())
          .append(')');
      if (++count >= 10) break;
    }
    return sb.toString();
  }

  // ====================================================================
  //  Snapshot immutability and isolation tests
  // ====================================================================

  @Test
  void getRecords_returnsImmutableSnapshotIsolatedFromLaterMutations() {
    LazyLoadTracker tracker = new LazyLoadTracker();
    tracker.start();
    tracker.recordProxyResolved("com.example.User", 1L);

    List<LazyLoadTracker.LazyLoadRecord> first = tracker.getRecords();
    List<LazyLoadTracker.LazyLoadRecord> repeated = tracker.getRecords();
    assertThat(first).hasSize(1);
    assertThat(repeated).isEqualTo(first);
    assertThatThrownBy(
            () -> first.add(new LazyLoadTracker.LazyLoadRecord("role", "owner", "2", 0L)))
        .isInstanceOf(UnsupportedOperationException.class);

    tracker.recordProxyResolved("com.example.User", 2L);
    assertThat(first).hasSize(1);
    assertThat(tracker.getRecords()).hasSize(2);

    tracker.clear();
    assertThat(first).hasSize(1);
    assertThat(tracker.getRecords()).isEmpty();
  }

  @Test
  void getExplicitLoads_returnsImmutableSnapshotIsolatedFromLaterMutations() {
    LazyLoadTracker tracker = new LazyLoadTracker();
    tracker.start();
    tracker.recordExplicitLoad("com.example.User", 1L, "App.run(App.java:10)");

    List<LazyLoadTracker.ExplicitLoadRecord> first = tracker.getExplicitLoads();
    List<LazyLoadTracker.ExplicitLoadRecord> repeated = tracker.getExplicitLoads();
    assertThat(first).hasSize(1);
    assertThat(repeated).isEqualTo(first);
    assertThatThrownBy(
            () ->
                first.add(new LazyLoadTracker.ExplicitLoadRecord("com.example.User", "2", 0L, "")))
        .isInstanceOf(UnsupportedOperationException.class);

    tracker.recordExplicitLoad("com.example.User", 2L, "App.run(App.java:11)");
    assertThat(first).hasSize(1);
    assertThat(tracker.getExplicitLoads()).hasSize(2);

    tracker.clear();
    assertThat(first).hasSize(1);
    assertThat(tracker.getExplicitLoads()).isEmpty();
  }

  // ====================================================================
  //  Explicit loads lifecycle
  // ====================================================================

  @Test
  void explicitLoads_emptyByDefault() {
    LazyLoadTracker tracker = new LazyLoadTracker();
    assertThat(tracker.getExplicitLoads()).isEmpty();
  }

  @Test
  void start_clearsExplicitLoads() {
    LazyLoadTracker tracker = new LazyLoadTracker();
    tracker.start();
    tracker.stop();
    tracker.start();
    assertThat(tracker.getExplicitLoads()).isEmpty();
  }

  @Test
  void clear_clearsExplicitLoads() {
    LazyLoadTracker tracker = new LazyLoadTracker();
    tracker.start();
    tracker.clear();
    assertThat(tracker.getExplicitLoads()).isEmpty();
  }
}
