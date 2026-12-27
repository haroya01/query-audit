package io.queryaudit.core.interceptor;

import java.util.ArrayList;
import java.util.List;

/**
 * Tracks lazy loading events for N+1 detection and explicit PK loads for findById-for-association
 * detection.
 *
 * <p>This class carries no compile-time dependency on Hibernate (issue #248) so that plain JDBC
 * auditing works without Hibernate on the runtime classpath. It is fed by a Hibernate-specific
 * adapter — {@code io.queryaudit.junit5.HibernateLazyLoadListener} — which implements Hibernate's
 * {@code InitializeCollectionEventListener} / {@code PostLoadEventListener} SPIs and translates
 * those events into calls to {@link #recordCollectionInitialized}, {@link #recordProxyResolved},
 * and {@link #recordExplicitLoad}. That adapter is only ever instantiated once Hibernate has been
 * confirmed present on the classpath.
 *
 * <p>Two kinds of events are tracked:
 *
 * <ul>
 *   <li>Collection initialization -- fires when a lazy {@code @OneToMany} / {@code @ManyToMany}
 *       collection is initialized (e.g., {@code team.getMembers()}).
 *   <li>Post-load -- fires after an entity is loaded. Combined with stack-trace inspection, this
 *       detects {@code @ManyToOne} / {@code @OneToOne} lazy proxy resolution (e.g., {@code
 *       room.getOwner().getName()}) and explicit loads via {@code findById()}.
 * </ul>
 *
 * <p>For proxy resolution, the tracker examines the call stack to distinguish proxy-triggered loads
 * from explicit loads (e.g., {@code findById}). Proxy-triggered loads are recorded as {@link
 * LazyLoadRecord}s, while explicit loads with {@code findById} in the stack trace are recorded as
 * {@link ExplicitLoadRecord}s for findById-for-association analysis.
 *
 * <p>This is the same approach used by:
 *
 * <ul>
 *   <li>nplusone (Python/SQLAlchemy) - tracks lazy_load events
 *   <li>Bullet (Ruby/ActiveRecord) - tracks association loading
 *   <li>jplusone (Java/Hibernate) - tracks implicit operations via stack inspection
 * </ul>
 *
 * @author haroya
 * @since 0.2.0
 */
public class LazyLoadTracker {

  /** Prefix used for proxy-resolution records to distinguish from collection records. */
  public static final String PROXY_ROLE_PREFIX = "proxy:";

  /** Record of a lazy load event (collection initialization or proxy resolution). */
  public record LazyLoadRecord(
      String collectionRole, // e.g., "com.example.Order.items" or "proxy:com.example.User"
      String ownerEntity, // e.g., "com.example.Order" or "com.example.User"
      String ownerIdString, // e.g., "42"
      long timestamp) {}

  /** Record of an explicit entity load via findById (non-proxy PostLoadEvent). */
  public record ExplicitLoadRecord(
      String entityType, // e.g., "com.example.User"
      String idString, // e.g., "42"
      long timestamp,
      String stackTrace) {}

  private static final int DEFAULT_MAX_EVENTS = 10_000;
  private static final int MAX_CAPTURED_STACK_FRAMES = 10;
  private static final StackWalker STACK_WALKER = StackWalker.getInstance();

  private final Object lock = new Object();
  private final List<LazyLoadRecord> records = new ArrayList<>();
  private final List<ExplicitLoadRecord> explicitLoads = new ArrayList<>();
  private List<LazyLoadRecord> recordsSnapshot;
  private List<ExplicitLoadRecord> explicitLoadsSnapshot;
  private volatile boolean active = false;
  private final boolean captureLeaf;
  private final int maxEvents;
  private int droppedEvents;

  public LazyLoadTracker() {
    this(false, DEFAULT_MAX_EVENTS);
  }

  LazyLoadTracker(boolean captureLeaf, int maxEvents) {
    this.captureLeaf = captureLeaf;
    this.maxEvents = maxEvents;
  }

  // ── Collection initialization (recorded via HibernateLazyLoadListener) ────

  /** Records a lazy collection initialization event (e.g., a {@code @OneToMany} access). */
  public void recordCollectionInitialized(
      String collectionRole, String ownerEntity, Object ownerId) {
    if (!captureLeaf
        && QueryCaptureSession.routeLazy(
            this,
            tracker -> tracker.recordCollectionInitialized(collectionRole, ownerEntity, ownerId)))
      return;
    if (!active) return;

    append(
        records,
        new LazyLoadRecord(
            collectionRole != null ? collectionRole : "unknown",
            ownerEntity,
            ownerId != null ? ownerId.toString() : "null",
            System.currentTimeMillis()));
  }

  // ── Post-load (proxy resolution / explicit load) ───────────────────────

  /** Records a lazy proxy resolution (e.g., accessing a {@code @ManyToOne} association). */
  public void recordProxyResolved(String entityName, Object id) {
    if (!captureLeaf
        && QueryCaptureSession.routeLazy(
            this, tracker -> tracker.recordProxyResolved(entityName, id))) return;
    if (!active) return;

    String deproxied = deproxyClassName(entityName);
    append(
        records,
        new LazyLoadRecord(
            PROXY_ROLE_PREFIX + deproxied,
            deproxied,
            id != null ? id.toString() : "null",
            System.currentTimeMillis()));
  }

  /**
   * Records an explicit entity load via {@code findById()}, for findById-for-association analysis.
   */
  public void recordExplicitLoad(String entityName, Object id, String stackTrace) {
    if (!captureLeaf
        && QueryCaptureSession.routeLazy(
            this, tracker -> tracker.recordExplicitLoad(entityName, id, stackTrace))) return;
    if (!active) return;

    append(
        explicitLoads,
        new ExplicitLoadRecord(
            deproxyClassName(entityName),
            id != null ? id.toString() : "null",
            System.currentTimeMillis(),
            stackTrace));
  }

  /**
   * Checks whether the current call stack contains a {@code findById} invocation, indicating an
   * explicit entity load via Spring Data's {@code CrudRepository.findById()} or similar.
   *
   * @return true if {@code findById} is found in the call stack
   */
  public static boolean hasFindByIdInStack() {
    return STACK_WALKER.walk(
        frames ->
            frames.anyMatch(
                frame ->
                    mayContainFindById(frame.getClassName())
                        && "findById".equals(frame.getMethodName())));
  }

  private static boolean mayContainFindById(String cls) {
    return !cls.startsWith("java.")
        && !cls.startsWith("javax.")
        && !cls.startsWith("jdk.internal.")
        && !cls.startsWith("sun.")
        && !cls.startsWith("org.hibernate.")
        && !cls.startsWith("org.junit.")
        && !cls.startsWith("org.gradle.")
        && !cls.startsWith("worker.org.gradle.");
  }

  /**
   * Captures a compact stack trace of application frames (up to 10), filtering out framework
   * classes (Spring, Hibernate, java.*, javax.*, proxy classes).
   */
  public static String captureApplicationStack() {
    return STACK_WALKER.walk(
        frames -> {
          StringBuilder sb = new StringBuilder(256);
          frames
              .filter(frame -> isApplicationFrame(frame.getClassName()))
              .limit(MAX_CAPTURED_STACK_FRAMES)
              .forEach(
                  frame -> {
                    StackTraceElement ste = frame.toStackTraceElement();
                    if (!sb.isEmpty()) sb.append('\n');
                    sb.append(ste.getClassName())
                        .append('.')
                        .append(ste.getMethodName())
                        .append('(')
                        .append(ste.getFileName())
                        .append(':')
                        .append(ste.getLineNumber())
                        .append(')');
                  });
          return sb.toString();
        });
  }

  private static boolean isApplicationFrame(String cls) {
    return !cls.startsWith("java.")
        && !cls.startsWith("javax.")
        && !cls.startsWith("jdk.")
        && !cls.startsWith("org.hibernate.")
        && !cls.startsWith("org.springframework.")
        && !cls.contains("$HibernateProxy$")
        && !cls.contains("$ByteBuddy$")
        && !cls.startsWith("io.queryaudit.")
        && !cls.startsWith("sun.")
        && !cls.startsWith("com.sun.");
  }

  /**
   * Checks whether the current load was triggered by Hibernate proxy resolution by inspecting the
   * call stack for proxy interceptor classes.
   *
   * <p>Hibernate 6 uses ByteBuddy to generate proxy classes. When a lazy proxy is accessed (e.g.,
   * {@code room.getOwner().getName()}), the call goes through ByteBuddy's interceptor which
   * triggers the actual entity load. Explicit loads via {@code EntityManager.find()} or Spring
   * Data's {@code findById()} do NOT pass through these interceptor classes.
   *
   * @return true if the call stack indicates proxy resolution
   */
  public static boolean isProxyResolution() {
    return STACK_WALKER.walk(frames -> frames.anyMatch(LazyLoadTracker::isProxyFrame));
  }

  private static boolean isProxyFrame(StackWalker.StackFrame frame) {
    String cls = frame.getClassName();

    // ByteBuddy interceptor (Hibernate 6 default proxy mechanism)
    if (cls.contains("$HibernateProxy$")) return true;
    if (cls.contains("$ByteBuddy$")) return true;

    // Legacy CGLIB proxy (older Hibernate / Spring proxies)
    if (cls.contains("$$EnhancerByCGLIB$$")) return true;
    if (cls.contains("$$_jvst")) return true;

    // Hibernate's lazy initializer
    if (cls.contains("ByteBuddyInterceptor") && "intercept".equals(frame.getMethodName())) {
      return true;
    }
    return cls.contains("AbstractLazyInitializer") && "initialize".equals(frame.getMethodName());
  }

  /**
   * Strips Hibernate/ByteBuddy proxy suffixes from the class name.
   *
   * <p>Example: {@code "com.example.User$HibernateProxy$abc123"} becomes {@code
   * "com.example.User"}.
   */
  static String deproxyClassName(String className) {
    int idx = className.indexOf("$HibernateProxy$");
    if (idx > 0) return className.substring(0, idx);
    idx = className.indexOf("$ByteBuddy$");
    if (idx > 0) return className.substring(0, idx);
    idx = className.indexOf("$$EnhancerByCGLIB$$");
    if (idx > 0) return className.substring(0, idx);
    return className;
  }

  // ── Lifecycle ────────────────────────────────────────────────────

  private <T> void append(List<T> events, T event) {
    synchronized (lock) {
      if (records.size() + explicitLoads.size() >= maxEvents) {
        droppedEvents++;
        return;
      }
      events.add(event);
      if (events == records) {
        recordsSnapshot = null;
      } else {
        explicitLoadsSnapshot = null;
      }
    }
  }

  public void start() {
    clear();
    active = true;
  }

  public void stop() {
    active = false;
  }

  public void clear() {
    synchronized (lock) {
      records.clear();
      explicitLoads.clear();
      recordsSnapshot = null;
      explicitLoadsSnapshot = null;
      droppedEvents = 0;
    }
  }

  public List<LazyLoadRecord> getRecords() {
    synchronized (lock) {
      if (recordsSnapshot == null) {
        recordsSnapshot = records.isEmpty() ? List.of() : List.copyOf(records);
      }
      return recordsSnapshot;
    }
  }

  public List<ExplicitLoadRecord> getExplicitLoads() {
    synchronized (lock) {
      if (explicitLoadsSnapshot == null) {
        explicitLoadsSnapshot = explicitLoads.isEmpty() ? List.of() : List.copyOf(explicitLoads);
      }
      return explicitLoadsSnapshot;
    }
  }

  /** Returns how many events were not recorded because the capture limit was reached. */
  public int getDroppedEventCount() {
    synchronized (lock) {
      return droppedEvents;
    }
  }

  public boolean isActive() {
    return active || (!captureLeaf && QueryCaptureSession.lazyRouterActive(this));
  }
}
