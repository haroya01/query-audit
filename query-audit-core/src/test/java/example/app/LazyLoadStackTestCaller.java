package example.app;

import io.queryaudit.core.interceptor.LazyLoadTracker;
import java.util.function.Supplier;

/**
 * Helper placed outside {@code io.queryaudit.*} so unit tests can exercise {@link
 * LazyLoadTracker#captureApplicationStack()} with real non-filtered application frames.
 */
public final class LazyLoadStackTestCaller {

  private LazyLoadStackTestCaller() {}

  public static String captureDirect() {
    return LazyLoadTracker.captureApplicationStack();
  }

  public static String captureAtDepth(int depth) {
    if (depth <= 1) {
      return LazyLoadTracker.captureApplicationStack();
    }
    return captureAtDepth(depth - 1);
  }

  public static <T> T invoke(Supplier<T> supplier) {
    return supplier.get();
  }

  public static String captureThroughLambda() {
    Supplier<String> supplier = LazyLoadTracker::captureApplicationStack;
    return supplier.get();
  }

  /** Simulates a ByteBuddy Hibernate proxy class outside {@code io.queryaudit.*}. */
  public static final class Simulated$HibernateProxy$1 {
    private Simulated$HibernateProxy$1() {}

    public static <T> T invoke(Supplier<T> supplier) {
      return supplier.get();
    }
  }

  /** Simulates a ByteBuddy class outside {@code io.queryaudit.*}. */
  public static final class Simulated$ByteBuddy$1 {
    private Simulated$ByteBuddy$1() {}

    public static <T> T invoke(Supplier<T> supplier) {
      return supplier.get();
    }
  }
}
