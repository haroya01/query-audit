package io.queryaudit.spring;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.IntSupplier;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.core.task.TaskDecorator;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.util.ReflectionUtils;

final class ExecutorIdleAwaiter implements Runnable {
  private static final Duration TIMEOUT = Duration.ofSeconds(30);
  private static final Duration QUIET_PERIOD = Duration.ofMillis(50);

  private final ListableBeanFactory beanFactory;
  private final List<String> names;

  private final Map<SimpleAsyncTaskExecutor, AtomicInteger> simpleAsyncInFlight =
      new ConcurrentHashMap<>();

  ExecutorIdleAwaiter(ListableBeanFactory beanFactory, List<String> names) {
    this.beanFactory = beanFactory;
    this.names = List.copyOf(names);
    trackSimpleAsyncExecutors();
  }

  @Override
  public void run() {
    List<Pool> pools = names.stream().map(this::pool).toList();
    long deadline = System.nanoTime() + TIMEOUT.toNanos();
    long idleSince = -1;
    while (true) {
      List<String> busy = new ArrayList<>();
      for (Pool pool : pools) {
        if (pool.active().getAsInt() > 0 || pool.queued().getAsInt() > 0) {
          busy.add(
              pool.name()
                  + " has "
                  + pool.active().getAsInt()
                  + " active and "
                  + pool.queued().getAsInt()
                  + " queued");
        }
      }
      long now = System.nanoTime();
      if (!busy.isEmpty()) {
        idleSince = -1;
      } else if (idleSince < 0) {
        idleSince = now;
      } else if (now - idleSince >= QUIET_PERIOD.toNanos()) {
        return;
      }
      if (now >= deadline) {
        throw new AssertionError(
            "Background work did not finish within "
                + TIMEOUT.toSeconds()
                + "s: "
                + String.join(", ", busy));
      }
      LockSupport.parkNanos(Duration.ofMillis(5).toNanos());
      if (Thread.interrupted()) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException("Interrupted while waiting for background work");
      }
    }
  }

  private Pool pool(String name) {
    if (!beanFactory.containsBean(name)) {
      throw new IllegalStateException(
          "query-audit.await-executors names " + name + ", but no such bean exists");
    }
    Object bean = beanFactory.getBean(name);
    if (bean instanceof ThreadPoolTaskExecutor executor) {
      return threadPool(name, executor.getThreadPoolExecutor());
    }
    if (bean instanceof ThreadPoolExecutor executor) {
      return threadPool(name, executor);
    }
    if (bean instanceof SimpleAsyncTaskExecutor executor) {
      AtomicInteger inFlight = inFlight(executor);
      return new Pool(name, inFlight::get, () -> 0);
    }
    throw new IllegalStateException(
        "query-audit.await-executors names "
            + name
            + ", which is not a ThreadPoolTaskExecutor, ThreadPoolExecutor, or"
            + " SimpleAsyncTaskExecutor");
  }

  private static Pool threadPool(String name, ThreadPoolExecutor executor) {
    return new Pool(name, executor::getActiveCount, () -> executor.getQueue().size());
  }

  /**
   * Installs the counting decorator while the application context is still starting, before any test
   * can submit work. Names that cannot be resolved yet are reported by {@link #pool(String)} when a
   * wait runs, as before.
   */
  private void trackSimpleAsyncExecutors() {
    for (String name : this.names) {
      Class<?> type = this.beanFactory.containsBean(name) ? this.beanFactory.getType(name) : null;
      if (type != null && SimpleAsyncTaskExecutor.class.isAssignableFrom(type)) {
        inFlight((SimpleAsyncTaskExecutor) this.beanFactory.getBean(name));
      }
    }
  }

  private AtomicInteger inFlight(SimpleAsyncTaskExecutor executor) {
    return this.simpleAsyncInFlight.computeIfAbsent(executor, this::installCountingDecorator);
  }

  private AtomicInteger installCountingDecorator(SimpleAsyncTaskExecutor executor) {
    TaskDecorator existing = existingTaskDecorator(executor);
    AtomicInteger inFlight = new AtomicInteger();
    executor.setTaskDecorator(
        task -> {
          Runnable delegate = existing != null ? existing.decorate(task) : task;
          return () -> {
            // Increment when the task starts, not when it is submitted: a rejected task never runs,
            // and the quiet period gives a just-submitted virtual thread time to start.
            inFlight.incrementAndGet();
            try {
              delegate.run();
            } finally {
              inFlight.decrementAndGet();
            }
          };
        });
    return inFlight;
  }

  /**
   * {@link SimpleAsyncTaskExecutor} exposes {@code setTaskDecorator} but no getter in Spring Framework
   * 6.2 and 7.0. Reading the field lets us keep a decorator the application already set.
   */
  private static TaskDecorator existingTaskDecorator(SimpleAsyncTaskExecutor executor) {
    Field field = ReflectionUtils.findField(SimpleAsyncTaskExecutor.class, "taskDecorator");
    if (field == null) {
      throw new IllegalStateException(
          "Cannot count in-flight tasks on SimpleAsyncTaskExecutor: no taskDecorator field found"
              + " to preserve an existing TaskDecorator");
    }
    ReflectionUtils.makeAccessible(field);
    return (TaskDecorator) ReflectionUtils.getField(field, executor);
  }

  private record Pool(String name, IntSupplier active, IntSupplier queued) {}
}
