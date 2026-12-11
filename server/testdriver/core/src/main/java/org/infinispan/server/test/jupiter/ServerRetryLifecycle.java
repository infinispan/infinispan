package org.infinispan.server.test.jupiter;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.infinispan.testing.ThreadLeakChecker;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.platform.engine.UniqueId;

/**
 * Launcher-session resource retained by JUnit only when a failed test is retried.
 */
final class ServerRetryLifecycle implements AutoCloseable {
   static final String RERUN_FAILING_TESTS_COUNT = "infinispan.server.test.rerunFailingTestsCount";

   private final Map<AbstractServerExtension, Set<TestKey>> failedTests = new IdentityHashMap<>();
   private final Map<AbstractServerExtension, AbstractServerExtension.CleanupContext> deferredExtensions = new IdentityHashMap<>();

   private AutoCloseable threadIgnore;

   private record TestKey(Class<?> testClass, Method method, UniqueId.Segment invocation) {
   }

   private static TestKey testKey(ExtensionContext context) {
      // Suite execution and a standalone Failsafe selection have different parent IDs.
      // Keep the invocation segment so parameterized invocations remain independent.
      return new TestKey(context.getRequiredTestClass(), context.getRequiredTestMethod(),
            UniqueId.parse(context.getUniqueId()).getLastSegment());
   }

   synchronized void recordFailure(AbstractServerExtension extension, ExtensionContext context) {
      failedTests.computeIfAbsent(extension, ignored -> new HashSet<>())
            .add(testKey(context));
   }

   synchronized void recordSuccess(AbstractServerExtension extension, ExtensionContext context) {
      Set<TestKey> failures = failedTests.get(extension);
      if (failures != null) {
         failures.remove(testKey(context));
         if (failures.isEmpty()) {
            failedTests.remove(extension);
         }
      }
   }

   synchronized boolean deferCleanup(AbstractServerExtension extension, ExtensionContext context) {
      if (failedTests.containsKey(extension)) {
         deferredExtensions.put(extension, extension.cleanupContext(context));
         if (threadIgnore == null) {
            threadIgnore = ThreadLeakChecker.temporarilyIgnoreThreads(
                  thread -> thread.getName().startsWith("docker-java-stream-"));
         }
         return true;
      }
      return false;
   }

   synchronized void cleanupCompleted(AbstractServerExtension extension) {
      deferredExtensions.remove(extension);
      if (deferredExtensions.isEmpty()) {
         boolean deferred = threadIgnore != null;
         stopIgnoringThreads();
         if (deferred) {
            ThreadLeakChecker.checkForLeaks("ServerRetryLifecycle",
                  thread -> thread.isAlive() && thread.getName().startsWith("docker-java-stream"));
         }
      }
   }

   private void stopIgnoringThreads() {
      if (threadIgnore != null) {
         try {
            threadIgnore.close();
         } catch (Exception e) {
            throw new IllegalStateException("Unable to restore thread leak checks", e);
         } finally {
            threadIgnore = null;
         }
      }
   }

   @Override
   public synchronized void close() {
      List<Throwable> failures = new ArrayList<>();
      for (Map.Entry<AbstractServerExtension, AbstractServerExtension.CleanupContext> entry : deferredExtensions.entrySet()) {
         try {
            entry.getKey().completeDeferredCleanup(entry.getValue());
         } catch (Throwable t) {
            failures.add(t);
         }
      }
      deferredExtensions.clear();
      failedTests.clear();
      boolean deferred = threadIgnore != null;
      stopIgnoringThreads();
      if (deferred) {
         try {
            ThreadLeakChecker.checkForLeaks("ServerRetryLifecycle",
                  thread -> thread.isAlive() && thread.getName().startsWith("docker-java-stream"));
         } catch (Throwable t) {
            failures.add(t);
         }
      }
      if (!failures.isEmpty()) {
         RuntimeException exception = new RuntimeException("Failed to clean up server test resources");
         failures.forEach(exception::addSuppressed);
         throw exception;
      }
   }
}
