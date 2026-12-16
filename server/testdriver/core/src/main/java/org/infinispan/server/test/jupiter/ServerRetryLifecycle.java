package org.infinispan.server.test.jupiter;

import java.lang.reflect.Method;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Set;

import org.infinispan.testing.TestSuiteProgress;
import org.infinispan.testing.ThreadLeakChecker;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.platform.engine.UniqueId;

/**
 * Launcher-session resource retained by JUnit only when a failed test is retried.
 * Server tests execute sequentially; callbacks and session shutdown access this state serially.
 */
final class ServerRetryLifecycle implements AutoCloseable {
   static final String RERUN_FAILING_TESTS_COUNT = "infinispan.server.test.rerunFailingTestsCount";

   private final Map<AbstractServerExtension, Set<TestKey>> failedTests = new IdentityHashMap<>();
   private final Map<AbstractServerExtension, Class<?>> deferredExtensions = new IdentityHashMap<>();


   private record TestKey(Class<?> testClass, Method method, UniqueId.Segment invocation) {
   }

   private static TestKey testKey(ExtensionContext context) {
      // Suite execution and a standalone Failsafe selection have different parent IDs.
      // Keep the invocation segment so parameterized invocations remain independent.
      return new TestKey(context.getRequiredTestClass(), context.getRequiredTestMethod(),
            UniqueId.parse(context.getUniqueId()).getLastSegment());
   }

   void recordFailure(AbstractServerExtension extension, ExtensionContext context) {
      failedTests.computeIfAbsent(extension, ignored -> new HashSet<>())
            .add(testKey(context));
   }

   void recordSuccess(AbstractServerExtension extension, ExtensionContext context) {
      Set<TestKey> failures = failedTests.get(extension);
      if (failures != null) {
         failures.remove(testKey(context));
         if (failures.isEmpty()) {
            failedTests.remove(extension);
         }
      }
   }

   boolean deferCleanup(AbstractServerExtension extension, ExtensionContext context) {
      if (failedTests.containsKey(extension)) {
         deferredExtensions.put(extension, context.getRequiredTestClass());
         ThreadLeakChecker.ignoreThreadsContaining("docker-java-stream-");
         return true;
      }
      return false;
   }

   boolean isDeferred(AbstractServerExtension extension) {
      return deferredExtensions.containsKey(extension);
   }

   void cleanupCompleted(AbstractServerExtension extension) {
      deferredExtensions.remove(extension);
   }

   @Override
   public void close() {
      for (Map.Entry<AbstractServerExtension, Class<?>> entry : deferredExtensions.entrySet()) {
         try {
            entry.getKey().completeDeferredCleanup(entry.getValue());
         } catch (Throwable t) {
            TestSuiteProgress.fakeTestFailure(entry.getValue().getName() + ".ServerRetryLifecycle", t);
         }
      }
      deferredExtensions.clear();
      failedTests.clear();
   }
}
