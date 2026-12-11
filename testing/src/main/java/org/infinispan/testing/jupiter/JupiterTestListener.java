package org.infinispan.testing.jupiter;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.infinispan.testing.TestFramework;
import org.infinispan.testing.TestSuiteProgress;
import org.infinispan.testing.ThreadLeakChecker;
import org.junit.platform.engine.TestExecutionResult;
import org.junit.platform.engine.support.descriptor.ClassSource;
import org.junit.platform.launcher.TestExecutionListener;
import org.junit.platform.launcher.TestIdentifier;
import org.junit.platform.launcher.TestPlan;
import org.kohsuke.MetaInfServices;

@MetaInfServices
public class JupiterTestListener implements TestExecutionListener {

   private final TestSuiteProgress progressLogger = new TestSuiteProgress();

   @Override
   public void testPlanExecutionStarted(TestPlan plan) {
      TestSuiteProgress.printTestJDKInformation();
      // Save the initial threads before anything else can fail, otherwise a broken check would turn every JVM thread
      // into a reported leak at the end of the plan
      ThreadLeakChecker.saveInitialThreads();
      checkForMixedEngines(plan);
   }

   /**
    * Fails the plan before anything runs if a test class declares tests for both TestNG and Jupiter, which would make
    * it execute twice. This must happen here rather than in a lifecycle callback, because by then the class is already
    * being executed.
    */
   private static void checkForMixedEngines(TestPlan plan) {
      List<String> errors = new ArrayList<>();
      Set<Class<?>> processed = new HashSet<>();
      Deque<TestIdentifier> pending = new ArrayDeque<>(plan.getRoots());
      while (!pending.isEmpty()) {
         TestIdentifier identifier = pending.removeFirst();
         identifier.getSource()
               .filter(ClassSource.class::isInstance)
               .map(ClassSource.class::cast)
               .map(ClassSource::getJavaClass)
               .filter(processed::add)
               .ifPresent(testClass -> {
                  try {
                     TestFramework.detect(testClass);
                  } catch (IllegalStateException e) {
                     errors.add(e.getMessage());
                  }
               });
         pending.addAll(plan.getChildren(identifier));
      }
      if (!errors.isEmpty()) {
         throw new AssertionError(String.join("\n", errors));
      }
   }

   @Override
   public void testPlanExecutionFinished(TestPlan plan) {
      try {
         ThreadLeakChecker.checkForLeaks("");
      } catch (Throwable e) {
         progressLogger.configurationFailed("[ERROR]", e);
         throw e;
      }
   }

   @Override
   public void executionStarted(TestIdentifier test) {
      String testName = testName(test);
      progressLogger.testStarted(testName);
   }

   private String testName(TestIdentifier test) {
      return test.getDisplayName();
   }

   @Override
   public void executionFinished(TestIdentifier test, TestExecutionResult result) {
      switch (result.getStatus()) {
         case FAILED:
            progressLogger.testFailed(testName(test), result.getThrowable().get());
            break;
         case ABORTED:
            progressLogger.testIgnored(testName(test));
            break;
         case SUCCESSFUL:
            progressLogger.testSucceeded(testName(test));
      }
   }

   @Override
   public void executionSkipped(TestIdentifier test, String reason) {
      progressLogger.testAssumptionFailed(testName(test), reason);
   }
}
