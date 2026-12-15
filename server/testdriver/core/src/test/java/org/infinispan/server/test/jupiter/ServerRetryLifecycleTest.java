package org.infinispan.server.test.jupiter;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.infinispan.testing.TestSuiteProgress;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.platform.launcher.LauncherSession;
import org.junit.platform.launcher.core.LauncherConfig;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

@ResourceLock(Resources.SYSTEM_PROPERTIES)
public class ServerRetryLifecycleTest {
   private String previousRetryCount;

   @BeforeEach
   public void setUp() {
      previousRetryCount = System.getProperty(ServerRetryLifecycle.RERUN_FAILING_TESTS_COUNT);
      System.setProperty(ServerRetryLifecycle.RERUN_FAILING_TESTS_COUNT, "2");
      RetrySuite.SERVER = new TrackingExtension();
      RetrySuite.First.server = RetrySuite.SERVER;
      RetrySuite.Second.server = RetrySuite.SERVER;
      Independent.SERVER = new TrackingExtension();
      Annotated.SERVER = new TrackingExtension();
      Parameterized.SERVER = new TrackingExtension();
   }

   @AfterEach
   public void tearDown() {
      if (previousRetryCount == null) {
         System.clearProperty(ServerRetryLifecycle.RERUN_FAILING_TESTS_COUNT);
      } else {
         System.setProperty(ServerRetryLifecycle.RERUN_FAILING_TESTS_COUNT, previousRetryCount);
      }
   }

   @Test
   public void successfulSuiteStopsImmediately() {
      TrackingExtension server = RetrySuite.SERVER;
      try (LauncherSession session = openSession()) {
         execute(session, 0, RetrySuite.First.class, RetrySuite.Second.class);
         assertEquals(1, server.starts);
         assertEquals(1, server.stops);
      }
      assertEquals(1, server.stops);
   }

   @Test
   public void failedSuiteWithoutRetriesStopsImmediately() {
      System.clearProperty(ServerRetryLifecycle.RERUN_FAILING_TESTS_COUNT);
      RetrySuite.SERVER.failures.put("first", 1);
      try (LauncherSession session = openSession()) {
         execute(session, 1, RetrySuite.First.class, RetrySuite.Second.class);
         assertEquals(1, RetrySuite.SERVER.stops);
      }
   }

   @Test
   public void partialRetryReusesServerAndStopsAfterSuccess() {
      TrackingExtension server = RetrySuite.SERVER;
      server.failures.put("second", 1);
      try (LauncherSession session = openSession()) {
         execute(session, 1, RetrySuite.First.class, RetrySuite.Second.class);
         assertEquals(0, server.stops);
         execute(session, 0, RetrySuite.Second.class);
         assertEquals(1, server.starts);
         assertEquals(1, server.stops);
      }
      assertEquals(1, server.stops);
   }

   @Test
   public void suiteSelectionCanRetryMemberOutsideSuiteEngine() {
      RetrySuite.SERVER.failures.put("second", 1);
      try (LauncherSession session = openSession()) {
         execute(session, 1, RetrySuite.class);
         assertEquals(0, RetrySuite.SERVER.stops);
         execute(session, 0, RetrySuite.Second.class);
         assertEquals(1, RetrySuite.SERVER.starts);
         assertEquals(1, RetrySuite.SERVER.stops);
      }
   }

   @Test
   public void successfulMemberDoesNotStopAnotherMembersRetries() {
      TrackingExtension server = RetrySuite.SERVER;
      server.failures.put("first", 1);
      server.failures.put("second", 2);
      try (LauncherSession session = openSession()) {
         execute(session, 2, RetrySuite.First.class, RetrySuite.Second.class);
         execute(session, 0, RetrySuite.First.class);
         assertEquals(0, server.stops);
         execute(session, 1, RetrySuite.Second.class);
         assertEquals(0, server.stops);
         execute(session, 0, RetrySuite.Second.class);
         assertEquals(1, server.starts);
         assertEquals(1, server.stops);
      }
      assertEquals(1, server.stops);
   }

   @Test
   public void successInSameExecutionDoesNotEraseFailure() {
      Independent.SERVER.failures.put("failing", 2);
      try (LauncherSession session = openSession()) {
         execute(session, 1, Independent.class);
         execute(session, 1, Independent.class);
         assertEquals(0, Independent.SERVER.stops);
         execute(session, 0, Independent.class);
         assertEquals(1, Independent.SERVER.starts);
         assertEquals(1, Independent.SERVER.stops);
      }
   }

   @Test
   public void parameterizedInvocationsKeepIndependentFailures() {
      Parameterized.SERVER.failures.put("1", 1);
      Parameterized.SERVER.failures.put("2", 2);
      try (LauncherSession session = openSession()) {
         execute(session, 2, Parameterized.class);
         execute(session, 1, Parameterized.class);
         assertEquals(0, Parameterized.SERVER.stops);
         execute(session, 0, Parameterized.class);
         assertEquals(1, Parameterized.SERVER.starts);
         assertEquals(1, Parameterized.SERVER.stops);
      }
   }

   @Test
   public void exhaustedRetriesStopOnSessionClose() {
      TrackingExtension server = Independent.SERVER;
      server.failures.put("failing", 3);
      try (LauncherSession session = openSession()) {
         execute(session, 1, Independent.class);
         execute(session, 1, Independent.class);
         execute(session, 1, Independent.class);
         assertEquals(0, server.stops);
      }
      assertEquals(1, server.starts);
      assertEquals(1, server.stops);
   }

   @Test
   public void sessionsOnlyCloseTheirOwnResources() {
      Independent.SERVER.failures.put("failing", 1);
      Annotated.SERVER.failures.put("annotated", 1);
      try (LauncherSession second = openSession()) {
         try (LauncherSession first = openSession()) {
            execute(first, 1, Independent.class);
            execute(second, 1, Annotated.class);
         }
         assertEquals(1, Independent.SERVER.stops);
         assertEquals(0, Annotated.SERVER.stops);
      }
      assertEquals(1, Annotated.SERVER.stops);
   }

   @Test
   public void annotatedFieldReceivesFailureAndSuccess() {
      Annotated.SERVER.failures.put("annotated", 1);
      try (LauncherSession session = openSession()) {
         execute(session, 1, Annotated.class);
         assertEquals(0, Annotated.SERVER.stops);
         execute(session, 0, Annotated.class);
         assertEquals(1, Annotated.SERVER.starts);
         assertEquals(1, Annotated.SERVER.stops);
      }
   }

   @Test
   public void sessionReportsEveryCleanupFailureWithoutThrowing() {
      Independent.SERVER.failures.put("failing", 1);
      Independent.SERVER.failOnStop = true;
      Annotated.SERVER.failures.put("annotated", 1);
      Annotated.SERVER.failOnStop = true;
      LauncherSession session = openSession();
      execute(session, 2, Independent.class, Annotated.class);
      List<LogEvent> reports = new ArrayList<>();
      Logger logger = (Logger) LogManager.getLogger(TestSuiteProgress.class);
      AbstractAppender capture = new AbstractAppender("cleanup-failure-capture", null, null, true, Property.EMPTY_ARRAY) {
         @Override
         public void append(LogEvent event) {
            reports.add(event.toImmutable());
         }
      };
      boolean additive = logger.isAdditive();
      var appenders = Map.copyOf(logger.getAppenders());
      PrintStream originalOut = System.out;
      ByteArrayOutputStream output = new ByteArrayOutputStream();
      capture.start();
      // Capture intentional failures so CI does not mistake this regression for a real failure.
      try (PrintStream capturedOut = new PrintStream(output)) {
         appenders.values().forEach(logger::removeAppender);
         logger.setAdditive(false);
         logger.addAppender(capture);
         System.setOut(capturedOut);
         assertDoesNotThrow(session::close);
         assertEquals(1, Independent.SERVER.stops);
         assertEquals(1, Annotated.SERVER.stops);
         assertDoesNotThrow(session::close);
         assertEquals(1, Independent.SERVER.stops);
      } finally {
         System.setOut(originalOut);
         logger.removeAppender(capture);
         appenders.values().forEach(logger::addAppender);
         logger.setAdditive(additive);
         capture.stop();
      }
      assertEquals(2, reports.size());
      for (Class<?> testClass : List.of(Independent.class, Annotated.class)) {
         String name = testClass.getName() + ".ServerRetryLifecycle";
         assertTrue(output.toString().contains("Test failed: " + name));
         assertTrue(reports.stream().anyMatch(event -> event.getMessage().getFormattedMessage().contains(name)
               && event.getThrown() instanceof IllegalStateException
               && "Intentional cleanup failure".equals(event.getThrown().getMessage())));
      }
   }

   @Test
   public void fullAndPartialSelectionsAfterCompletionStopNormally() {
      try (LauncherSession session = openSession()) {
         execute(session, 0, RetrySuite.First.class, RetrySuite.Second.class);
         execute(session, 0, RetrySuite.First.class);
         execute(session, 0, RetrySuite.Second.class);
         assertEquals(3, RetrySuite.SERVER.starts);
         assertEquals(3, RetrySuite.SERVER.stops);
      }
   }

   private static LauncherSession openSession() {
      return LauncherFactory.openSession(LauncherConfig.builder()
            .enableLauncherSessionListenerAutoRegistration(false)
            .enableTestExecutionListenerAutoRegistration(false)
            .enableLauncherDiscoveryListenerAutoRegistration(false)
            .build());
   }

   private static void execute(LauncherSession session, long failures, Class<?>... classes) {
      SummaryGeneratingListener listener = new SummaryGeneratingListener();
      session.getLauncher().execute(LauncherDiscoveryRequestBuilder.request()
            .selectors(Arrays.stream(classes).map(c -> selectClass(c)).toList())
            .configurationParameter("junit.jupiter.execution.parallel.enabled", "false")
            .configurationParameter("junit.jupiter.testclass.order.default", "org.junit.jupiter.api.ClassOrderer$OrderAnnotation")
            .build(), listener);
      assertTrue(listener.getSummary().getTestsFoundCount() > 0);
      assertEquals(failures, listener.getSummary().getTestsFailedCount());
      assertEquals(0, listener.getSummary().getContainersFailedCount(),
            () -> listener.getSummary().getFailures().toString());
   }

   @Suite
   @SelectClasses({RetrySuite.First.class, RetrySuite.Second.class})
   public static class RetrySuite {
      static TrackingExtension SERVER;

      @Order(1)
      public static class First {
         @RegisterExtension
         static TrackingExtension server;

         @Test
         void first() {
            SERVER.attempt("first");
         }
      }

      @Order(2)
      public static class Second {
         @RegisterExtension
         static TrackingExtension server;

         @Test
         void second() {
            SERVER.attempt("second");
         }
      }
   }

   public static class Independent {
      @RegisterExtension
      static TrackingExtension SERVER;

      @Test
      void failing() {
         SERVER.attempt("failing");
      }

      @Test
      void passing() {
         SERVER.attempt("passing");
      }
   }

   public static class Parameterized {
      @RegisterExtension
      static TrackingExtension SERVER;

      @ParameterizedTest
      @ValueSource(ints = {1, 2})
      void invocation(int value) {
         SERVER.attempt(Integer.toString(value));
      }
   }

   public static class DummySuite extends InfinispanSuite {
   }

   public static class Annotated {
      @InfinispanServer(DummySuite.class)
      public static TrackingExtension SERVER;

      @Test
      void annotated() {
         SERVER.attempt("annotated");
      }
   }

   public static class TrackingExtension extends AbstractServerExtension {
      int starts;
      int stops;
      boolean running;
      boolean failOnStop;
      final Map<String, Integer> failures = new HashMap<>();

      void attempt(String name) {
         assertTrue(running);
         int remaining = failures.getOrDefault(name, 0);
         failures.put(name, remaining - 1);
         assertFalse(remaining > 0, "Intentional failure: " + name);
      }

      @Override
      protected void onTestsStart(ExtensionContext context) {
         if (!running) {
            starts++;
            running = true;
         }
      }

      @Override
      protected void onTestsComplete(ExtensionContext context) {
         completeDeferredCleanup(context.getRequiredTestClass());
      }

      @Override
      protected void completeDeferredCleanup(Class<?> testClass) {
         assertTrue(testClass.getName().startsWith(ServerRetryLifecycleTest.class.getName()));
         stops++;
         running = false;
         if (failOnStop) {
            throw new IllegalStateException("Intentional cleanup failure");
         }
      }
   }

}
