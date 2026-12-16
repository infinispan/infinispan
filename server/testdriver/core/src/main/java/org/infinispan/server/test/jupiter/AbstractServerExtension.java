package org.infinispan.server.test.jupiter;

import static org.junit.platform.commons.support.AnnotationSupport.findAnnotatedFields;
import static org.junit.platform.commons.support.AnnotationSupport.findAnnotatedMethods;

import java.io.File;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Predicate;

import org.infinispan.server.test.core.TestClient;
import org.infinispan.server.test.core.TestServer;
import org.infinispan.server.test.core.TestSetupUtil;
import org.infinispan.util.logging.Log;
import org.infinispan.util.logging.LogFactory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ExtensionContext.Namespace;
import org.junit.jupiter.api.extension.ExtensionContext.StoreScope;
import org.junit.jupiter.api.extension.TestWatcher;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.platform.commons.support.HierarchyTraversalMode;
import org.junit.platform.commons.support.ModifierSupport;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

public abstract class AbstractServerExtension implements BeforeAllCallback, AfterAllCallback, TestWatcher {

   private static final Log log = LogFactory.getLog(AbstractServerExtension.class);

   protected final List<Consumer<File>> configurationEnhancers = new ArrayList<>();
   protected final Set<Class<?>> suiteTestClasses = new HashSet<>();
   protected Class<?> suite;
   private boolean suiteClassesInitialized;

   protected String testName(ExtensionContext extensionContext) {
      // We need to replace the $ for subclasses as it causes issues with the testcontainers docker client
      return extensionContext.getRequiredTestClass().getName().replaceAll("\\$", "-");
   }

   protected void initSuiteClasses(ExtensionContext extensionContext) {
      Class<?> testClass = extensionContext.getRequiredTestClass();
      if (!suiteClassesInitialized) {
         addSuiteTestClasses(testClass);
         // Add SelectClasses from outer class definition
         addSuiteTestClasses(testClass.getDeclaringClass());
         suiteClassesInitialized = true;
      } else {
         // Surefire reruns failed suite members individually. In that case, the suite has
         // already completed and only the selected member belongs to this execution.
         suiteTestClasses.add(testClass);
      }

      if (suite == null && isSuiteClass(extensionContext)) {
         suite = testClass;
      }
   }

   private void addSuiteTestClasses(Class<?> clazz) {
      if (clazz == null)
         return;

      SelectClasses selectClasses = clazz.getAnnotation(SelectClasses.class);
      if (selectClasses != null) {
         for (Class<?> klass : selectClasses.value()) {
            if (findAnnotatedMethods(klass, Test.class, HierarchyTraversalMode.TOP_DOWN).isEmpty() &&
                  findAnnotatedMethods(klass, ParameterizedTest.class, HierarchyTraversalMode.TOP_DOWN).isEmpty()) {
               throw new IllegalArgumentException("Class " + klass + " doesn't contain any methods with @Test or @ParameterizedTest annotations");
            }
            suiteTestClasses.add(klass);
         }
      }
   }

   protected boolean isSuiteClass(ExtensionContext extensionContext) {
      return extensionContext.getRequiredTestClass().isAnnotationPresent(Suite.class);
   }

   protected void cleanupSuiteClasses(ExtensionContext extensionContext) {
      suiteTestClasses.remove(extensionContext.getRequiredTestClass());
   }

   protected void startTestServer(ExtensionContext extensionContext, TestServer testServer) {
      String testName = testName(extensionContext);
      if (rerunFailingTestsEnabled() && retryLifecycle(extensionContext).isDeferred(this)
            && testServer.isDriverInitialized()) {
         for (int i = 0; i < testServer.getDriver().getConfiguration().numServers(); i++) {
            if (!testServer.getDriver().isRunning(i)) {
               // A failed test may have deliberately stopped a server. Only reuse a running cluster.
               testServer.stopServerDriver(testName);
               testServer.afterListeners();
               break;
            }
         }
      }
      // Don't manage the server when a test is using the same InfinispanServerExtension instance as the parent suite
      boolean manageServer = !isSuiteClass(extensionContext) && !testServer.isDriverInitialized();
      if (manageServer) {
         testServer.initServerDriver();
         testServer.getDriver().prepare(testName);
         testServer.beforeListeners();
         configurationEnhancers.forEach(c -> c.accept(testServer.getDriver().getConfDir()));
         testServer.getDriver().start(testName);
      }
   }

   protected void startTestClient(ExtensionContext extensionContext, TestClient testClient) {
      // Include getDisplayName to ensure ParameterizedTest uniqueness
      String methodName = String.format("%s.%s.%s", extensionContext.getRequiredTestClass().getSimpleName(), extensionContext.getRequiredTestMethod(), extensionContext.getDisplayName());
      testClient.initResources();
      testClient.setMethodName(methodName);
   }

   protected void stopTestServer(ExtensionContext extensionContext, TestServer testServer) {
      String testName = testName(extensionContext);
      testServer.stopServerDriver(testName);
   }

   private void injectFields(Class<?> testClass, Object testInstance,
                             Object value, Predicate<Field> predicate) {
      findAnnotatedFields(testClass, InfinispanServer.class, predicate)
            .forEach(field -> {
               try {
                  field.setAccessible(true);
                  field.set(testInstance, value);
               } catch (Exception ex) {
                  throw new RuntimeException(ex);
               }
            });
   }

   private void injectExtension(Class<?> testClass, Object value) {
      injectFields(testClass, null, value, ModifierSupport::isStatic);
   }

   @Override
   public final void beforeAll(ExtensionContext context) throws Exception {
      Class<?> testClass = context.getRequiredTestClass();
      try {
         initSuiteClasses(context);

         // Inject all classes that are using a static @InfinispanServer(ClusteredIT.class) field.
         if (suite != null) {
            log.infof("Starting test suite: %s for test %s", suite, testClass);
         } else {
            log.infof("Starting test %s", testClass);
         }

         injectExtension(testClass, this);

         SelectClasses selectClasses = testClass.getAnnotation(SelectClasses.class);
         if (selectClasses != null) {
            for (Class<?> selectClass : selectClasses.value()) {
               injectExtension(selectClass, this);
            }
         }
         onTestsStart(context);
      } catch (Throwable t) {
         if (suite != null) {
            Assertions.fail(String.format("Failed during '%s#beforeAll' suite execution", suite.getName()), t);
         } else {
            if (TestSetupUtil.isAssumptionViolated(t)) {
               Assumptions.abort(t.getMessage());
            }
            Assertions.fail(String.format("Failed during '%s#beforeAll' execution", testClass), t);
         }
      }
   }

   protected abstract void onTestsStart(ExtensionContext extensionContext) throws Exception;

   @Override
   public final void testFailed(ExtensionContext context, Throwable cause) {
      if (rerunFailingTestsEnabled()) {
         retryLifecycle(context).recordFailure(this, context);
      }
   }

   @Override
   public final void testSuccessful(ExtensionContext context) {
      if (rerunFailingTestsEnabled()) {
         retryLifecycle(context).recordSuccess(this, context);
      }
   }

   @Override
   public final void afterAll(ExtensionContext context) {
      String testName = String.valueOf(context.getTestClass().orElse(null));
      try {
         if (suite != null) {
            log.infof("Finishing suite: %s for test %s", suite, testName);
         } else {
            log.infof("Finishing test %s", testName);
         }
         cleanupSuiteClasses(context);
         // Only stop the extension resources when all tests in a Suite have been completed
         if (suiteTestClasses.isEmpty()) {
            if (!rerunFailingTestsEnabled() || !deferCleanup(context)) {
               try {
                  onTestsComplete(context);
               } finally {
                  if (rerunFailingTestsEnabled()) {
                     retryLifecycle(context).cleanupCompleted(this);
                  }
               }
            }
         }
      } catch (Throwable t) {
         if (suite != null) {
            Assertions.fail(String.format("Failed during '%s#afterAll' suite execution", suite.getName()), t);
         } else {
            Assertions.fail(String.format("Failed during '%s#afterAll' execution", testName), t);
         }
      }
   }

   protected abstract void onTestsComplete(ExtensionContext extensionContext);

   /** Clean up retained resources without accessing a closed JUnit context. */
   protected void completeDeferredCleanup(Class<?> testClass) {
      throw new UnsupportedOperationException("Deferred cleanup is not supported by " + getClass().getName());
   }

   private ServerRetryLifecycle retryLifecycle(ExtensionContext context) {
      return context.getStore(StoreScope.LAUNCHER_SESSION, Namespace.create(ServerRetryLifecycle.class))
            .getOrComputeIfAbsent(ServerRetryLifecycle.class, ignored -> new ServerRetryLifecycle(), ServerRetryLifecycle.class);
   }

   private boolean rerunFailingTestsEnabled() {
      return Integer.getInteger(ServerRetryLifecycle.RERUN_FAILING_TESTS_COUNT, 0) > 0;
   }

   private boolean deferCleanup(ExtensionContext context) {
      return retryLifecycle(context).deferCleanup(this, context);
   }
}
