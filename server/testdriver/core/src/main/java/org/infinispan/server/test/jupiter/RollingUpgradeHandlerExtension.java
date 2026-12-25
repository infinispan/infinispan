package org.infinispan.server.test.jupiter;

import java.io.File;
import java.net.InetAddress;
import java.nio.file.Files;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.infinispan.client.hotrod.RemoteCacheContainer;
import org.infinispan.client.rest.RestClient;
import org.infinispan.client.rest.RestResponse;
import org.infinispan.client.rest.configuration.RestClientConfigurationBuilder;
import org.infinispan.counter.api.CounterManager;
import org.infinispan.health.HealthStatus;
import org.infinispan.server.test.api.CliTestDriver;
import org.infinispan.server.test.api.HotRodTestClientDriver;
import org.infinispan.server.test.api.JmxTestClient;
import org.infinispan.server.test.api.MemcachedTestClientDriver;
import org.infinispan.server.test.api.RespTestClientDriver;
import org.infinispan.server.test.api.RestTestClientDriver;
import org.infinispan.server.test.api.TestClientDriver;
import org.infinispan.server.test.api.TestUser;
import org.infinispan.server.test.core.ContainerInfinispanServerDriver;
import org.infinispan.server.test.core.InfinispanServerTestConfiguration;
import org.infinispan.server.test.core.TestClient;
import org.infinispan.server.test.core.TestServer;
import org.infinispan.server.test.core.TestSetupUtil;
import org.infinispan.server.test.core.compatibility.Compatibility;
import org.infinispan.server.test.core.rollingupgrade.CombinedInfinispanServerDriver;
import org.infinispan.server.test.core.rollingupgrade.RollingUpgradeConfigurationBuilder;
import org.infinispan.server.test.core.rollingupgrade.RollingUpgradeHandler;
import org.infinispan.server.test.core.rollingupgrade.RollingUpgradeVersion;
import org.infinispan.testcontainers.InfinispanGenericContainer;
import org.infinispan.util.logging.Log;
import org.infinispan.util.logging.LogFactory;
import org.jboss.shrinkwrap.api.Archive;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

public class RollingUpgradeHandlerExtension extends AbstractServerExtension implements BeforeEachCallback,
      AfterEachCallback, TestClientDriver {
   private static final Log log = LogFactory.getLog(RollingUpgradeHandlerExtension.class);
   // Set by the build to the module's target directory, which is also where the server log is written
   // and where the CI job collects the diagnostics it uploads.
   private static final String SERVER_LOG_PATH_PROPERTY = "infinispan.server.log.path";

   private final RollingUpgradeConfigurationBuilder configurationBuilder;
   private RollingUpgradeHandler handler;
   private TestServer testServer;
   private TestClient testClient;
   // These suites run the entire functional test suite against a single shared mixed-version cluster.
   // If that cluster stops responding the remaining tests would otherwise all fail with identical
   // timeouts. Once a failure is confirmed to be caused by an unresponsive cluster we set this flag so
   // subsequent tests are skipped instead, keeping the first genuine failure while removing the noise.
   private boolean clusterUnresponsive;

   public RollingUpgradeHandlerExtension(RollingUpgradeConfigurationBuilder configurationBuilder) {
      this.configurationBuilder = configurationBuilder;
   }

   public static RollingUpgradeHandlerExtension from(Class<?> caller, InfinispanServerExtensionBuilder iseb, RollingUpgradeVersion fromVersion, RollingUpgradeVersion toVersion) {
      return new RollingUpgradeHandlerExtension(convertBuilder(caller, iseb, fromVersion, toVersion));
   }

   public static RollingUpgradeConfigurationBuilder convertBuilder(Class<?> caller, InfinispanServerExtensionBuilder iseb, RollingUpgradeVersion fromVersion, RollingUpgradeVersion toVersion) {
      return convertBuilder(caller.getName(), iseb, fromVersion, toVersion);
   }

   public static RollingUpgradeConfigurationBuilder convertBuilder(String name, InfinispanServerExtensionBuilder iseb, RollingUpgradeVersion fromVersion, RollingUpgradeVersion toVersion) {
      RollingUpgradeConfigurationBuilder builder = new RollingUpgradeConfigurationBuilder(name, fromVersion, toVersion);
      InfinispanServerTestConfiguration configuration = iseb.createServerTestConfiguration();

      if (configuration.isDefaultFile()) {
         builder.useDefaultServerConfiguration(configuration.configurationFile());
      } else {
         builder.useCustomServerConfiguration(configuration.configurationFile());
      }
      String[] artifacts = configuration.mavenArtifacts();
      if (artifacts != null) {
         builder.addMavenArtifacts(artifacts);
      }
      Archive<?>[] javaArchives = configuration.archives();
      if (javaArchives != null) {
         builder.addArchives(javaArchives);
      }
      builder.nodeCount(configuration.numServers());

      configuration.properties().forEach((k, v) -> {
         if (k instanceof String ks && v instanceof String vs) {
            builder.addProperty(ks, vs);
         }
      });
      configuration.listeners().forEach(builder::addListener);
      return builder;
   }

   @Override
   protected void onTestsComplete(ExtensionContext extensionContext) {
      if (handler != null) {
         testServer.afterListeners();
         if (extensionContext.getExecutionException().isPresent()) {
            handler.exceptionEncountered(extensionContext.getExecutionException().get());
         } else {
            handler.completeUpgrade(true);
         }
      }
   }

   @Override
   protected void onTestsStart(ExtensionContext extensionContext) {
      // Only start the handler when the first test of the suite is encountered. This prevents multiple handlers starting
      // at the beginning of the entire JUnit run and instead only start a new suite after the previous was shutdown:q
      if (handler == null && !isSuiteClass(extensionContext)) {
         handler = RollingUpgradeHandler.runUntilMixed(configurationBuilder.build());
         // Config is only used with from... is that okay??
         testServer = new TestServer(handler.getFromConfig(), new CombinedInfinispanServerDriver(handler.getFromDriver(), handler.getToDriver()));
      }
   }

   @Override
   public void beforeEach(ExtensionContext context) {
      this.testClient = null;
      // A previous test already confirmed the shared cluster is unresponsive; skip the rest of the
      // suite rather than piling up identical timeout failures.
      Assumptions.assumeFalse(clusterUnresponsive,
            "Skipping - rolling upgrade cluster is not responding, see earlier failure");
      Assumptions.assumeFalse(Compatibility.INSTANCE.isCompatibilitySkip(handler.getConfiguration(), context.getRequiredTestClass().getName(), context.getRequiredTestMethod().getName()));
      this.testClient = new TestClient(testServer);
      startTestClient(context, testClient);
   }

   @Override
   public void afterEach(ExtensionContext extensionContext) {
      try {
         // When a test fails for a real reason (not an assumption based skip) probe the shared cluster.
         // If it is no longer responding we treat the failure as the start of an outage and mark the
         // cluster so subsequent tests are skipped instead of repeating the same timeout failure. A
         // genuine assertion failure leaves the cluster healthy, so the probe passes and later tests
         // still run normally.
         if (!clusterUnresponsive && isRealFailure(extensionContext) && !isClusterResponsive()) {
            markClusterUnresponsive("a test failure");
         }
      } finally {
         if (testClient != null) {
            try {
               testClient.clearResources(!clusterUnresponsive);
            } catch (Throwable t) {
               log.warnf(t, "Error clearing test resources for %s", extensionContext.getDisplayName());
               if (!clusterUnresponsive && !isClusterResponsive()) {
                  markClusterUnresponsive("a resource cleanup failure");
               }
               if (t instanceof RuntimeException) {
                  throw (RuntimeException) t;
               }
               if (t instanceof Error) {
                  throw (Error) t;
               }
               throw new RuntimeException(t);
            }
         }
      }
   }

   private static boolean isRealFailure(ExtensionContext context) {
      return context.getExecutionException()
            .filter(t -> !TestSetupUtil.isAssumptionViolated(t))
            .isPresent();
   }

   /**
    * Records that the shared cluster is no longer usable and captures what the servers were doing.
    *
    * @param reason What led to the probe being run, used only in the log message.
    */
   private void markClusterUnresponsive(String reason) {
      clusterUnresponsive = true;
      log.warnf("Rolling upgrade cluster '%s' is not responding after %s; remaining suite tests will be skipped",
            handler.getConfiguration().name(), reason);
      captureThreadDumps();
   }

   /**
    * Writes a thread dump of every running node of the shared cluster.
    *
    * <p>
    * This runs once, the first time a test failure is followed by an unsuccessful health probe. What the
    * servers are blocked on at that moment is the only explanation for the failures that follow, and nothing
    * else records it: the suite logs at INFO and the cluster is discarded when the run ends, so by the time
    * the report is read the evidence is gone. The dumps are written next to the server log, with the
    * {@code .log} extension the CI job already collects.
    * </p>
    *
    * <p>
    * Collection is best effort. A cluster that stopped responding may well fail to produce a dump, and a
    * failure here must never replace the test failure being reported.
    * </p>
    */
   private void captureThreadDumps() {
      if (handler == null) {
         return;
      }
      try {
         File directory = new File(System.getProperty(SERVER_LOG_PATH_PROPERTY, "target"));
         if (!directory.isDirectory() && !directory.mkdirs()) {
            log.warnf("Cannot write the thread dumps, %s is not a directory and could not be created", directory);
            return;
         }
         // Either side is null until it has started, which is the case while the upgrade is still being set up.
         captureThreadDumps(directory, handler.getFromDriver(), "from");
         captureThreadDumps(directory, handler.getToDriver(), "to");
      } catch (Throwable t) {
         log.warnf(t, "Could not capture the thread dumps of cluster '%s'", handler.getConfiguration().name());
      }
   }

   /**
    * @param directory Where to write the dumps.
    * @param driver One side of the upgrade. During the mixed phase each side runs only some of the nodes.
    * @param side Identifies the side in the file name, so that a dump can be tied back to a server version.
    */
   private void captureThreadDumps(File directory, ContainerInfinispanServerDriver driver, String side) {
      if (driver == null) {
         return;
      }
      List<InfinispanGenericContainer> containers = driver.getContainers();
      for (int i = 0; i < containers.size(); i++) {
         InfinispanGenericContainer container = containers.get(i);
         if (container == null || !container.isRunning()) {
            continue;
         }
         File dumpFile = new File(directory,
               String.format("%s-%s-node%d-threads.log", handler.getConfiguration().name(), side, i));
         try {
            Files.writeString(dumpFile.toPath(), container.threadDump());
            log.warnf("Wrote a thread dump of the %s node %d to %s", side, i, dumpFile);
         } catch (Exception e) {
            log.warnf(e, "Could not take a thread dump of the %s node %d", side, i);
         }
      }
   }

   /**
    * Probes the shared mixed-version cluster using the handler's isValidServerState predicate and additionally
    * verifies cluster health by querying the REST health check endpoint on each server. Any exception,
    * including client timeouts or unhealthy status, is treated as the cluster being unresponsive.
    */
   private boolean isClusterResponsive() {
      if (handler == null || testServer == null) {
         return false;
      }
      try {
         if (!handler.getConfiguration().isValidServerState().test(handler)) {
            return false;
         }
         int numServers = testServer.getDriver().getConfiguration().numServers();
         for (int i = 0; i < numServers; i++) {
            RestClientConfigurationBuilder builder = new RestClientConfigurationBuilder();
            builder.socketTimeout(10_000).connectionTimeout(10_000).pingOnCreate(false);
            if (testServer.isContainerRunWithDefaultServerConfig()) {
               builder.security().authentication().username(TestUser.ADMIN.getUser()).password(TestUser.ADMIN.getPassword());
            }
            try (RestClient client = testServer.newRestClientForServer(builder, testServer.getDefaultPortNumber(), i);
                 RestResponse response = client.container().healthStatus().toCompletableFuture().get(10, TimeUnit.SECONDS)) {
               if (response.status() != 200) {
                  return false;
               }
               String body = response.body();
               if (body != null) {
                  body = body.trim();
               }
               if (!HealthStatus.HEALTHY.name().equals(body) && !HealthStatus.HEALTHY_REBALANCING.name().equals(body)) {
                  return false;
               }
            }
         }
         return true;
      } catch (Exception e) {
         log.debugf(e, "Rolling upgrade cluster health probe failed");
         return false;
      }
   }

   @Override
   public String addScript(RemoteCacheContainer remoteCacheManager, String script) {
      return testClient.addScript(remoteCacheManager, script);
   }

   @Override
   public boolean isContainerized() {
      return true;
   }

   @Override
   public CliTestDriver cli() {
      return testClient.cli();
   }

   @Override
   public HotRodTestClientDriver hotrod() {
      return testClient.hotrod();
   }

   @Override
   public RestTestClientDriver rest() {
      return testClient.rest();
   }

   @Override
   public RespTestClientDriver resp() {
      return testClient.resp();
   }

   @Override
   public MemcachedTestClientDriver memcached() {
      return testClient.memcached();
   }

   @Override
   public JmxTestClient jmx() {
      return testClient.jmx();
   }

   @Override
   public String getMethodName() {
      return testClient.getMethodName();
   }

   @Override
   public String getMethodName(String qualifier) {
      return testClient.getMethodName(qualifier);
   }

   @Override
   public CounterManager getCounterManager() {
      return testClient.getCounterManager();
   }

   @Override
   public InetAddress getServerAddress(int offset) {
      return testClient.getServerDriver().getServerAddress(offset);
   }
}
