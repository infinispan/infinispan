package org.infinispan.server.security.authorization;

import static org.infinispan.client.rest.RestResponse.NOT_FOUND;
import static org.infinispan.server.test.core.Common.assertStatus;
import static org.infinispan.testing.Eventually.eventually;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectMethod;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import org.infinispan.server.functional.ClusteredIT;
import org.infinispan.server.test.api.TestUser;
import org.infinispan.server.test.artifacts.Artifacts;
import org.infinispan.server.test.core.ContainerInfinispanServerDriver;
import org.infinispan.server.test.core.ServerRunMode;
import org.infinispan.server.test.jupiter.InfinispanServerExtension;
import org.infinispan.server.test.jupiter.InfinispanServerExtensionBuilder;
import org.infinispan.testcontainers.InfinispanGenericContainer;
import org.junit.jupiter.api.Test;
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

@ResourceLock(Resources.SYSTEM_PROPERTIES)
public class ServerRetryLifecycleIT {
   @ParameterizedTest
   @ValueSource(booleans = {false, true})
   public void cacheCleanupAndContainerShutdownWithAndWithoutRetries(boolean retries) {
      runScenario(retries, false);
   }

   @Test
   public void stoppedContainerIsReplacedOnRetry() {
      runScenario(true, true);
   }

   private void runScenario(boolean retries, boolean stopContainer) {
      String property = "infinispan.server.test.rerunFailingTestsCount";
      String previous = System.getProperty(property);
      Set<Thread> initialReaders = dockerReaders();
      System.setProperty(property, retries ? "1" : "0");
      RetryFixture.stopContainer = stopContainer;
      RetryFixture.ids = null;
      RetryFixture.containers = null;
      RetryFixture.SERVER = InfinispanServerExtensionBuilder.config("configuration/AuthorizationPropertiesTest.xml")
            .runMode(ServerRunMode.CONTAINER)
            .mavenArtifacts(ClusteredIT.mavenArtifacts())
            .artifacts(Artifacts.artifacts())
            .numServers(2).build();
      try (LauncherSession session = LauncherFactory.openSession(LauncherConfig.builder()
            .enableLauncherSessionListenerAutoRegistration(false)
            .enableTestExecutionListenerAutoRegistration(false).build())) {
         var first = execute(session);
         assertEquals(0, first.getSummary().getContainersFailedCount());
         assertEquals(1, first.getSummary().getTestsFailedCount());
         assertEquals("Intentional failure after cache creation", first.getSummary().getFailures().get(0)
               .getException().getMessage());
         if (retries) {
            assertTrue(RetryFixture.SERVER.getTestServer().isDriverInitialized());
            assertEquals(!stopContainer, RetryFixture.containers.stream().allMatch(InfinispanGenericContainer::isRunning));

            var retry = execute(session);
            assertEquals(0, retry.getSummary().getTotalFailureCount(),
                  () -> retry.getSummary().getFailures().toString());
            assertEquals(1, retry.getSummary().getTestsSucceededCount());
         }
         assertFalse(RetryFixture.SERVER.getTestServer().isDriverInitialized());
         assertTrue(RetryFixture.containers.stream().noneMatch(InfinispanGenericContainer::isRunning));
         eventually("Docker log readers must stop after container cleanup", () -> {
            Set<Thread> remaining = dockerReaders();
            remaining.removeAll(initialReaders);
            return remaining.isEmpty();
         });
      } finally {
         if (previous == null) {
            System.clearProperty(property);
         } else {
            System.setProperty(property, previous);
         }
      }
   }

   private static SummaryGeneratingListener execute(LauncherSession session) {
      SummaryGeneratingListener listener = new SummaryGeneratingListener();
      session.getLauncher().execute(LauncherDiscoveryRequestBuilder.request()
            .selectors(selectMethod(RetryFixture.class, "createTrackedCache"))
            .configurationParameter("junit.jupiter.execution.parallel.enabled", "false")
            .build(), listener);
      return listener;
   }

   private static Set<Thread> dockerReaders() {
      return Thread.getAllStackTraces().keySet().stream()
            .filter(t -> t.isAlive() && t.getName().startsWith("docker-java-stream-"))
            .collect(Collectors.toSet());
   }

   public static class RetryFixture extends RESTAuthorizationTest {
      @RegisterExtension
      static InfinispanServerExtension SERVER;
      static boolean stopContainer;
      static List<String> ids;
      static List<InfinispanGenericContainer> containers;

      public RetryFixture() {
         super(SERVER);
      }

      @Test
      public void createTrackedCache() {
         ContainerInfinispanServerDriver driver = (ContainerInfinispanServerDriver) ext.getServerDriver();
         List<String> currentIds = driver.getContainers().stream()
               .map(InfinispanGenericContainer::getContainerId).toList();
         assertStatus(NOT_FOUND, ext.rest().withClientConfiguration(restBuilders.get(TestUser.ADMIN))
               .get().cache(ext.getMethodName()).exists());
         if (ids != null) {
            if (stopContainer) {
               assertTrue(containers.stream().noneMatch(InfinispanGenericContainer::isRunning));
               assertTrue(currentIds.stream().noneMatch(ids::contains));
               containers = List.copyOf(driver.getContainers());
            } else {
               assertEquals(ids, currentIds);
            }
         }
         // Use the existing tracked-cache API so method cleanup also runs after a failure.
         if (!stopContainer) {
            ext.rest().withClientConfiguration(restBuilders.get(TestUser.ADMIN)).create();
         }
         if (ids == null) {
            ids = currentIds;
            containers = List.copyOf(driver.getContainers());
            if (stopContainer) {
               driver.stop(0);
            }
            fail("Intentional failure after cache creation");
         }
      }
   }
}
