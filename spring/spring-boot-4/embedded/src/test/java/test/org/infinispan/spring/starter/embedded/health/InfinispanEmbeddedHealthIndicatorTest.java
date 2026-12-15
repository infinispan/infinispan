package test.org.infinispan.spring.starter.embedded.health;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;

import org.infinispan.commons.util.Util;
import org.infinispan.commons.util.Version;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.configuration.global.GlobalConfigurationBuilder;
import org.infinispan.health.HealthStatus;
import org.infinispan.lifecycle.ComponentStatus;
import org.infinispan.manager.CacheManagerInfo;
import org.infinispan.manager.DefaultCacheManager;
import org.infinispan.remoting.transport.NodeVersion;
import org.infinispan.spring.starter.embedded.InfinispanEmbeddedConfigurationProperties.HealthProperties;
import org.infinispan.spring.starter.embedded.health.InfinispanEmbeddedHealthIndicator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.Status;

/**
 * Verifies the indicator against a real, local Cache Manager. States that a single node cannot be driven into, such
 * as a cluster whose members run different versions, are covered by {@link InfinispanEmbeddedHealthIndicatorSimulatedStatesTest},
 * and the membership of a real cluster by {@link InfinispanEmbeddedHealthIndicatorClusteredTest}.
 */
public class InfinispanEmbeddedHealthIndicatorTest {

   private static final String CACHE_NAME = "people";

   private DefaultCacheManager cacheManager;

   @AfterEach
   public void stopCacheManager() {
      Util.close(cacheManager);
   }

   @Test
   public void testRunningCacheManagerIsUp() {
      cacheManager = startedCacheManager();
      cacheManager.getCache(CACHE_NAME);

      Health health = health(new HealthProperties());

      assertThat(health.getStatus()).isEqualTo(Status.UP);
      assertThat(health.getDetails())
            .containsEntry("cache_manager_status", ComponentStatus.RUNNING.toString())
            .containsEntry("cluster_health", HealthStatus.HEALTHY.name())
            .containsEntry("cluster_name", cacheManager.getCacheManagerInfo().getClusterName())
            .containsEntry("cluster_size", 1)
            .containsEntry("coordinator", false)
            .containsEntry("node_address", "local")
            .containsEntry("physical_addresses", CacheManagerInfo.LOCAL_NODE)
            .containsEntry("version", Version.getVersion())
            .containsEntry("caches", Map.of(CACHE_NAME, HealthStatus.HEALTHY.name()))
            .containsEntry("rolling_upgrade", false);
   }

   @Test
   public void testCacheManagerWithoutTransportReportsItselfAsTheOnlyMember() {
      cacheManager = startedCacheManager();

      assertThat(members(health(new HealthProperties()))).containsExactly(Map.of(
            "node_address", "local",
            "version", NodeVersion.INSTANCE.toString(),
            "physical_addresses", CacheManagerInfo.LOCAL_NODE));
   }

   @Test
   public void testMembershipCanBeDisabled() {
      cacheManager = startedCacheManager();
      HealthProperties properties = new HealthProperties();
      properties.getMembership().setEnabled(false);

      Health health = health(properties);

      assertThat(health.getStatus()).isEqualTo(Status.UP);
      assertThat(health.getDetails())
            .containsEntry("cluster_health", HealthStatus.HEALTHY.name())
            .doesNotContainKeys("members", "rolling_upgrade");
   }

   @Test
   public void testCachesThatAreNotStartedYetAreLeftOut() {
      // A cache that is configured but not started has no component registry, so the Cache Manager reports it as
      // FAILED while the cluster health skips it. Listing it would contradict the cluster_health next to it.
      cacheManager = startedCacheManager();
      cacheManager.defineConfiguration("pending", new ConfigurationBuilder().build());
      cacheManager.getCache(CACHE_NAME);

      Health health = health(new HealthProperties());

      assertThat(health.getStatus()).isEqualTo(Status.UP);
      assertThat(health.getDetails()).containsEntry("caches", Map.of(CACHE_NAME, HealthStatus.HEALTHY.name()));
   }

   /**
    * A Cache Manager that has not been started is not ready yet, which is not a failure.
    */
   @Test
   public void testCacheManagerThatIsNotStartedIsOutOfService() {
      cacheManager = new DefaultCacheManager(globalConfiguration().build(), false);

      Health health = health(new HealthProperties());

      assertThat(health.getStatus()).isEqualTo(Status.OUT_OF_SERVICE);
      assertThat(health.getDetails())
            .containsEntry("cache_manager_status", ComponentStatus.INSTANTIATED.toString())
            .doesNotContainKeys("cluster_health", "caches", "members", "rolling_upgrade");
   }

   /**
    * A Cache Manager that was stopped on purpose is not ready any more, which is not a failure either.
    */
   @Test
   public void testStoppedCacheManagerIsOutOfService() {
      cacheManager = startedCacheManager();
      cacheManager.stop();

      Health health = health(new HealthProperties());

      assertThat(health.getStatus()).as("details: %s", health.getDetails()).isEqualTo(Status.OUT_OF_SERVICE);
      assertThat(health.getDetails())
            .containsEntry("cache_manager_status", ComponentStatus.TERMINATED.toString())
            .doesNotContainKeys("cluster_health", "caches", "members", "rolling_upgrade");
   }

   private Health health(HealthProperties properties) {
      return new InfinispanEmbeddedHealthIndicator(cacheManager, properties).health();
   }

   @SuppressWarnings("unchecked")
   private static List<Map<String, Object>> members(Health health) {
      return (List<Map<String, Object>>) health.getDetails().get("members");
   }

   private static DefaultCacheManager startedCacheManager() {
      DefaultCacheManager cacheManager = new DefaultCacheManager(globalConfiguration().build());
      cacheManager.defineConfiguration(CACHE_NAME, new ConfigurationBuilder().build());
      return cacheManager;
   }

   private static GlobalConfigurationBuilder globalConfiguration() {
      GlobalConfigurationBuilder global = new GlobalConfigurationBuilder();
      // Other tests in this module keep their application context open, so the default JMX domain stays taken.
      global.jmx().disable();
      return global;
   }
}
