package test.org.infinispan.spring.starter.embedded.health;

import static org.assertj.core.api.Assertions.assertThat;
import static org.infinispan.spring.starter.embedded.InfinispanEmbeddedHealthAutoConfiguration.HEALTH_INDICATOR_NAME;

import java.util.List;
import java.util.Map;

import org.infinispan.commons.util.Version;
import org.infinispan.configuration.global.GlobalConfigurationBuilder;
import org.infinispan.health.HealthStatus;
import org.infinispan.lifecycle.ComponentStatus;
import org.infinispan.manager.DefaultCacheManager;
import org.infinispan.remoting.transport.NodeVersion;
import org.infinispan.spring.starter.embedded.InfinispanEmbeddedAutoConfiguration;
import org.infinispan.spring.starter.embedded.InfinispanEmbeddedCacheManagerAutoConfiguration;
import org.infinispan.spring.starter.embedded.InfinispanEmbeddedHealthAutoConfiguration;
import org.infinispan.spring.starter.embedded.InfinispanGlobalConfigurationCustomizer;
import org.infinispan.spring.starter.embedded.health.InfinispanEmbeddedHealthIndicator;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

public class InfinispanEmbeddedHealthAutoConfigurationTest {

   private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
         // Other tests in this module keep their application context open, so the default JMX domain stays taken.
         .withUserConfiguration(JmxDisabledConfiguration.class)
         .withConfiguration(AutoConfigurations.of(
               InfinispanEmbeddedAutoConfiguration.class,
               InfinispanEmbeddedCacheManagerAutoConfiguration.class,
               InfinispanEmbeddedHealthAutoConfiguration.class));

   @Test
   public void testHealthIndicatorIsRegisteredByDefault() {
      contextRunner.run(context -> assertThat(context)
            .hasBean(HEALTH_INDICATOR_NAME)
            .hasSingleBean(InfinispanEmbeddedHealthIndicator.class));
   }

   @Test
   public void testLocalCacheManagerIsUp() {
      contextRunner.run(context -> {
         Health health = context.getBean(InfinispanEmbeddedHealthIndicator.class).health();

         assertThat(health.getStatus()).isEqualTo(Status.UP);
         assertThat(health.getDetails())
               .containsEntry("cluster_health", HealthStatus.HEALTHY.name())
               .containsEntry("cluster_name", "default-autoconfigure")
               .containsEntry("cluster_size", 1)
               .containsEntry("node_address", "local")
               .containsEntry("cache_manager_status", ComponentStatus.RUNNING.toString())
               .containsEntry("version", Version.getVersion())
               .containsEntry("rolling_upgrade", false);
         assertThat(members(health)).containsExactly(
               Map.of("node_address", "local", "version", NodeVersion.INSTANCE.toString()));
      });
   }

   @Test
   public void testMembershipCanBeDisabled() {
      contextRunner.withPropertyValues("infinispan.embedded.health.membership.enabled=false").run(context -> {
         Health health = context.getBean(InfinispanEmbeddedHealthIndicator.class).health();

         assertThat(health.getStatus()).isEqualTo(Status.UP);
         assertThat(health.getDetails()).doesNotContainKeys("members", "rolling_upgrade");
      });
   }

   @Test
   public void testHealthIndicatorCanBeDisabled() {
      contextRunner.withPropertyValues("management.health.infinispanEmbedded.enabled=false")
            .run(context -> assertThat(context).doesNotHaveBean(InfinispanEmbeddedHealthIndicator.class));
   }

   @Test
   public void testHealthIndicatorIsDisabledWithTheOtherIndicators() {
      contextRunner.withPropertyValues("management.health.defaults.enabled=false")
            .run(context -> assertThat(context).doesNotHaveBean(InfinispanEmbeddedHealthIndicator.class));
   }

   @Test
   public void testHealthIndicatorStaysEnabledWhenItOptsOutOfTheDefaults() {
      contextRunner
            .withPropertyValues("management.health.defaults.enabled=false",
                  "management.health.infinispanEmbedded.enabled=true")
            .run(context -> assertThat(context).hasSingleBean(InfinispanEmbeddedHealthIndicator.class));
   }

   @Test
   public void testHealthIndicatorIsAbsentWhenTheStarterIsDisabled() {
      contextRunner.withPropertyValues("infinispan.embedded.enabled=false")
            .run(context -> assertThat(context).doesNotHaveBean(InfinispanEmbeddedHealthIndicator.class));
   }

   @Test
   public void testHealthIndicatorIsAbsentWithoutACacheManager() {
      contextRunner.withPropertyValues("spring.cache.type=NONE").run(context -> {
         assertThat(context).hasNotFailed();
         assertThat(context).doesNotHaveBean(InfinispanEmbeddedHealthIndicator.class);
      });
   }

   @Test
   public void testHealthIndicatorIsAbsentWithoutActuator() {
      contextRunner.withClassLoader(new FilteredClassLoader(HealthIndicator.class)).run(context -> {
         assertThat(context).hasNotFailed();
         assertThat(context).doesNotHaveBean(HEALTH_INDICATOR_NAME);
      });
   }

   /**
    * An application can switch off the cache integration of the starter and define Cache Managers of its own. With
    * more than one and none of them primary, the indicator cannot tell which one to report on, so it must step aside
    * rather than fail the startup of the application.
    */
   @Test
   public void testHealthIndicatorIsAbsentWithSeveralCacheManagers() {
      contextRunner.withPropertyValues("infinispan.embedded.cache.enabled=false")
            .withUserConfiguration(SeveralCacheManagersConfiguration.class)
            .run(context -> {
               assertThat(context).hasNotFailed();
               assertThat(context).doesNotHaveBean(InfinispanEmbeddedHealthIndicator.class);
            });
   }

   @Test
   public void testHealthIndicatorReportsOnThePrimaryCacheManager() {
      contextRunner.withPropertyValues("infinispan.embedded.cache.enabled=false")
            .withUserConfiguration(SeveralCacheManagersConfiguration.class, PrimaryCacheManagerConfiguration.class)
            .run(context -> {
               assertThat(context).hasNotFailed();
               assertThat(context.getBean(InfinispanEmbeddedHealthIndicator.class).health().getDetails())
                     .containsEntry("cluster_name", "primary-cluster");
            });
   }

   @Test
   public void testUserDefinedIndicatorWins() {
      contextRunner.withUserConfiguration(CustomHealthIndicatorConfiguration.class).run(context -> {
         assertThat(context).doesNotHaveBean(InfinispanEmbeddedHealthIndicator.class);
         assertThat(context.getBean(HEALTH_INDICATOR_NAME, HealthIndicator.class).health().getDetails())
               .containsEntry("custom", true);
      });
   }

   @SuppressWarnings("unchecked")
   private static List<Map<String, Object>> members(Health health) {
      return (List<Map<String, Object>>) health.getDetails().get("members");
   }

   @Configuration(proxyBeanMethods = false)
   static class JmxDisabledConfiguration {

      @Bean
      public InfinispanGlobalConfigurationCustomizer jmxDisabledCustomizer() {
         return builder -> builder.jmx().disable();
      }
   }

   @Configuration(proxyBeanMethods = false)
   static class SeveralCacheManagersConfiguration {

      @Bean
      public DefaultCacheManager firstCacheManager() {
         return cacheManager("first-cluster");
      }

      @Bean
      public DefaultCacheManager secondCacheManager() {
         return cacheManager("second-cluster");
      }
   }

   @Configuration(proxyBeanMethods = false)
   static class PrimaryCacheManagerConfiguration {

      @Bean
      @Primary
      public DefaultCacheManager primaryCacheManager() {
         return cacheManager("primary-cluster");
      }
   }

   private static DefaultCacheManager cacheManager(String clusterName) {
      GlobalConfigurationBuilder global = new GlobalConfigurationBuilder();
      global.transport().clusterName(clusterName);
      global.jmx().disable();
      return new DefaultCacheManager(global.build());
   }

   @Configuration(proxyBeanMethods = false)
   static class CustomHealthIndicatorConfiguration {

      @Bean(HEALTH_INDICATOR_NAME)
      public HealthIndicator customHealthIndicator() {
         return () -> Health.up().withDetail("custom", true).build();
      }
   }
}
