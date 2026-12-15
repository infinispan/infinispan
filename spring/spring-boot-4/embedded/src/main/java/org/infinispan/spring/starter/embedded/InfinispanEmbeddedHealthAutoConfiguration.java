package org.infinispan.spring.starter.embedded;

import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.spring.starter.embedded.health.InfinispanEmbeddedHealthIndicator;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnSingleCandidate;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.health.autoconfigure.contributor.ConditionalOnEnabledHealthIndicator;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Contributes an Actuator health indicator for the embedded Cache Manager when Actuator is on the classpath.
 * <p>
 * The indicator follows the Actuator convention for switching a health indicator off, so it is disabled with
 * {@code management.health.infinispanEmbedded.enabled=false} or, together with every other indicator, with
 * {@code management.health.defaults.enabled=false}.
 * </p>
 */
@Configuration(proxyBeanMethods = false)
@AutoConfigureAfter(InfinispanEmbeddedAutoConfiguration.class)
//Since a jar with configuration might be missing (which would result in TypeNotPresentExceptionProxy), we need to
//use String based methods.
//See https://github.com/spring-projects/spring-boot/issues/1733
@ConditionalOnClass(name = {
      "org.infinispan.manager.EmbeddedCacheManager",
      "org.springframework.boot.health.contributor.HealthIndicator"
})
@ConditionalOnProperty(value = "infinispan.embedded.enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(InfinispanEmbeddedConfigurationProperties.class)
public class InfinispanEmbeddedHealthAutoConfiguration {

   public static final String HEALTH_INDICATOR_NAME = "infinispanEmbeddedHealthIndicator";

   /**
    * The name Actuator derives from {@link #HEALTH_INDICATOR_NAME} by dropping the {@code HealthIndicator} suffix. It
    * is the key of the component in the health response and the name of the
    * {@code management.health.<name>.enabled} property.
    */
   public static final String HEALTH_CONTRIBUTOR_NAME = "infinispanEmbedded";

   /**
    * Only contributed when a single Cache Manager can be resolved, either because there is only one or because one is
    * marked as primary. An application that disables the starter and defines several Cache Managers of its own would
    * otherwise fail to start, as there would be no way to tell which one the indicator reports on.
    */
   @Bean(HEALTH_INDICATOR_NAME)
   @ConditionalOnSingleCandidate(type = "org.infinispan.manager.EmbeddedCacheManager")
   @ConditionalOnMissingBean(name = HEALTH_INDICATOR_NAME)
   @ConditionalOnEnabledHealthIndicator(HEALTH_CONTRIBUTOR_NAME)
   public InfinispanEmbeddedHealthIndicator infinispanEmbeddedHealthIndicator(EmbeddedCacheManager cacheManager,
                                                                             InfinispanEmbeddedConfigurationProperties properties) {
      return new InfinispanEmbeddedHealthIndicator(cacheManager, properties.getHealth());
   }
}
