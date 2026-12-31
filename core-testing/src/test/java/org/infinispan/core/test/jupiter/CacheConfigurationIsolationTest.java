package org.infinispan.core.test.jupiter;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

/**
 * Validates that cache configurations created by one test are not replayed on
 * nodes added by a later test.
 */
@InfinispanCluster(numNodes = 2)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class CacheConfigurationIsolationTest {

   private static final String CACHE_METHOD = "createsCache";

   @InfinispanResource
   InfinispanContext ctx;

   @Test
   @Order(1)
   void createsCache() {
      ctx.createCache();
      assertThat(ctx.manager(0).getCacheConfiguration(cacheName())).isNotNull();
   }

   @Test
   @Order(2)
   void addedNodeDoesNotInheritCachesFromPreviousTest() {
      // The previous test's cache is removed by the per-test cleanup
      assertThat(ctx.manager(0).getCacheConfiguration(cacheName())).isNull();

      ctx.addNode();

      // A node added in this test must not inherit the previous test's cache configuration
      assertThat(ctx.manager(2).getCacheConfiguration(cacheName())).isNull();
   }

   private static String cacheName() {
      return CacheConfigurationIsolationTest.class.getSimpleName() + "." + CACHE_METHOD + "-0";
   }
}
