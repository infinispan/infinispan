package org.infinispan.core.test.jupiter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.infinispan.core.test.jupiter.TestData.key;
import static org.infinispan.core.test.jupiter.TestData.value;

import org.infinispan.Cache;
import org.junit.jupiter.api.Test;

/**
 * Validates the test harness with a single non-clustered node.
 * <p>
 * The context is a test method parameter: each method receives its own
 * {@link InfinispanContext}, so nothing created by one test can leak into
 * another one.
 */
@InfinispanCluster
class BasicSingleNodeTest {

   @Test
   void testPutAndGet(InfinispanContext ctx) {
      InfinispanContext.CacheHandle<String, String> handle = ctx.createCache();
      Cache<String, String> cache = handle.cache();

      cache.put(key(), value());
      assertThat(cache.get(key())).isEqualTo(value());
   }

   @Test
   void testCacheIsolation(InfinispanContext ctx) {
      InfinispanContext.CacheHandle<String, String> cache1 = ctx.createCache();
      InfinispanContext.CacheHandle<String, String> cache2 = ctx.createCache();

      cache1.cache().put(key(), value(1));
      cache2.cache().put(key(), value(2));

      assertThat(cache1.cache().get(key())).isEqualTo(value(1));
      assertThat(cache2.cache().get(key())).isEqualTo(value(2));
   }

   @Test
   void testSingleNode(InfinispanContext ctx) {
      assertThat(ctx.numNodes()).isEqualTo(1);
   }

   /**
    * Every {@link TestData} overload must resolve the calling test method, even
    * the ones which delegate to another overload internally.
    */
   @Test
   void testKeysAreScopedToTheCallingTestMethod() {
      String method = "testKeysAreScopedToTheCallingTestMethod";

      assertThat(key()).isEqualTo("k0-" + method);
      assertThat(key(1)).isEqualTo("k1-" + method);
      assertThat(key(1, "pre")).isEqualTo("pre-k1-" + method);
      assertThat(value()).isEqualTo("v0-" + method);
      assertThat(value(1)).isEqualTo("v1-" + method);
      assertThat(value(1, "pre")).isEqualTo("pre-v1-" + method);
   }
}
