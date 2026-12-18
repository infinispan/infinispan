package org.infinispan.spring.embedded.provider;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.test.MultipleCacheManagersTest;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.CachePut;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.cache.annotation.EnableCaching;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.testng.annotations.AfterClass;
import org.testng.annotations.Test;

/**
 * End-to-end counterpart of {@link SpringEmbeddedCacheInvalidationTest}: each node of an invalidation cache has its own
 * Spring application context with {@code putForExternalReadOnLoad} enabled, and the cache is used only through the
 * Spring Cache annotations of a proxied bean.
 */
@Test(groups = "functional", testName = "spring.embedded.provider.SpringEmbeddedCacheInvalidationAnnotationsTest")
public class SpringEmbeddedCacheInvalidationAnnotationsTest extends MultipleCacheManagersTest {

   static final String CACHE = "books";
   static final String REACTIVE_CACHE = "books-reactive";

   private final AnnotationConfigApplicationContext[] contexts = new AnnotationConfigApplicationContext[2];

   @Override
   protected void createCacheManagers() throws Throwable {
      ConfigurationBuilder builder = new ConfigurationBuilder();
      builder.clustering().cacheMode(CacheMode.INVALIDATION_SYNC);
      createClusteredCaches(contexts.length, CACHE, builder);
      defineConfigurationOnAllManagers(REACTIVE_CACHE, builder);
      waitForClusterToForm(REACTIVE_CACHE);
      for (int i = 0; i < contexts.length; i++) {
         contexts[i] = new AnnotationConfigApplicationContext();
         contexts[i].getBeanFactory().registerSingleton("nativeCacheManager", manager(i));
         contexts[i].register(CachingConfiguration.class);
         contexts[i].refresh();
      }
   }

   @AfterClass(alwaysRun = true)
   @Override
   protected void destroy() {
      for (AnnotationConfigApplicationContext context : contexts) {
         if (context != null) {
            context.close();
         }
      }
      super.destroy();
   }

   private BookService service(int node) {
      return contexts[node].getBean(BookService.class);
   }

   public void testCacheableSyncLoadDoesNotInvalidateOtherNodes() {
      String v0 = service(0).find("k1");
      String v1 = service(1).find("k1");
      assertNotEquals(v0, v1);

      // node0 keeps its entry: the load on node1 did not invalidate it, so node0 does not load the value again
      assertEquals(v0, cache(0, CACHE).get("k1"));
      assertEquals(v1, cache(1, CACHE).get("k1"));
      assertEquals(v0, service(0).find("k1"));
      assertEquals(1, service(0).loads("k1"));
   }

   public void testCacheableWithoutSyncInvalidatesOtherNodes() {
      // without sync, Spring stores the loaded value with Cache#put, like @CachePut
      service(0).findWithoutSync("k2");
      String v1 = service(1).findWithoutSync("k2");

      assertNull(cache(0, CACHE).get("k2"));
      assertEquals(v1, cache(1, CACHE).get("k2"));
      service(0).findWithoutSync("k2");
      assertEquals(2, service(0).loads("k2"));
   }

   public void testCachePutAndCacheEvictInvalidateOtherNodes() {
      service(0).find("k3");
      service(1).update("k3", "updated");
      assertNull(cache(0, CACHE).get("k3"));
      assertEquals("updated", cache(1, CACHE).get("k3"));
      assertEquals("updated", service(1).find("k3"));

      String v0 = service(0).find("k3");
      assertEquals(v0, cache(0, CACHE).get("k3"));
      service(1).evict("k3");
      assertNull(cache(0, CACHE).get("k3"));
      assertNull(cache(1, CACHE).get("k3"));
   }

   public void testAsyncCacheableLoadDoesNotInvalidateOtherNodes() throws Exception {
      String v0 = service(0).findAsync("k4").get(10, TimeUnit.SECONDS);
      String v1 = service(1).findAsync("k4").get(10, TimeUnit.SECONDS);
      assertNotEquals(v0, v1);

      assertEquals(v0, cache(0, REACTIVE_CACHE).get("k4"));
      assertEquals(v1, cache(1, REACTIVE_CACHE).get("k4"));
      assertEquals(v0, service(0).findAsync("k4").get(10, TimeUnit.SECONDS));
      assertEquals(1, service(0).loads("k4"));
   }

   @Configuration
   @EnableCaching
   public static class CachingConfiguration {

      @Bean
      @Primary
      public SpringEmbeddedCacheManager cacheManager(EmbeddedCacheManager nativeCacheManager) {
         return new SpringEmbeddedCacheManager(nativeCacheManager, false, true);
      }

      @Bean
      public SpringEmbeddedCacheManager reactiveCacheManager(EmbeddedCacheManager nativeCacheManager) {
         return new SpringEmbeddedCacheManager(nativeCacheManager, true, true);
      }

      @Bean
      public BookService bookService(EmbeddedCacheManager nativeCacheManager) {
         return new BookService(String.valueOf(nativeCacheManager.getAddress()));
      }
   }

   public static class BookService {

      private final String node;
      private final Map<String, AtomicInteger> loads = new ConcurrentHashMap<>();

      public BookService(String node) {
         this.node = node;
      }

      @Cacheable(cacheNames = CACHE, sync = true)
      public String find(String id) {
         return load(id);
      }

      @Cacheable(cacheNames = CACHE)
      public String findWithoutSync(String id) {
         return load(id);
      }

      @Cacheable(cacheNames = REACTIVE_CACHE, cacheManager = "reactiveCacheManager", sync = true)
      public CompletableFuture<String> findAsync(String id) {
         return CompletableFuture.completedFuture(load(id));
      }

      @CachePut(cacheNames = CACHE, key = "#p0")
      public String update(String id, String value) {
         return value;
      }

      @CacheEvict(cacheNames = CACHE)
      public void evict(String id) {
      }

      public int loads(String id) {
         AtomicInteger count = loads.get(id);
         return count == null ? 0 : count.get();
      }

      private String load(String id) {
         return id + "@" + node + "#" + loads.computeIfAbsent(id, k -> new AtomicInteger()).incrementAndGet();
      }
   }
}
