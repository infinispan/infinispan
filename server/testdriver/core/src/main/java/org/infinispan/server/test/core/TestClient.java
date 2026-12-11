package org.infinispan.server.test.core;

import static org.infinispan.commons.internal.InternalCacheNames.SCRIPT_CACHE_NAME;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.infinispan.client.hotrod.RemoteCache;
import org.infinispan.client.hotrod.RemoteCacheContainer;
import org.infinispan.client.hotrod.RemoteCacheManager;
import org.infinispan.client.hotrod.RemoteCounterManagerFactory;
import org.infinispan.client.hotrod.exceptions.HotRodClientException;
import org.infinispan.client.hotrod.multimap.MultimapCacheManager;
import org.infinispan.client.hotrod.multimap.RemoteMultimapCacheManagerFactory;
import org.infinispan.client.rest.RestClient;
import org.infinispan.client.rest.RestResponse;
import org.infinispan.client.rest.configuration.RestClientConfigurationBuilder;
import org.infinispan.commons.util.Util;
import org.infinispan.counter.api.CounterManager;
import org.infinispan.server.test.api.CliTestDriver;
import org.infinispan.server.test.api.HotRodTestClientDriver;
import org.infinispan.server.test.api.JmxTestClient;
import org.infinispan.server.test.api.MemcachedTestClientDriver;
import org.infinispan.server.test.api.RespTestClientDriver;
import org.infinispan.server.test.api.RestTestClientDriver;
import org.infinispan.testing.Eventually;
import org.infinispan.testing.Testing;
import org.infinispan.util.logging.Log;
import org.infinispan.util.logging.LogFactory;

import net.spy.memcached.ConnectionFactoryBuilder;
import net.spy.memcached.MemcachedClient;

/**
 * Holds the client part of the testing utilities
 *
 * @author Katia Aresti
 * @since 11
 */
public class TestClient {
   private static final Log log = LogFactory.getLog(TestClient.class);
   protected InfinispanServerTestConfiguration configuration;
   protected TestServer testServer;
   protected List<AutoCloseable> resources;
   protected Map<String, RemoteCacheManager> hotrodCacheMap;
   protected Map<String, RestClient> restCacheMap;
   private String methodName;

   public TestClient(TestServer testServer) {
      this.testServer = testServer;
   }

   public <T extends AutoCloseable> T registerResource(T resource) {
      resources.add(resource);
      return resource;
   }

   public void registerHotRodCache(String name, RemoteCacheManager remoteCacheManager) {
      hotrodCacheMap.put(name, remoteCacheManager);
   }

   public void registerRestCache(String name, RestClient restClient) {
      restCacheMap.put(name, restClient);
   }

   public InfinispanServerDriver getServerDriver() {
      if (!testServer.isDriverInitialized()) {
         throw new IllegalStateException("Operation not supported before test starts");
      }
      return testServer.getDriver();
   }

   public CliTestDriver cli() {
      return new CliTestDriver(testServer.getDriver(), this);
   }

   public HotRodTestClientDriver hotrod() {
      return new HotRodTestClientDriver(testServer, this);
   }

   public RestTestClientDriver rest() {
      return new RestTestClientDriver(testServer, this);
   }

   public RespTestClientDriver resp() {
      return new RespTestClientDriver(testServer, this);
   }

   public MemcachedTestClientDriver memcached() {
      return new MemcachedTestClientDriver(testServer, this);
   }

   public JmxTestClient jmx() {
      return new JmxTestClient(testServer, this);
   }

   public CounterManager getCounterManager() {
      RemoteCacheManager remoteCacheManager = registerResource(hotrod().createRemoteCacheManager());
      return RemoteCounterManagerFactory.asCounterManager(remoteCacheManager);
   }

   public <K, V> MultimapCacheManager<K, V> getRemoteMultimapCacheManager() {
      RemoteCacheManager remoteCacheManager = registerResource(hotrod().createRemoteCacheManager());
      return RemoteMultimapCacheManagerFactory.from(remoteCacheManager);
   }

   public void setMethodName(String methodName) {
      this.methodName = methodName;
   }

   public void clearResources() {
      clearResources(true);
   }

   public void clearResources(boolean removeCaches) {
      List<Throwable> exceptions = new ArrayList<>();
      if (removeCaches) {
         if (hotrodCacheMap != null) {
            hotrodCacheMap.forEach((n, rcm) -> {
               try {
                  rcm.administration().removeCache(n);
               } catch (Exception e) {
                  log.debugf(e, "Unable to remove Hot Rod cache %s", n);
                  exceptions.add(e);
               }
            });
         }
         if (restCacheMap != null) {
            restCacheMap.forEach((n, rc) -> {
               try {
                  // Await deletion before closing the client or allowing a retry to recreate the cache.
                  try (RestResponse response = rc.cache(n).delete().toCompletableFuture()
                        .get(RestTestClientDriver.TIMEOUT, TimeUnit.SECONDS)) {
                     if (response.status() != 200 && response.status() != 204 && response.status() != 404) {
                        throw new IllegalStateException("Unable to remove REST cache " + n + ": " + response.status());
                     }
                  }
               } catch (Exception e) {
                  log.debugf(e, "Unable to remove REST cache %s", n);
                  exceptions.add(e);
               }
            });
         }
      }
      if (hotrodCacheMap != null) {
         hotrodCacheMap.clear();
      }
      if (restCacheMap != null) {
         restCacheMap.clear();
      }
      if (resources != null) {
         ExecutorService executor = Executors.newSingleThreadExecutor();
         try {
            CompletableFuture
                  .allOf(
                        resources.stream()
                              .map(resource -> CompletableFuture.runAsync(() -> Util.close(resource), executor))
                              .toArray(i -> new CompletableFuture<?>[i])
                  )
                  .get(Eventually.DEFAULT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
         } catch (ExecutionException | InterruptedException | TimeoutException e) {
            exceptions.add(new IllegalStateException("Unable to close resources for " + methodName, e));
         } finally {
            resources.clear();
            executor.shutdown();
         }
      }
      if (!exceptions.isEmpty()) {
         IllegalStateException e = new IllegalStateException("Error clearing test resources for " + methodName, exceptions.get(0));
         for (int i = 1; i < exceptions.size(); i++) {
            e.addSuppressed(exceptions.get(i));
         }
         throw e;
      }
   }

   public TestClient initResources() {
      resources = new ArrayList<>();
      hotrodCacheMap = new HashMap<>();
      restCacheMap = new HashMap<>();
      return this;
   }

   public String addScript(RemoteCacheContainer remoteCacheManager, String script) {
      RemoteCache<String, String> scriptCache = remoteCacheManager.getCache(SCRIPT_CACHE_NAME);
      try (InputStream in = this.getClass().getClassLoader().getResourceAsStream(script)) {
         scriptCache.put(getMethodName(), Testing.loadFileAsString(in));
      } catch (HotRodClientException e) {
         throw e;
      } catch (Exception e) {
         throw new RuntimeException(e);
      }
      return getMethodName();
   }

   public RestClient newRestClient(RestClientConfigurationBuilder restClientConfigurationBuilder) {
      RestClient restClient = testServer.newRestClient(restClientConfigurationBuilder);
      registerResource(restClient);
      return restClient;
   }

   public MemcachedClient getMemcachedClient(ConnectionFactoryBuilder builder) {
      TestServer.CloseableMemcachedClient memcachedClient = testServer.newMemcachedClient(builder);
      return registerResource(memcachedClient).client();
   }

   public String getMethodName() {
      return getMethodName((Object) null);
   }

   public String getMethodName(Object... qualifiers) {
      StringBuilder sb = new StringBuilder("C").append(methodName);
      if (qualifiers != null) {
         for (Object q : qualifiers) {
            if (q != null)
               sb.append(q);
         }
      }
      String cacheName = sb.toString();
      try {
         MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
         byte[] digest = sha1.digest(cacheName.getBytes(StandardCharsets.UTF_8));
         return Util.toHexString(digest);
      } catch (NoSuchAlgorithmException e) {
         // Won't happen
         return null;
      }
   }
}
