package org.infinispan.client.hotrod;

import static org.infinispan.client.hotrod.test.HotRodClientTestingUtil.killRemoteCacheManager;
import static org.infinispan.client.hotrod.test.HotRodClientTestingUtil.killServers;
import static org.infinispan.server.hotrod.test.HotRodTestingUtil.hotRodCacheConfiguration;
import static org.infinispan.test.TestingUtil.extractInterceptorChain;
import static org.infinispan.testing.Exceptions.expectException;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Collections;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.infinispan.client.hotrod.configuration.ConfigurationBuilder;
import org.infinispan.client.hotrod.impl.ConfigurationProperties;
import org.infinispan.client.hotrod.impl.InternalRemoteCache;
import org.infinispan.client.hotrod.impl.operations.CacheOperationsFactory;
import org.infinispan.client.hotrod.test.HotRodClientTestingUtil;
import org.infinispan.commands.read.SizeCommand;
import org.infinispan.commons.CacheConfigurationException;
import org.infinispan.commons.util.IntSets;
import org.infinispan.distribution.BlockingInterceptor;
import org.infinispan.interceptors.impl.EntryWrappingInterceptor;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.server.hotrod.HotRodServer;
import org.infinispan.test.SingleCacheManagerTest;
import org.infinispan.test.fwk.TestCacheManagerFactory;
import org.testng.annotations.Test;

/**
 * Verifies that operations which may span the whole data set are bound to
 * {@link org.infinispan.client.hotrod.configuration.Configuration#longRunningOperationTimeout()} rather than to the
 * socket timeout, and that the per-call override replaces it.
 *
 * @since 16.3
 */
@Test(testName = "client.hotrod.LongRunningOperationTimeoutTest", groups = "functional")
public class LongRunningOperationTimeoutTest extends SingleCacheManagerTest {

   private static final int SOCKET_TIMEOUT = 1_000;
   // Deliberately not derived from the socket timeout, nor from the helper the operations use: an expected value
   // computed the same way as the value under test would not notice the production code changing.
   private static final long LONG_RUNNING_TIMEOUT = 8_000;
   private static final long PER_CALL_TIMEOUT = 25_000;

   private HotRodServer hotrodServer;
   private RemoteCacheManager remoteCacheManager;
   private CyclicBarrier barrier;

   @Override
   protected EmbeddedCacheManager createCacheManager() throws Exception {
      barrier = new CyclicBarrier(2);
      cacheManager = TestCacheManagerFactory.createCacheManager(hotRodCacheConfiguration());
      extractInterceptorChain(cacheManager.getCache())
            .addInterceptorBefore(new BlockingInterceptor<>(barrier, SizeCommand.class, true, true),
                  EntryWrappingInterceptor.class);
      hotrodServer = HotRodClientTestingUtil.startHotRodServer(cacheManager);

      ConfigurationBuilder builder = HotRodClientTestingUtil.newRemoteConfigurationBuilder(hotrodServer)
            .socketTimeout(SOCKET_TIMEOUT)
            .longRunningOperationTimeout(LONG_RUNNING_TIMEOUT, TimeUnit.MILLISECONDS)
            .maxRetries(0);
      remoteCacheManager = new RemoteCacheManager(builder.build());
      return cacheManager;
   }

   @Override
   protected void teardown() {
      killRemoteCacheManager(remoteCacheManager);
      killServers(hotrodServer);
      hotrodServer = null;
      super.teardown();
   }

   public void testSizeIsNotBoundToTheSocketTimeout() throws Exception {
      RemoteCache<String, String> cache = remoteCacheManager.getCache();

      Future<Integer> size = fork(cache::size);
      // The server side command is now blocked. Hold it for longer than the socket timeout, but for less than the
      // long running timeout: the operation must survive.
      barrier.await(10, TimeUnit.SECONDS);
      Thread.sleep(SOCKET_TIMEOUT * 2L);
      barrier.await(10, TimeUnit.SECONDS);

      assertEquals(Integer.valueOf(0), size.get(10, TimeUnit.SECONDS));
   }

   public void testOperationTimeouts() {
      InternalRemoteCache<String, String> cache = (InternalRemoteCache<String, String>) remoteCacheManager.<String, String>getCache();
      CacheOperationsFactory factory = cache.getOperationsFactory();

      // Single entry operations keep using the socket timeout, signalled by a non positive value
      assertEquals(-1L, factory.newGetOperation("k").timeout());
      assertEquals(-1L, factory.newContainsKeyOperation("k").timeout());

      // Operations which span the whole data set use the configured long running timeout instead
      assertEquals(LONG_RUNNING_TIMEOUT, factory.newSizeOperation().timeout());
      assertEquals(LONG_RUNNING_TIMEOUT, factory.newClearOperation().timeout());
      assertEquals(LONG_RUNNING_TIMEOUT, factory.newStatsOperation().timeout());
      assertEquals(LONG_RUNNING_TIMEOUT, factory.newGetAllBytesOperation(Collections.emptySet()).timeout());
      assertEquals(LONG_RUNNING_TIMEOUT, factory.newRemoveAllBytesOperation(Collections.emptySet()).timeout());
      assertEquals(LONG_RUNNING_TIMEOUT,
            factory.newPutAllBytesOperation(Collections.emptyMap(), 0, TimeUnit.SECONDS, 0, TimeUnit.SECONDS).timeout());
      assertEquals(LONG_RUNNING_TIMEOUT,
            factory.newIterationStartOperation(null, null, IntSets.immutableEmptySet(), 10, false).timeout());
      assertEquals(LONG_RUNNING_TIMEOUT, factory.newIterationEndOperation(new byte[]{1}).timeout());
      assertEquals(LONG_RUNNING_TIMEOUT, factory.executeOperation("task", Map.<String, byte[]>of(), null).timeout());
   }

   public void testDefaultLongRunningTimeoutIsIndependentOfTheSocketTimeout() {
      assertEquals(60_000, ConfigurationProperties.DEFAULT_LONG_RUNNING_OPERATION_TIMEOUT);

      ConfigurationBuilder builder = HotRodClientTestingUtil.newRemoteConfigurationBuilder(hotrodServer)
            .socketTimeout(SOCKET_TIMEOUT);
      assertEquals(ConfigurationProperties.DEFAULT_LONG_RUNNING_OPERATION_TIMEOUT,
            builder.build().longRunningOperationTimeout());
   }

   public void testPerCallTimeoutOverridesTheConfiguredOne() {
      InternalRemoteCache<String, String> cache =
            (InternalRemoteCache<String, String>) remoteCacheManager.<String, String>getCache();
      assertEquals(LONG_RUNNING_TIMEOUT, cache.getOperationsFactory().newSizeOperation().timeout());

      InternalRemoteCache<String, String> withTimeout =
            (InternalRemoteCache<String, String>) cache.withTimeout(PER_CALL_TIMEOUT, TimeUnit.MILLISECONDS);
      assertEquals(PER_CALL_TIMEOUT, withTimeout.getOperationsFactory().newSizeOperation().timeout());

      // Single entry operations keep using the socket timeout even through the override
      assertEquals(-1L, withTimeout.getOperationsFactory().newGetOperation("k").timeout());

      // The override is scoped to the returned instance
      assertEquals(LONG_RUNNING_TIMEOUT, cache.getOperationsFactory().newSizeOperation().timeout());

      // The derived view keeps the type of the cache it came from, so a subclass does not lose its behaviour
      assertEquals(cache.getClass(), withTimeout.getClass());
   }

   public void testNonPositiveLongRunningTimeoutIsRejected() {
      ConfigurationBuilder builder = HotRodClientTestingUtil.newRemoteConfigurationBuilder(hotrodServer)
            .longRunningOperationTimeout(0, TimeUnit.MILLISECONDS);
      expectException(CacheConfigurationException.class, builder::build);
   }

   public void testLongRunningTimeoutSurvivesAPropertiesRoundTrip() {
      ConfigurationBuilder builder = HotRodClientTestingUtil.newRemoteConfigurationBuilder(hotrodServer)
            .longRunningOperationTimeout(PER_CALL_TIMEOUT, TimeUnit.MILLISECONDS);
      Properties properties = builder.build().properties();

      ConfigurationBuilder fromProperties = new ConfigurationBuilder();
      fromProperties.withProperties(properties);
      assertEquals(PER_CALL_TIMEOUT, fromProperties.build().longRunningOperationTimeout());
   }
}
