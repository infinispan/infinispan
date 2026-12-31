package org.infinispan.client.hotrod.near;

import static org.assertj.core.api.Assertions.assertThat;
import static org.infinispan.server.hotrod.test.HotRodTestingUtil.hotRodCacheConfiguration;

import java.util.concurrent.TimeUnit;

import org.infinispan.client.hotrod.RemoteCache;
import org.infinispan.client.hotrod.RemoteCacheManager;
import org.infinispan.client.hotrod.configuration.ClientIntelligence;
import org.infinispan.client.hotrod.configuration.NearCacheMode;
import org.infinispan.client.hotrod.exceptions.TransportException;
import org.infinispan.client.hotrod.impl.InvalidatedNearRemoteCache;
import org.infinispan.client.hotrod.test.HotRodClientTestingUtil;
import org.infinispan.client.hotrod.test.MultiHotRodServersTest;
import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.server.hotrod.HotRodServer;
import org.testng.annotations.Test;

/**
 * When AUTO degrades a cache to BASIC its near cache can no longer use primary owner listeners, so it has to move to
 * a cluster wide listener and must not keep serving entries that the new listener never saw invalidated
 * (ISPN-18126).
 */
@Test(groups = "functional", testName = "client.hotrod.near.AutoNearCacheDegradationTest")
public class AutoNearCacheDegradationTest extends MultiHotRodServersTest {

   @Override
   protected void createCacheManagers() throws Throwable {
      createHotRodServersWithoutClients(2,
            hotRodCacheConfiguration(getDefaultClusteredCacheConfig(CacheMode.DIST_SYNC, false)));
   }

   private InvalidatedNearRemoteCache<Integer, String> autoNearCache() {
      org.infinispan.client.hotrod.configuration.ConfigurationBuilder builder =
            HotRodClientTestingUtil.newRemoteConfigurationBuilder();
      for (HotRodServer server : servers) {
         builder.addServer().host(server.getHost()).port(server.getPort());
      }
      builder.clientIntelligence(ClientIntelligence.AUTO);
      builder.remoteCache("").nearCacheMode(NearCacheMode.INVALIDATED).nearCacheMaxEntries(100);
      RemoteCacheManager client = new RemoteCacheManager(builder.build());
      clients.add(client);
      return (InvalidatedNearRemoteCache<Integer, String>) client.<Integer, String>getCache();
   }

   public void testDegradationMovesNearCacheOffPrimaryListeners() {
      InvalidatedNearRemoteCache<Integer, String> cache = autoNearCache();
      cache.put(1, "value");
      assertThat(cache.get(1)).isEqualTo("value");
      assertThat(cache.hasActivePrimaryListeners())
            .as("AUTO should start on primary near-cache listeners")
            .isTrue();

      // A second client keeps working after the first endpoint goes away, so the entry can still be updated.
      RemoteCacheManager writer = new RemoteCacheManager(
            createHotRodClientConfigurationBuilder(server(1)).build());
      clients.add(writer);
      RemoteCache<Integer, String> writerCache = writer.getCache();

      // Stop only the Hot Rod endpoint, which is what an advertised address the client cannot reach looks like.
      // Killing the whole node would change the cluster view, and a topology without the node can reach the client
      // before any connection to it fails, in which case AUTO rightly has nothing to degrade from.
      server(0).stop();

      // Keep the client talking to the cluster while waiting: the fallback is driven by a failed connection
      // attempt, so an idle client can take a reconnect back-off to notice that the endpoint is gone.
      eventually("the cache should have degraded to BASIC", () -> {
         try {
            cache.get(1);
         } catch (TransportException ignored) {
            // expected while the stopped endpoint is still being tried
         }
         return cache.getDispatcher().getClientIntelligence(cache.getName()) == ClientIntelligence.BASIC;
      }, 30, TimeUnit.SECONDS);
      // The other configured server is still reachable, so degrading opens no new connection and no codec is
      // negotiated: only the degradation itself can move the near cache off its primary listeners.
      eventually("the near cache should leave primary listener mode once degraded",
            () -> !cache.hasActivePrimaryListeners());

      // The replacement listener must invalidate, so the degraded client must not keep serving the old value.
      writerCache.put(1, "updated");
      eventually("a degraded near cache must not serve a stale entry",
            () -> "updated".equals(cache.get(1)));
   }
}
