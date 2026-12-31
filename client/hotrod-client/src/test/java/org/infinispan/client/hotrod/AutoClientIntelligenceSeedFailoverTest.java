package org.infinispan.client.hotrod;

import static org.assertj.core.api.Assertions.assertThat;
import static org.infinispan.server.hotrod.test.HotRodTestingUtil.hotRodCacheConfiguration;

import java.net.InetSocketAddress;

import org.infinispan.client.hotrod.configuration.ClientIntelligence;
import org.infinispan.client.hotrod.exceptions.TransportException;
import org.infinispan.client.hotrod.impl.transport.netty.OperationDispatcher;
import org.infinispan.client.hotrod.test.MultiHotRodServersTest;
import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.server.hotrod.HotRodServer;
import org.testng.annotations.Test;

/**
 * Degrading from AUTO to BASIC must not strand the client on a dead address: when the only configured server is the
 * one that died, the reachable members discovered from the topology have to survive the fallback (ISPN-18126).
 */
@Test(groups = "functional", testName = "client.hotrod.AutoClientIntelligenceSeedFailoverTest")
public class AutoClientIntelligenceSeedFailoverTest extends MultiHotRodServersTest {

   @Override
   protected void createCacheManagers() throws Throwable {
      createHotRodServersWithoutClients(2,
            hotRodCacheConfiguration(getDefaultClusteredCacheConfig(CacheMode.REPL_SYNC, false)));
   }

   public void testAutoKeepsReachableMemberWhenOnlySeedStops() {
      HotRodServer seed = server(0);
      HotRodServer survivor = server(1);
      InetSocketAddress discovered = InetSocketAddress.createUnresolved(survivor.getHost(), survivor.getPort());

      RemoteCacheManager client = new RemoteCacheManager(createHotRodClientConfigurationBuilder(seed)
            .clientIntelligence(ClientIntelligence.AUTO).build());
      clients.add(client);
      RemoteCache<String, String> cache = client.getCache();
      cache.put("key", "value");

      OperationDispatcher dispatcher = client.getOperationDispatcher();
      eventually(() -> dispatcher.getServers(cache.getName()).contains(discovered));

      // Stop only the seed's Hot Rod endpoint. The other endpoint and the replicated cache are still up.
      seed.stop();

      // The connection failure is handled asynchronously, so wait for the degradation rather than assuming it has
      // already happened by the time the next operation returns.
      eventually("the cache should have degraded to BASIC",
            () -> dispatcher.getClientIntelligence(cache.getName()) == ClientIntelligence.BASIC);

      assertThat(dispatcher.getServers(cache.getName()))
            .as("the reachable discovered endpoint must survive the fallback to BASIC")
            .contains(discovered);

      // An operation already in flight when the endpoint closed can still surface a transport error. What matters
      // is that the client recovers through the discovered endpoint instead of being stranded on the dead seed.
      eventually("AUTO should still route through the discovered endpoint", () -> {
         try {
            return "value".equals(cache.get("key"));
         } catch (TransportException e) {
            return false;
         }
      });
   }
}
