package org.infinispan.topology;

import static org.infinispan.test.TestingUtil.extractGlobalComponent;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.infinispan.Cache;
import org.infinispan.commands.topology.CacheJoinCommand;
import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.partitionhandling.AvailabilityMode;
import org.infinispan.remoting.transport.Address;
import org.infinispan.remoting.transport.Transport;
import org.infinispan.test.MultipleCacheManagersTest;
import org.infinispan.test.TestingUtil;
import org.infinispan.test.fwk.TransportFlags;
import org.infinispan.util.ControlledTransport;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("functional")
public class JoinAfterAllMembersLeftTest extends MultipleCacheManagersTest {
   private static final String CACHE = "test";

   @Override
   protected void createCacheManagers() {
      ConfigurationBuilder cb = new ConfigurationBuilder();
      cb.clustering().cacheMode(CacheMode.DIST_SYNC).hash().numSegments(4).numOwners(2);
      cb.clustering().stateTransfer().awaitInitialTransfer(false);
      for (int i = 0; i < 4; i++) {
         // Install the view explicitly, so failure detection cannot overtake the cache leave.
         addClusterEnabledCacheManager(new TransportFlags()).defineConfiguration(CACHE, cb.build());
      }
      TestingUtil.blockUntilViewsReceived(30_000, cacheManagers.toArray(new EmbeddedCacheManager[0]));
   }

   @Test
   public void testJoinWhileAllMembersLeave() throws Exception {
      EmbeddedCacheManager n1 = manager(0);
      EmbeddedCacheManager n2 = manager(1);
      EmbeddedCacheManager n3 = manager(2);
      EmbeddedCacheManager n4 = manager(3);
      TestingUtil.waitForNoRebalance(n1.getCache(CACHE), n2.getCache(CACHE));
      ClusterTopologyManager coordinator = extractGlobalComponent(n1, ClusterTopologyManager.class);
      Map<String, ClusterCacheStatus> cacheStatusMap = TestingUtil.extractField(coordinator, "cacheStatusMap");
      ClusterCacheStatus status = cacheStatusMap.get(CACHE);

      // Keep the join pending while the old owners disappear.
      ControlledTransport n3Transport = ControlledTransport.replace(n3);
      Future<Cache<Object, Object>> n3Start = fork(() -> n3.getCache(CACHE));
      ControlledTransport.BlockedRequest<CacheJoinCommand> join = n3Transport.expectCommand(CacheJoinCommand.class);
      n3Transport.stopBlocking();

      Address departed = n2.getAddress();
      TestingUtil.crashCacheManagers(n2);
      cacheManagers.remove(n2);
      n1.getCache(CACHE).stop();
      CacheTopology leaveTopology = status.getCurrentTopology();
      assertEquals(List.of(departed), leaveTopology.getMembers());
      int leaveViewId = extractGlobalComponent(n1, Transport.class).getViewId();
      TestingUtil.installNewView(n1, n3, n4);
      eventually(() -> status.getCurrentTopology() == null);

      join.send().receiveAllAsync();
      Cache<Object, Object> n3Cache = n3Start.get(60, TimeUnit.SECONDS);
      CacheTopology joinTopology = status.getCurrentTopology();
      assertTrue(joinTopology.getTopologyId() > leaveTopology.getTopologyId());

      // Explicitly deliver an old broadcast after the join response, regardless of network ordering.
      LocalTopologyManager local = extractGlobalComponent(n3, LocalTopologyManager.class);
      local.handleTopologyUpdate(CACHE, leaveTopology, AvailabilityMode.AVAILABLE, leaveViewId, n1.getAddress())
            .toCompletableFuture().get(10, TimeUnit.SECONDS);
      assertEquals(List.of(n3.getAddress()), local.getCacheTopology(CACHE).getMembers());
      n3Cache.put("key", "value");
      assertEquals("value", n3Cache.get("key"));

      Cache<Object, Object> n4Cache = n4.getCache(CACHE);
      TestingUtil.waitForNoRebalance(n3Cache, n4Cache);
      assertEquals("value", n4Cache.get("key"));
      n4Cache.put("another-key", "another-value");
      assertEquals("another-value", n3Cache.get("another-key"));
   }
}
