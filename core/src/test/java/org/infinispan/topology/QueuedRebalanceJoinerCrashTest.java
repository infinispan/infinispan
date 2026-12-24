package org.infinispan.topology;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.distribution.ch.ConsistentHash;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.remoting.transport.Address;
import org.infinispan.test.MultipleCacheManagersTest;
import org.infinispan.test.TestingUtil;
import org.testng.annotations.Test;

@Test(groups = "functional", testName = "topology.QueuedRebalanceJoinerCrashTest")
public class QueuedRebalanceJoinerCrashTest extends MultipleCacheManagersTest {
   private ConfigurationBuilder configuration;

   @Override
   protected void createCacheManagers() throws Throwable {
      configuration = getDefaultClusteredCacheConfig(CacheMode.DIST_SYNC, false);
      configuration.clustering().hash().numOwners(2).numSegments(16);
      configuration.clustering().stateTransfer().awaitInitialTransfer(false);
      createClusteredCaches(3, configuration);
   }

   public void testRepairAfterQueuedJoinerCrashes() throws Exception {
      for (int key = 0; key < 100; key++) {
         cache(0).put(key, "value-" + key);
      }
      ClusterTopologyManager topologyManager = TestingUtil.extractGlobalComponentRegistry(manager(0))
            .getClusterTopologyManager();
      String cacheName = cache(0).getName();
      topologyManager.setRebalancingEnabled(false).toCompletableFuture().get(10, TimeUnit.SECONDS);

      TestingUtil.crashCacheManagers(manager(2));
      TestingUtil.installNewView(manager(0), manager(1));
      TestingUtil.blockUntilViewsReceived(30000, false, manager(0), manager(1));
      List<Address> survivors = List.of(address(0), address(1));
      eventually(() -> topologyManager.currentJoiners(cacheName).equals(survivors));
      eventually(() -> currentCH(0).getMembers().equals(survivors));
      assertThat(IntStream.range(0, currentCH(0).getNumSegments())
            .anyMatch(segment -> currentCH(0).locateOwnersForSegment(segment).size() == 1)).isTrue();

      EmbeddedCacheManager joiner = addClusterEnabledCacheManager(configuration);
      joiner.getCache();
      eventually(() -> topologyManager.currentJoiners(cacheName).contains(joiner.getAddress()));
      assertThat(currentCH(0).getMembers()).containsExactlyElementsOf(survivors);
      TestingUtil.crashCacheManagers(joiner);
      TestingUtil.installNewView(manager(0), manager(1));
      TestingUtil.blockUntilViewsReceived(30000, false, manager(0), manager(1));
      eventually(() -> topologyManager.currentJoiners(cacheName).equals(survivors));

      topologyManager.setRebalancingEnabled(true).toCompletableFuture().get(10, TimeUnit.SECONDS);
      // A COMPLETE status alone does not prove the queued repair actually ran.
      eventually(() -> IntStream.range(0, currentCH(0).getNumSegments())
            .allMatch(segment -> currentCH(0).locateOwnersForSegment(segment).size() == 2));
      TestingUtil.waitForNoRebalance(cache(0), cache(1));
      eventually(() -> topologyManager.getRebalancingStatus(cacheName) == RebalancingStatus.COMPLETE);
      for (int node = 0; node < 2; node++) {
         ConsistentHash ch = currentCH(node);
         assertThat(ch.getMembers()).containsExactlyElementsOf(survivors);
         assertThat(cache(node).getAdvancedCache().getDistributionManager().getCacheTopology().getPhase())
               .isEqualTo(CacheTopology.Phase.NO_REBALANCE);
         for (int segment = 0; segment < ch.getNumSegments(); segment++) {
            assertThat(ch.locateOwnersForSegment(segment)).containsExactlyInAnyOrderElementsOf(survivors);
         }
         for (int key = 0; key < 100; key++) {
            assertThat(cache(node).getAdvancedCache().getDataContainer().peek(key).getValue()).isEqualTo("value-" + key);
         }
      }
   }

   private ConsistentHash currentCH(int node) {
      return cache(node).getAdvancedCache().getDistributionManager().getCacheTopology().getCurrentCH();
   }
}
