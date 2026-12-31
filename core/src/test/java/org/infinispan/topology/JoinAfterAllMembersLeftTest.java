package org.infinispan.topology;

import static org.assertj.core.api.Assertions.assertThat;
import static org.infinispan.test.TestingUtil.extractGlobalComponent;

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
import org.infinispan.test.fwk.CleanupAfterMethod;
import org.infinispan.test.fwk.TransportFlags;
import org.infinispan.util.ControlledTransport;
import org.testng.annotations.Test;

/**
 * A node that joins a cache while every other member of that cache leaves must keep the topology created for its
 * join, and must ignore the topology the coordinator broadcast just before the last member left.
 *
 * <p>
 * The two tests cover the two ways the coordinator can end up without a topology, because they are handled by
 * different code. An abrupt departure leaves the {@link ClusterCacheStatus} in place and only clears its topology,
 * while a graceful one removes the whole instance.
 * </p>
 *
 * @since 16.4
 */
@CleanupAfterMethod
@Test(testName = "topology.JoinAfterAllMembersLeftTest", groups = "functional")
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

   /**
    * The last member crashes, so the topology is cleared by the view change that follows.
    */
   public void testJoinWhileAllMembersCrash() throws Exception {
      EmbeddedCacheManager n1 = manager(0);
      EmbeddedCacheManager n2 = manager(1);
      EmbeddedCacheManager n3 = manager(2);
      EmbeddedCacheManager n4 = manager(3);
      TestingUtil.waitForNoRebalance(n1.getCache(CACHE), n2.getCache(CACHE));
      Map<String, ClusterCacheStatus> cacheStatusMap = cacheStatusMap(n1);
      ClusterCacheStatus status = cacheStatusMap.get(CACHE);

      BlockedJoin blockedJoin = blockJoin(n3);

      Address departed = n2.getAddress();
      TestingUtil.crashCacheManagers(n2);
      cacheManagers.remove(n2);
      n1.getCache(CACHE).stop();
      CacheTopology leaveTopology = status.getCurrentTopology();
      assertThat(leaveTopology.getMembers()).containsExactly(departed);

      // The view change is what clears the topology here. The status itself stays in the map.
      TestingUtil.installNewView(n1, n3, n4);
      eventually(() -> status.getCurrentTopology() == null);

      assertJoinerKeepsItsOwnTopology(blockedJoin, leaveTopology, cacheStatusMap, n1, n3, n4);
   }

   /**
    * The last members stop their cache, so the coordinator removes the whole cache status before the join is
    * handled. The replacement status must still not reuse a topology ID the removed one had already published.
    */
   public void testJoinWhileAllMembersLeaveGracefully() throws Exception {
      EmbeddedCacheManager n1 = manager(0);
      EmbeddedCacheManager n2 = manager(1);
      EmbeddedCacheManager n3 = manager(2);
      EmbeddedCacheManager n4 = manager(3);
      TestingUtil.waitForNoRebalance(n1.getCache(CACHE), n2.getCache(CACHE));
      Map<String, ClusterCacheStatus> cacheStatusMap = cacheStatusMap(n1);
      ClusterCacheStatus status = cacheStatusMap.get(CACHE);

      BlockedJoin blockedJoin = blockJoin(n3);

      // Both members leave gracefully, so the last one removes the cache status entirely.
      n1.getCache(CACHE).stop();
      CacheTopology leaveTopology = status.getCurrentTopology();
      assertThat(leaveTopology.getMembers()).containsExactly(n2.getAddress());
      n2.getCache(CACHE).stop();
      eventually(() -> !cacheStatusMap.containsKey(CACHE));

      assertJoinerKeepsItsOwnTopology(blockedJoin, leaveTopology, cacheStatusMap, n1, n3, n4);
   }

   /**
    * Releases the pending join and verifies that the joiner keeps the topology it was given, that the topology the
    * coordinator broadcast before the last member left cannot replace it, and that the cache still works.
    *
    * @param blockedJoin The join request held back while the other members left.
    * @param leaveTopology The last topology the coordinator published before it lost every member.
    */
   private void assertJoinerKeepsItsOwnTopology(BlockedJoin blockedJoin, CacheTopology leaveTopology,
                                                Map<String, ClusterCacheStatus> cacheStatusMap,
                                                EmbeddedCacheManager coordinator, EmbeddedCacheManager joiner,
                                                EmbeddedCacheManager lateJoiner) throws Exception {
      blockedJoin.request.send().receiveAllAsync();
      Cache<Object, Object> joinerCache = blockedJoin.start.get(60, TimeUnit.SECONDS);

      // The topology the joiner was given must be newer than everything the coordinator already sent out,
      // whether or not the status object that sent them still exists.
      CacheTopology joinTopology = cacheStatusMap.get(CACHE).getCurrentTopology();
      assertThat(joinTopology.getTopologyId()).isGreaterThan(leaveTopology.getTopologyId());

      // Deliver the old broadcast after the join response, regardless of network ordering. The joiner's current
      // view ID is used deliberately. LocalTopologyManagerImpl also drops updates sent in a view older than the
      // last status request it answered, and that check must not be what rejects this one, or the assertion
      // below would not say anything about topology IDs.
      LocalTopologyManager local = extractGlobalComponent(joiner, LocalTopologyManager.class);
      int currentViewId = extractGlobalComponent(joiner, Transport.class).getViewId();
      local.handleTopologyUpdate(CACHE, leaveTopology, AvailabilityMode.AVAILABLE, currentViewId,
                  coordinator.getAddress())
            .toCompletableFuture().get(10, TimeUnit.SECONDS);
      assertThat(local.getCacheTopology(CACHE).getMembers()).containsExactly(joiner.getAddress());

      joinerCache.put("key", "value");
      assertThat(joinerCache.get("key")).isEqualTo("value");

      // A later joiner must be able to rebalance with it.
      Cache<Object, Object> lateJoinerCache = lateJoiner.getCache(CACHE);
      TestingUtil.waitForNoRebalance(joinerCache, lateJoinerCache);
      assertThat(lateJoinerCache.get("key")).isEqualTo("value");
      lateJoinerCache.put("another-key", "another-value");
      assertThat(joinerCache.get("another-key")).isEqualTo("another-value");
   }

   /**
    * Starts the cache on {@code joiner} and holds its join request until the caller releases it.
    */
   private BlockedJoin blockJoin(EmbeddedCacheManager joiner) {
      ControlledTransport transport = ControlledTransport.replace(joiner);
      Future<Cache<Object, Object>> start = fork(() -> joiner.getCache(CACHE));
      ControlledTransport.BlockedRequest<CacheJoinCommand> request =
            transport.expectCommand(CacheJoinCommand.class);
      transport.stopBlocking();
      return new BlockedJoin(start, request);
   }

   private Map<String, ClusterCacheStatus> cacheStatusMap(EmbeddedCacheManager coordinator) {
      return TestingUtil.extractField(extractGlobalComponent(coordinator, ClusterTopologyManager.class),
            "cacheStatusMap");
   }

   private record BlockedJoin(Future<Cache<Object, Object>> start,
                              ControlledTransport.BlockedRequest<CacheJoinCommand> request) {
   }
}
