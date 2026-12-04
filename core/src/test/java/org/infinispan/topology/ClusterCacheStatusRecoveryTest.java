package org.infinispan.topology;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.distribution.ch.impl.ConsistentHashFactory;
import org.infinispan.distribution.ch.impl.DefaultConsistentHashFactory;
import org.infinispan.distribution.ch.impl.SyncReplicatedConsistentHashFactory;
import org.infinispan.globalstate.ScopedPersistentState;
import org.infinispan.globalstate.impl.ScopedPersistentStateImpl;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.partitionhandling.AvailabilityMode;
import org.infinispan.partitionhandling.impl.PreferAvailabilityStrategy;
import org.infinispan.remoting.transport.Address;
import org.infinispan.remoting.transport.Transport;
import org.infinispan.statetransfer.RebalanceType;
import org.infinispan.statetransfer.StateTransferTracker;
import org.infinispan.test.AbstractInfinispanTest;
import org.infinispan.topology.StableTopologyConfirmationCollector.StableTopologyConfirmationResult;
import org.infinispan.util.logging.events.EventLogManager;
import org.infinispan.util.logging.events.TestingEventLogManager;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "unit", testName = "topology.ClusterCacheStatusRecoveryTest")
public class ClusterCacheStatusRecoveryTest extends AbstractInfinispanTest {
   private static final String CACHE_NAME = "test";
   private static final Address A = Address.random("A");
   private static final Address B = Address.random("B");
   private static final Address C = Address.random("C");

   @DataProvider(name = "recovery")
   public Object[][] recovery() {
      return new Object[][] {
            {CacheMode.REPL_SYNC, false, false},
            {CacheMode.REPL_SYNC, false, true},
            {CacheMode.REPL_SYNC, true, false},
            {CacheMode.REPL_SYNC, true, true},
            {CacheMode.DIST_SYNC, false, false},
            {CacheMode.DIST_SYNC, false, true},
            {CacheMode.DIST_SYNC, true, false},
            {CacheMode.DIST_SYNC, true, true},
      };
   }

   @Test(dataProvider = "recovery")
   public void testJoinDuringRecovery(CacheMode mode, boolean disableRebalancing, boolean additionalJoiner) {
      ConsistentHashFactory<?> factory = mode.isReplicated() ? SyncReplicatedConsistentHashFactory.getInstance()
            : DefaultConsistentHashFactory.getInstance();
      ScopedPersistentState state = new ScopedPersistentStateImpl(CACHE_NAME);
      factory.create(2, 16, List.of(A), Map.of(A, 1f)).toScopedState(state, ClusterCacheStatusRecoveryTest::uuid);

      ClusterTopologyManagerImpl topologyManager = mock(ClusterTopologyManagerImpl.class);
      when(topologyManager.isRebalancingEnabled()).thenReturn(true);
      StateTransferTracker tracker = mock(StateTransferTracker.class);
      when(tracker.forCache(CACHE_NAME)).thenReturn(mock(StateTransferTracker.CacheStateTransferTracker.class));
      EventLogManager events = new TestingEventLogManager();
      PersistentUUIDManager uuids = new PersistentUUIDManagerImpl();
      ClusterCacheStatus status = new ClusterCacheStatus(mock(EmbeddedCacheManager.class), null, CACHE_NAME,
            new PreferAvailabilityStrategy(events, uuids), RebalanceType.FOUR_PHASE, topologyManager,
            mock(Transport.class), tracker, uuids, events, Optional.of(state), false);

      status.doJoin(A, joinInfo(A, factory, mode, state));
      CacheTopology restored = status.getCurrentTopology();
      assertTrue(restored.wasTopologyRestoredFromState());
      assertEquals(List.of(A), restored.getMembers());
      if (disableRebalancing) {
         status.setRebalanceEnabled(false);
      }

      // Admit a stateful joiner before the restored topology's confirmation reaches the coordinator.
      status.doJoin(B, joinInfo(B, factory, mode, state));
      status.stableTopologyInstallConfirmation(new StableTopologyConfirmationResult(Set.of(A)));
      if (additionalJoiner) {
         status.doJoin(C, joinInfo(C, factory, mode, state));
      }
      assertSame(restored, status.getCurrentTopology());
      verify(topologyManager, never()).broadcastRebalanceStart(eq(CACHE_NAME), any(), any());

      status.stableTopologyInstallConfirmation(new StableTopologyConfirmationResult(Set.of()));
      assertFalse(status.getStableTopology().wasTopologyRestoredFromState());
      if (disableRebalancing) {
         assertSame(restored, status.getCurrentTopology());
         verify(topologyManager, never()).broadcastRebalanceStart(eq(CACHE_NAME), any(), any());
         status.setRebalanceEnabled(true);
      }

      List<Address> members = additionalJoiner ? List.of(A, B, C) : List.of(A, B);
      assertEquals(CacheTopology.Phase.READ_OLD_WRITE_ALL, status.getCurrentTopology().getPhase());
      assertEquals(members, status.getCurrentTopology().getPendingCH().getMembers());
      verify(topologyManager).broadcastRebalanceStart(CACHE_NAME, status.getCurrentTopology(), AvailabilityMode.AVAILABLE);
      for (CacheTopology.Phase phase : List.of(CacheTopology.Phase.READ_ALL_WRITE_ALL,
            CacheTopology.Phase.READ_NEW_WRITE_ALL, CacheTopology.Phase.NO_REBALANCE)) {
         int topologyId = status.getCurrentTopology().getTopologyId();
         for (Address member : members) {
            status.confirmRebalancePhase(member, topologyId);
         }
         assertEquals(phase, status.getCurrentTopology().getPhase());
      }
      assertEquals(members, status.getCurrentTopology().getReadConsistentHash().getMembers());
   }

   private static CacheJoinInfo joinInfo(Address member, ConsistentHashFactory<?> factory, CacheMode mode,
                                        ScopedPersistentState state) {
      return new CacheJoinInfo(factory, 16, 2, 1000, mode, 1f, uuid(member), Optional.of(state.getChecksum()));
   }

   private static UUID uuid(Address member) {
      return new UUID(member.hashCode(), member.hashCode());
   }
}
