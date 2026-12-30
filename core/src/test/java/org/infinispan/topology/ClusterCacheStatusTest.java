package org.infinispan.topology;

import static java.util.Collections.singletonList;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.IntStream;

import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.distribution.ch.ConsistentHash;
import org.infinispan.distribution.ch.impl.ConsistentHashFactory;
import org.infinispan.distribution.ch.impl.DefaultConsistentHashFactory;
import org.infinispan.distribution.ch.impl.ReplicatedConsistentHashFactory;
import org.infinispan.globalstate.ScopedPersistentState;
import org.infinispan.globalstate.impl.ScopedPersistentStateImpl;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.partitionhandling.AvailabilityMode;
import org.infinispan.partitionhandling.impl.PreferAvailabilityStrategy;
import org.infinispan.partitionhandling.impl.PreferConsistencyStrategy;
import org.infinispan.remoting.transport.Address;
import org.infinispan.remoting.transport.Transport;
import org.infinispan.statetransfer.RebalanceType;
import org.infinispan.statetransfer.StateTransferTracker;
import org.infinispan.test.AbstractInfinispanTest;
import org.infinispan.util.logging.events.EventLogManager;
import org.infinispan.util.logging.events.TestingEventLogManager;
import org.mockito.Mockito;
import org.mockito.MockitoSession;
import org.mockito.quality.Strictness;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "unit", testName = "topology.ClusterCacheStatusTest")
public class ClusterCacheStatusTest extends AbstractInfinispanTest {
   private static final String CACHE_NAME = "test";
   private static final CacheJoinInfo JOIN_INFO =
      new CacheJoinInfo(DefaultConsistentHashFactory.getInstance(), 8, 2, 1000,
            CacheMode.DIST_SYNC, 1.0f, null, Optional.empty());
   private static final Address A = Address.random("A");
   private static final Address B = Address.random("B");
   private static final Address C = Address.random("C");

   private ClusterCacheStatus status;
   private ClusterTopologyManagerImpl topologyManager;
   private MockitoSession mockitoSession;
   private Transport transport;
   private EventLogManager eventLogManager;
   private PersistentUUIDManager persistentUUIDManager;
   private EmbeddedCacheManager cacheManager;
   private StateTransferTracker stateTransferTracker;

   @BeforeMethod(alwaysRun = true)
   public void setup() {
      mockitoSession = Mockito.mockitoSession().strictness(Strictness.STRICT_STUBS).startMocking();

      eventLogManager = new TestingEventLogManager();
      persistentUUIDManager = new PersistentUUIDManagerImpl();
      cacheManager = mock(EmbeddedCacheManager.class);
      topologyManager = mock(ClusterTopologyManagerImpl.class);
      transport = mock(Transport.class);
      stateTransferTracker = mock(StateTransferTracker.class);
      when(stateTransferTracker.forCache(any())).thenReturn(mock(StateTransferTracker.CacheStateTransferTracker.class));
      status = createCacheStatus(Optional.empty());
   }

   /**
    * Creates the coordinator's view of {@link #CACHE_NAME}, sharing the mocks created by {@link #setup()}.
    *
    * @param state the persistent state the coordinator restarts from, or empty for a cache starting without state.
    * @return a new {@link ClusterCacheStatus} in the initial status.
    */
   private ClusterCacheStatus createCacheStatus(Optional<ScopedPersistentState> state) {
      PreferAvailabilityStrategy availabilityStrategy =
         new PreferAvailabilityStrategy(eventLogManager, persistentUUIDManager);
      return new ClusterCacheStatus(cacheManager, null, CACHE_NAME, availabilityStrategy, RebalanceType.FOUR_PHASE,
                                    topologyManager, transport, stateTransferTracker, persistentUUIDManager, eventLogManager,
                                    state, false);
   }

   @AfterMethod(alwaysRun = true)
   public void teardown() {
      mockitoSession.finishMocking();
   }

   @Test
   public void testQueueRebalanceSingleNode() throws Exception {
      when(topologyManager.isRebalancingEnabled()).thenReturn(true);

      status.doJoin(A, makeJoinInfo(A));
      verifyStableTopologyUpdate();

      status.doJoin(B, makeJoinInfo(B));
      verifyRebalanceStart();
      completeRebalance(status);
      verifyStableTopologyUpdate();

      status.doJoin(C, makeJoinInfo(C));
      verifyRebalanceStart();
      completeRebalance(status);
      verifyStableTopologyUpdate();

      when(transport.getMembers()).thenReturn(singletonList(C));
      when(transport.getViewId()).thenReturn(1);
      status.doHandleClusterView(1);

      TestClusterCacheStatus cache = TestClusterCacheStatus.start(JOIN_INFO, C);
      cache.incrementIds(9, 2);
      cache.incrementStableIds(9, 2);
      assertEquals(cache.topology(), status.getCurrentTopology());
      assertEquals(cache.stableTopology(), status.getStableTopology());
      verifyTopologyUpdate();
      verifyStableTopologyUpdate();

      verifyNoMoreInteractions(topologyManager);
   }

   /**
    * An outsider must not join while the members restored from persistent state have not yet confirmed the
    * stable topology. The coordinator rejects it with an empty response, and the joiner is responsible for retrying.
    * Once every member confirms, the retried join is accepted and starts a rebalance.
    */
   @DataProvider(name = "recoveryJoiners")
   public Object[][] recoveryJoiners() {
      return new Object[][] {
            {CacheMode.DIST_SYNC, "none"}, {CacheMode.REPL_SYNC, "none"},
            {CacheMode.DIST_SYNC, "matching"}, {CacheMode.REPL_SYNC, "matching"},
            {CacheMode.DIST_SYNC, "different"}, {CacheMode.REPL_SYNC, "different"},
      };
   }

   @Test(dataProvider = "recoveryJoiners")
   public void testOutsiderRetriesAfterStableTopologyConfirmation(CacheMode cacheMode, String savedState) throws Exception {
      ConsistentHashFactory<?> factory = cacheMode.isDistributed()
            ? DefaultConsistentHashFactory.getInstance()
            : ReplicatedConsistentHashFactory.getInstance();

      // A and B were the members before the shutdown, so their CH is in the persistent state.
      ScopedPersistentStateImpl state = new ScopedPersistentStateImpl(CACHE_NAME);
      ConsistentHash ch = factory.create(2, 8, List.of(A, B), Map.of(A, 1.0f, B, 1.0f));
      ch.toScopedState(state, a -> makeJoinInfo(a).getPersistentUUID());
      status = createCacheStatus(Optional.of(state));
      Optional<Integer> checksum = switch (savedState) {
         case "matching" -> Optional.of(state.getChecksum());
         case "different" -> Optional.of(state.getChecksum() + 1);
         default -> Optional.empty();
      };
      CacheJoinInfo outsider = new CacheJoinInfo(factory, 8, 2, 1000, cacheMode, 1.0f,
            makeJoinInfo(C).getPersistentUUID(), checksum);
      if ("different".equals(savedState)) {
         assertThrows(CacheJoinException.class, () -> status.doJoin(C, outsider));
         assertFalse(status.getExpectedMembers().contains(C));
         // Rejection must not prevent the legitimate members from recovering their topology.
         for (Address member : List.of(A, B)) {
            status.doJoin(member, new CacheJoinInfo(factory, 8, 2, 1000, cacheMode, 1.0f,
                  makeJoinInfo(member).getPersistentUUID(), Optional.of(state.getChecksum())));
         }
         assertTrue(status.getCurrentTopology().wasTopologyRestoredFromState());
         return;
      }
      when(topologyManager.isRebalancingEnabled()).thenReturn(true);
      assertTrue(status.doJoin(C, outsider).isEmpty());
      assertFalse(status.getExpectedMembers().contains(C));

      for (Address member : List.of(A, B)) {
         status.doJoin(member, new CacheJoinInfo(factory, 8, 2, 1000, cacheMode, 1.0f,
               makeJoinInfo(member).getPersistentUUID(), Optional.of(state.getChecksum())));
      }
      CacheTopology restoredTopology = status.getCurrentTopology();
      assertTrue(restoredTopology.wasTopologyRestoredFromState());

      // C is outside the saved topology, regardless of whether it carries a state checksum.
      assertTrue(status.doJoin(C, outsider).isEmpty());
      assertFalse(status.getExpectedMembers().contains(C));
      assertEquals(restoredTopology, status.getCurrentTopology());

      // B has not confirmed yet, so the recovery is still in progress and C is rejected again.
      status.stableTopologyInstallConfirmation(
            new StableTopologyConfirmationCollector.StableTopologyConfirmationResult(Set.of(B)));
      assertTrue(status.doJoin(C, outsider).isEmpty());
      assertFalse(status.getExpectedMembers().contains(C));
      assertEquals(restoredTopology, status.getCurrentTopology());

      // Every member confirmed. C retries with its original join information.
      status.stableTopologyInstallConfirmation(
            new StableTopologyConfirmationCollector.StableTopologyConfirmationResult(Set.of()));
      assertFalse(status.getStableTopology().wasTopologyRestoredFromState());
      assertFalse(status.doJoin(C, outsider).isEmpty());

      assertEquals(CacheTopology.Phase.READ_OLD_WRITE_ALL, status.getCurrentTopology().getPhase());
      assertEquals(List.of(A, B, C), status.getCurrentTopology().getPendingCH().getMembers());
      verifyRebalanceStart();
      completeRebalance(status);
      assertEquals(List.of(A, B, C), status.getCurrentTopology().getCurrentCH().getMembers());
   }

   @DataProvider(name = "queuedJoiners")
   public Object[][] queuedJoiners() {
      return new Object[][] {
            {false, 0, false}, {false, 1, false}, {false, 2, true},
            {true, 0, false}, {true, 1, false}, {true, 2, true},
      };
   }

   @Test(dataProvider = "queuedJoiners")
   public void testQueuedRebalanceAfterJoinerLeaves(boolean preferConsistency, int departedJoiners,
                                                   boolean survivingJoiner) throws Exception {
      if (preferConsistency) {
         status = new ClusterCacheStatus(cacheManager, null, CACHE_NAME,
               new PreferConsistencyStrategy(eventLogManager, persistentUUIDManager), RebalanceType.FOUR_PHASE,
               topologyManager, transport, stateTransferTracker, persistentUUIDManager, eventLogManager,
               Optional.empty(), false);
      }
      List<Address> members = new ArrayList<>(List.of(A, B, C));
      when(topologyManager.isRebalancingEnabled()).thenReturn(true);
      when(transport.getMembers()).thenAnswer(invocation -> List.copyOf(members));
      when(transport.getViewId()).thenReturn(1);
      status.doJoin(A, makeJoinInfo(A));
      status.doJoin(B, makeJoinInfo(B));
      completeRebalance(status);
      status.doJoin(C, makeJoinInfo(C));
      completeRebalance(status);
      status.setRebalanceEnabled(false);

      members.remove(C);
      status.doHandleClusterView(1);
      assertTrue(IntStream.range(0, JOIN_INFO.getNumSegments())
            .anyMatch(segment -> status.getCurrentTopology().getCurrentCH().locateOwnersForSegment(segment).size() == 1));

      List<Address> leavers = new ArrayList<>();
      for (int i = 0; i < departedJoiners; i++) {
         Address joiner = Address.random("J" + i);
         members.add(joiner);
         leavers.add(joiner);
         status.doJoin(joiner, makeJoinInfo(joiner));
      }
      if (survivingJoiner) {
         Address survivor = Address.random("survivor");
         members.add(survivor);
         status.doJoin(survivor, makeJoinInfo(survivor));
      }
      members.removeAll(leavers);
      status.doHandleClusterView(1);
      assertEquals(members, status.getExpectedMembers());
      assertEquals(List.of(A, B), status.getCurrentTopology().getMembers());
      assertEquals(RebalancingStatus.SUSPENDED, status.getRebalancingStatus());

      status.setRebalanceEnabled(true);
      assertEquals(CacheTopology.Phase.READ_OLD_WRITE_ALL, status.getCurrentTopology().getPhase());
      assertEquals(members, status.getCurrentTopology().getPendingCH().getMembers());
      completeRebalance(status);
      assertEquals(RebalancingStatus.COMPLETE, status.getRebalancingStatus());
      assertEquals(status.getCurrentTopology(), status.getStableTopology());
      ConsistentHash ch = status.getCurrentTopology().getCurrentCH();
      assertEquals(members, ch.getMembers());
      for (int segment = 0; segment < ch.getNumSegments(); segment++) {
         assertEquals(2, ch.locateOwnersForSegment(segment).size());
         assertTrue(members.containsAll(ch.locateOwnersForSegment(segment)));
      }
   }

   public void testQueuedRebalanceDoesNotRemoveDegradedTopologyMembers() throws Exception {
      status = new ClusterCacheStatus(cacheManager, null, CACHE_NAME,
            new PreferConsistencyStrategy(eventLogManager, persistentUUIDManager), RebalanceType.FOUR_PHASE,
            topologyManager, transport, stateTransferTracker, persistentUUIDManager, eventLogManager,
            Optional.empty(), false);
      when(topologyManager.isRebalancingEnabled()).thenReturn(true);
      status.doJoin(A, makeJoinInfo(A));
      status.doJoin(B, makeJoinInfo(B));
      completeRebalance(status);
      status.doJoin(C, makeJoinInfo(C));
      completeRebalance(status);
      status.setRebalanceEnabled(false);
      Address joiner = Address.random("J");
      status.doJoin(joiner, makeJoinInfo(joiner));

      // A loses the majority, including topology members and a queued joiner.
      when(transport.getMembers()).thenReturn(List.of(A));
      when(transport.getViewId()).thenReturn(1);
      status.doHandleClusterView(1);
      CacheTopology degradedTopology = status.getCurrentTopology();
      assertEquals(AvailabilityMode.DEGRADED_MODE, status.getAvailabilityMode());
      status.setRebalanceEnabled(true);
      assertEquals(degradedTopology, status.getCurrentTopology());
      assertEquals(CacheTopology.Phase.NO_REBALANCE, status.getCurrentTopology().getPhase());
      assertEquals(AvailabilityMode.DEGRADED_MODE, status.getAvailabilityMode());
   }

   @Test
   public void testManualDegradationDefersRepairAfterJoinerCrash() throws Exception {
      assertManualDegradationDefersRepair(true, false);
   }

   @Test
   public void testManualDegradationDefersRepairWithSurvivingJoiner() throws Exception {
      assertManualDegradationDefersRepair(true, true);
   }

   @Test
   public void testManualDegradationDefersRepairWithoutJoinerCrash() throws Exception {
      assertManualDegradationDefersRepair(false, false);
   }

   private void assertManualDegradationDefersRepair(boolean crashJoiner, boolean survivingJoiner) throws Exception {
      status = new ClusterCacheStatus(cacheManager, null, CACHE_NAME,
            new PreferConsistencyStrategy(eventLogManager, persistentUUIDManager), RebalanceType.FOUR_PHASE,
            topologyManager, transport, stateTransferTracker, persistentUUIDManager, eventLogManager,
            Optional.empty(), false);
      when(topologyManager.isRebalancingEnabled()).thenReturn(true);
      status.doJoin(A, makeJoinInfo(A));
      status.doJoin(B, makeJoinInfo(B));
      completeRebalance(status);
      status.doJoin(C, makeJoinInfo(C));
      completeRebalance(status);
      status.setRebalanceEnabled(false);

      List<Address> survivors = new ArrayList<>(List.of(A, B));
      when(transport.getMembers()).thenReturn(survivors);
      when(transport.getViewId()).thenReturn(1);
      status.doHandleClusterView(1);
      if (crashJoiner) {
         Address joiner = Address.random("joiner");
         status.doJoin(joiner, makeJoinInfo(joiner));
         if (survivingJoiner) {
            Address survivor = Address.random("survivor");
            status.doJoin(survivor, makeJoinInfo(survivor));
            survivors.add(survivor);
         }
      }

      // The second view drops the crashed joiner, which never made it into the topology.
      status.doHandleClusterView(1);
      assertEquals(survivors, status.getExpectedMembers());
      // The repair is owed but not yet done, so at least one segment is still short of an owner.
      assertTrue(IntStream.range(0, JOIN_INFO.getNumSegments())
            .anyMatch(segment -> status.getCurrentTopology().getCurrentCH().locateOwnersForSegment(segment).size() < 2));

      // Forcing degraded mode installs a topology of its own, so capture it afterwards.
      status.forceAvailabilityMode(AvailabilityMode.DEGRADED_MODE);
      assertTrue(status.isManuallyDegraded());
      CacheTopology degradedTopology = status.getCurrentTopology();
      assertEquals(List.of(A, B), degradedTopology.getMembers());

      // Enabling rebalancing must not consume the queued repair while manually degraded.
      status.setRebalanceEnabled(true);
      assertEquals(AvailabilityMode.DEGRADED_MODE, status.getAvailabilityMode());
      assertEquals(CacheTopology.Phase.NO_REBALANCE, status.getCurrentTopology().getPhase());
      assertEquals(degradedTopology, status.getCurrentTopology());

      status.forceAvailabilityMode(AvailabilityMode.AVAILABLE);
      completeRebalance(status);
      assertEquals(RebalancingStatus.COMPLETE, status.getRebalancingStatus());
      ConsistentHash repaired = status.getCurrentTopology().getCurrentCH();
      assertEquals(survivors, repaired.getMembers());
      for (int segment = 0; segment < repaired.getNumSegments(); segment++) {
         assertEquals(2, repaired.locateOwnersForSegment(segment).size());
      }
   }

   private void verifyRebalanceStart() {
      verify(topologyManager).broadcastRebalanceStart(CACHE_NAME, status.getCurrentTopology(),
                                                      AvailabilityMode.AVAILABLE);
   }

   private void verifyStableTopologyUpdate() {
      verify(topologyManager).broadcastStableTopologyUpdate(CACHE_NAME, status.getStableTopology());
   }

   private void verifyTopologyUpdate() {
      verify(topologyManager).broadcastTopologyUpdate(CACHE_NAME, status.getCurrentTopology(),
                                                      AvailabilityMode.AVAILABLE);
   }

   private void completeRebalance(ClusterCacheStatus status) throws Exception {
      advanceRebalance(status, CacheTopology.Phase.READ_OLD_WRITE_ALL, CacheTopology.Phase.READ_ALL_WRITE_ALL,
                       CacheTopology.Phase.READ_NEW_WRITE_ALL, CacheTopology.Phase.NO_REBALANCE);
   }

   private void advanceRebalance(ClusterCacheStatus status, CacheTopology.Phase initialPhase,
                                 CacheTopology.Phase... phases) throws Exception {
      assertEquals(initialPhase, status.getCurrentTopology().getPhase());
      for (CacheTopology.Phase phase : phases) {
         confirmRebalancePhase(status, status.getCurrentTopology().getMembers());
         assertEquals(phase, status.getCurrentTopology().getPhase());
         verifyTopologyUpdate();
      }
   }

   private void confirmRebalancePhase(ClusterCacheStatus status, List<Address> members) throws Exception {
      int topologyId = status.getCurrentTopology().getTopologyId();
      for (Address a : members) {
         status.confirmRebalancePhase(a, topologyId);
      }
      assertEquals(topologyId + 1, status.getCurrentTopology().getTopologyId());
   }

   private CacheJoinInfo makeJoinInfo(Address a) {
      var persistentUUID = new UUID(a.hashCode(), a.hashCode());
      return new CacheJoinInfo(JOIN_INFO.getConsistentHashFactory(), JOIN_INFO.getNumSegments(), JOIN_INFO.getNumOwners(),
            JOIN_INFO.getTimeout(), JOIN_INFO.getCacheMode(), JOIN_INFO.getCapacityFactor(),
            persistentUUID, Optional.empty());
   }
}
