package org.infinispan.statetransfer;

import static org.infinispan.util.logging.Log.CLUSTER;

import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

import org.infinispan.commons.CacheException;
import org.infinispan.commons.internal.InternalCacheNames;
import org.infinispan.commons.util.IntSet;
import org.infinispan.commons.util.IntSets;
import org.infinispan.commons.util.concurrent.CompletableFutures;
import org.infinispan.commons.util.concurrent.CompletionStages;
import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.configuration.cache.Configuration;
import org.infinispan.configuration.cache.StoreConfiguration;
import org.infinispan.configuration.global.GlobalConfiguration;
import org.infinispan.configuration.internal.PrivateCacheConfiguration;
import org.infinispan.container.versioning.irac.IracVersionGenerator;
import org.infinispan.distribution.DistributionManager;
import org.infinispan.distribution.LocalizedCacheTopology;
import org.infinispan.distribution.ch.ConsistentHash;
import org.infinispan.distribution.ch.KeyPartitioner;
import org.infinispan.distribution.ch.impl.ConsistentHashFactory;
import org.infinispan.distribution.ch.impl.SyncConsistentHashFactory;
import org.infinispan.distribution.ch.impl.SyncReplicatedConsistentHashFactory;
import org.infinispan.distribution.ch.impl.TopologyAwareSyncConsistentHashFactory;
import org.infinispan.factories.KnownComponentNames;
import org.infinispan.factories.annotations.ComponentName;
import org.infinispan.factories.annotations.Inject;
import org.infinispan.factories.annotations.Start;
import org.infinispan.factories.annotations.Stop;
import org.infinispan.factories.scopes.Scope;
import org.infinispan.factories.scopes.Scopes;
import org.infinispan.globalstate.GlobalStateManager;
import org.infinispan.globalstate.ScopedPersistentState;
import org.infinispan.jmx.annotations.DataType;
import org.infinispan.jmx.annotations.MBean;
import org.infinispan.jmx.annotations.ManagedAttribute;
import org.infinispan.notifications.cachelistener.CacheNotifier;
import org.infinispan.notifications.cachelistener.annotation.SegmentsLost;
import org.infinispan.partitionhandling.AvailabilityMode;
import org.infinispan.partitionhandling.impl.PartitionHandlingManager;
import org.infinispan.persistence.manager.PersistenceManager;
import org.infinispan.persistence.manager.PreloadManager;
import org.infinispan.registry.InternalCacheRegistry;
import org.infinispan.remoting.inboundhandler.PerCacheInboundInvocationHandler;
import org.infinispan.remoting.rpc.RpcManager;
import org.infinispan.remoting.transport.Address;
import org.infinispan.topology.CacheJoinInfo;
import org.infinispan.topology.CacheTopology;
import org.infinispan.topology.CacheTopologyHandler;
import org.infinispan.topology.LocalTopologyManager;
import org.infinispan.util.logging.Log;
import org.infinispan.util.logging.LogFactory;
import org.infinispan.xsite.irac.IracManager;

/**
 * {@link StateTransferManager} implementation.
 *
 * @author anistor@redhat.com
 * @since 5.2
 */
@MBean(objectName = "StateTransferManager", description = "Component that handles state transfer")
@Scope(Scopes.NAMED_CACHE)
public class StateTransferManagerImpl implements StateTransferManager {

   private static final Log log = LogFactory.getLog(StateTransferManagerImpl.class);

   @ComponentName(KnownComponentNames.CACHE_NAME)
   @Inject protected String cacheName;
   @Inject StateConsumer stateConsumer;
   @Inject StateProvider stateProvider;
   @Inject PartitionHandlingManager partitionHandlingManager;
   @Inject DistributionManager distributionManager;
   @Inject CacheNotifier<?, ?> cacheNotifier;
   @Inject Configuration configuration;
   @Inject GlobalConfiguration globalConfiguration;
   @Inject RpcManager rpcManager;
   @Inject LocalTopologyManager localTopologyManager;
   @Inject KeyPartitioner keyPartitioner;
   @Inject GlobalStateManager globalStateManager;
   // Only join the cluster after preloading
   @Inject PreloadManager preloadManager;
   @Inject PersistenceManager persistenceManager;
   // Make sure we can handle incoming requests before joining
   @Inject PerCacheInboundInvocationHandler inboundInvocationHandler;
   @Inject IracManager iracManager;
   @Inject IracVersionGenerator iracVersionGenerator;
   @Inject StateTransferTracker stateTracker;
   @Inject InternalCacheRegistry internalCacheRegistry;

   private final CompletableFuture<Void> initialStateTransferComplete = new CompletableFuture<>();

   @Start
   @Override
   public void start() throws Exception {
      if (log.isTraceEnabled()) {
         log.tracef("Starting StateTransferManager of cache %s on node %s", cacheName, rpcManager.getAddress());
      }

      Optional<Integer> persistentStateChecksum;
      if (globalStateManager != null && !internalCacheRegistry.internalCacheHasFlag(cacheName, InternalCacheRegistry.Flag.EPHEMERAL)) {
         persistentStateChecksum = globalStateManager.readScopedState(cacheName).map(ScopedPersistentState::getChecksum);
      } else {
         persistentStateChecksum = Optional.empty();
      }

      float capacityFactor = globalConfiguration.isZeroCapacityNode() && !InternalCacheNames.GLOBAL_STATE_INTERNAL_CACHES.contains(cacheName) ?
            0.0f :
            configuration.clustering().hash().capacityFactor();

      CacheJoinInfo joinInfo = new CacheJoinInfo(pickConsistentHashFactory(globalConfiguration, configuration),
            configuration.clustering().hash().numSegments(),
            configuration.clustering().hash().numOwners(),
            configuration.clustering().stateTransfer().timeout(),
            configuration.clustering().cacheMode(),
            capacityFactor,
            localTopologyManager.getPersistentUUID(),
            persistentStateChecksum);

      CompletionStage<CacheTopology> stage = localTopologyManager.join(cacheName, joinInfo, new CacheTopologyHandler() {
         @Override
         public CompletionStage<Void> updateConsistentHash(CacheTopology cacheTopology) {
            return doTopologyUpdate(cacheTopology, false);
         }

         @Override
         public CompletionStage<Void> rebalance(CacheTopology cacheTopology) {
            return doTopologyUpdate(cacheTopology, true);
         }

         @Override
         public void onTopologyReceived(CacheTopology cacheTopology) {
            stateTracker.forCache(cacheName).cacheTopologyUpdated(cacheTopology);
         }
      }, partitionHandlingManager);

      CacheTopology initialTopology = CompletionStages.join(stage);
      if (log.isTraceEnabled()) {
         log.tracef("StateTransferManager of cache %s on node %s received initial topology %s", cacheName, rpcManager.getAddress(), initialTopology);
      }
   }

   /**
    * If no ConsistentHashFactory was explicitly configured, we choose a suitable one based on cache mode.
    */
   public static ConsistentHashFactory pickConsistentHashFactory(GlobalConfiguration globalConfiguration, Configuration configuration) {
      PrivateCacheConfiguration privateCacheConfiguration = configuration.module(PrivateCacheConfiguration.class);
      ConsistentHashFactory factory = privateCacheConfiguration != null ? privateCacheConfiguration.consistentHashFactory() : null;
      if (factory == null) {
         CacheMode cacheMode = configuration.clustering().cacheMode();
         if (cacheMode.isClustered()) {
            if (cacheMode.isDistributed()) {
               if (globalConfiguration.transport().hasTopologyInfo()) {
                  factory = TopologyAwareSyncConsistentHashFactory.getInstance();
               } else {
                  factory = SyncConsistentHashFactory.getInstance();
               }
            } else if (cacheMode.isReplicated() || cacheMode.isInvalidation()) {
               factory = SyncReplicatedConsistentHashFactory.getInstance();
            } else {
               throw new CacheException("Unexpected cache mode: " + cacheMode);
            }
         }
      }
      return factory;
   }

   private CompletionStage<Void> doTopologyUpdate(CacheTopology newCacheTopology, boolean isRebalance) {
      LocalizedCacheTopology oldCacheTopology = distributionManager.getCacheTopology();
      // Before the first real topology update the distribution manager returns a placeholder topology,
      // which must not be used to reason about ownership changes.
      boolean wasConnected = oldCacheTopology != null && oldCacheTopology.isConnected();

      int newTopologyId = newCacheTopology.getTopologyId();
      if (oldCacheTopology != null && oldCacheTopology.getTopologyId() > newTopologyId) {
         throw new IllegalStateException(
               "Old topology is higher: old=" + oldCacheTopology + ", new=" + newCacheTopology);
      }

      if (log.isTraceEnabled()) {
         log.tracef("Installing new cache topology %s on cache %s", newCacheTopology, cacheName);
      }

      // No need for extra synchronization here, since LocalTopologyManager already serializes topology updates.
      if (newCacheTopology.getMembers().contains(rpcManager.getAddress())) {
         if (!distributionManager.getCacheTopology().isConnected() ||
             !distributionManager.getCacheTopology().getMembersSet().contains(rpcManager.getAddress())) {
            if (log.isTraceEnabled())
               log.tracef("This is the first topology %d in which the local node is a member", newTopologyId);
            inboundInvocationHandler.setFirstTopologyAsMember(newTopologyId);
         }
      }

      int newRebalanceId = newCacheTopology.getRebalanceId();
      CacheTopology.Phase phase = newCacheTopology.getPhase();

      return cacheNotifier.notifyTopologyChanged(oldCacheTopology, newCacheTopology, newTopologyId, true)
            .thenCompose(
                  ignored -> updateProviderAndConsumer(isRebalance, newTopologyId, newCacheTopology, newRebalanceId, phase)
            ).thenCompose(
                  ignored -> cacheNotifier.notifyTopologyChanged(oldCacheTopology, newCacheTopology, newTopologyId, false)
            ).thenCompose(
                  ignored -> notifySegmentsLostIfNeeded(wasConnected ? oldCacheTopology : null, newCacheTopology)
            ).thenRun(() -> {
               completeInitialTransferIfNeeded(newCacheTopology, phase);
               partitionHandlingManager.onTopologyUpdate(newCacheTopology);
               iracVersionGenerator.onTopologyChange(newCacheTopology);
            }).whenComplete((ignored, throwable) -> {
               // IRAC checks the ownership of the pending keys using the installed topology.
               // It must run after the topology is installed, otherwise, a state response received from the previous primary
               // owner can be discarded because this node is not yet an owner of the segment.
               // It also runs if the update failed, as it did before it was moved after the update.
               iracManager.onTopologyUpdate(oldCacheTopology, newCacheTopology);
            });
   }

   /**
    * Raises a {@link org.infinispan.notifications.cachelistener.event.SegmentsLostEvent} if installing
    * {@code newCacheTopology} leaves some segments without a single owner still holding their data.
    * <p>
    * A failing listener is logged and swallowed here: the rest of the topology update has to run whatever the
    * listener does.
    */
   private CompletionStage<Void> notifySegmentsLostIfNeeded(CacheTopology oldCacheTopology, CacheTopology newCacheTopology) {
      int newTopologyId = newCacheTopology.getTopologyId();
      try {
         IntSet lostSegments = findLostSegments(oldCacheTopology, newCacheTopology);
         if (lostSegments == null)
            return CompletableFutures.completedNull();

         if (log.isTraceEnabled()) {
            log.tracef("Segments %s of cache %s lost all their owners in topology %d", lostSegments, cacheName,
                       newTopologyId);
         }
         return cacheNotifier.notifySegmentsLost(lostSegments, newTopologyId)
               .exceptionally(t -> {
                  CLUSTER.failedNotifyingSegmentsLost(cacheName, newTopologyId, t);
                  return null;
               });
      } catch (Throwable t) {
         CLUSTER.failedNotifyingSegmentsLost(cacheName, newTopologyId, t);
         return CompletableFutures.completedNull();
      }
   }

   /**
    * @return the segments that installing {@code newCacheTopology} leaves without a single owner still holding their
    * data, or {@code null} if there is none or if nothing would be notified anyway.
    * <p>
    * A segment is lost when none of the nodes that could read it in the old topology is still a member of the new
    * one. The read owners, rather than the write owners, are what matters: a rebalance only adds the new owners to
    * the read consistent hash in {@link CacheTopology.Phase#READ_ALL_WRITE_ALL}, once they have actually received
    * the segment. While the transfer is still running, in {@link CacheTopology.Phase#READ_OLD_WRITE_ALL}, the new
    * owners are only write owners: the cluster has no confirmation that any of them holds the whole segment until
    * the phase advances, so losing every read owner is reported as a loss. A receiver that has in fact finished the
    * transfer is reported too, which is deliberate, as a spurious invalidation is the safe direction to err in.
    * <p>
    * Membership is taken from the new consistent hash rather than from {@link CacheTopology#getActualMembers()} on
    * purpose: when the cache enters degraded mode the consistent hash is left untouched, because the data is only
    * unreachable and comes back once the partitions merge.
    * <p>
    * Nothing is lost when the cache has a shared store the new owners can read the entries back from. A shared store
    * can be neither passivating nor purged on startup, so its contents always outlive the nodes that wrote them.
    * Private stores do not help, as they go away with the node that owned them.
    */
   private IntSet findLostSegments(CacheTopology oldCacheTopology, CacheTopology newCacheTopology) {
      if (oldCacheTopology == null || !cacheNotifier.hasListener(SegmentsLost.class))
         return null;

      if (persistenceManager.hasStore(StateTransferManagerImpl::survivesOwnerLoss))
         return null;

      List<Address> newMembers = newCacheTopology.getMembers();
      // The local node is either leaving the cache or has not joined it yet, it is not in a position to report
      // a cluster-wide data loss.
      if (!newMembers.contains(rpcManager.getAddress()))
         return null;

      ConsistentHash oldReadCH = oldCacheTopology.getReadConsistentHash();
      int numSegments = oldReadCH.getNumSegments();
      IntSet lostSegments = null;
      for (int segment = 0; segment < numSegments; segment++) {
         if (Collections.disjoint(oldReadCH.locateOwnersForSegment(segment), newMembers)) {
            if (lostSegments == null) {
               lostSegments = IntSets.mutableEmptySet(numSegments);
            }
            lostSegments.set(segment);
         }
      }
      return lostSegments;
   }

   /**
    * @return {@code true} if the entries this store holds are still there once every owner of their segment has
    * left, which is only the case for a shared store the cache writes to and can read back.
    */
   private static boolean survivesOwnerLoss(StoreConfiguration store) {
      // A write-only store cannot hand the entries back to the new owners. A read-only store cannot be shared,
      // the configuration rejects that combination, so there is nothing else to rule out here.
      return store.shared() && !store.writeOnly();
   }

   private CompletionStage<?> updateProviderAndConsumer(boolean isRebalance, int newTopologyId, CacheTopology newCacheTopology,
                                                           int newRebalanceId, CacheTopology.Phase phase) {
      CompletionStage<CompletionStage<Void>> consumerUpdateFuture =
            stateConsumer.onTopologyUpdate(newCacheTopology, isRebalance);
      CompletionStage<Void> consumerTransferFuture = consumerUpdateFuture.thenCompose(Function.identity());
      CompletableFuture<Void> providerFuture = stateProvider.onTopologyUpdate(newCacheTopology, isRebalance);
      consumerTransferFuture.runAfterBoth(providerFuture, () -> {
         switch (phase) {
            case READ_OLD_WRITE_ALL:
            case READ_ALL_WRITE_ALL:
            case READ_NEW_WRITE_ALL:
               localTopologyManager.confirmRebalancePhase(cacheName, newTopologyId, newRebalanceId, null);
         }
      });
      // Block topology updates until the consumer finishes applying the topology update
      return consumerUpdateFuture;
   }

   private void completeInitialTransferIfNeeded(CacheTopology newCacheTopology, CacheTopology.Phase phase) {
      if (!initialStateTransferComplete.isDone()) {
         assert distributionManager.getCacheTopology().getTopologyId() == newCacheTopology.getTopologyId();
         boolean isJoined = phase == CacheTopology.Phase.NO_REBALANCE &&
                            newCacheTopology.getReadConsistentHash().getMembers().contains(rpcManager.getAddress());
         if (isJoined) {
            initialStateTransferComplete.complete(null);
            log.tracef("Initial state transfer complete for cache %s on node %s", cacheName, rpcManager.getAddress());
         }
      }
   }

   @Override
   public void waitForInitialStateTransferToComplete() {
      if (configuration.clustering().stateTransfer().awaitInitialTransfer()) {
         try {
            if (!localTopologyManager.isCacheRebalancingEnabled(cacheName) ||
                partitionHandlingManager.getAvailabilityMode() == AvailabilityMode.DEGRADED_MODE) {
               initialStateTransferComplete.complete(null);
            }
            if (log.isTraceEnabled())
               log.tracef("Waiting for initial state transfer to finish for cache %s on %s", cacheName,
                          rpcManager.getAddress());
            initialStateTransferComplete.get(configuration.clustering().stateTransfer().timeout(),
                                             TimeUnit.MILLISECONDS);
         } catch (TimeoutException e) {
            throw log.initialStateTransferTimeout(cacheName, rpcManager.getAddress(), stateConsumer.getSources());
         } catch (CacheException e) {
            throw e;
         } catch (Exception e) {
            throw new CacheException(e);
         }
      }
   }

   @Override
   public boolean stop(long timeout, TimeUnit unit) throws InterruptedException {
      // Replicated caches don't need to wait state transfer as all nodes have the full data set.
      boolean res = true;
      if (configuration.clustering().cacheMode().isDistributed() && timeout > 0) {
         CompletableFuture<Void> cf = stateTracker.forCache(cacheName).onStateTransferCompleted((ignore, t) -> {
            if (t != null)
               log.errorf(t, "Failed waiting state transfer to complete for %s", cacheName);

            return true;
         }).toCompletableFuture();

         res &= CompletableFutures.await(cf, timeout, unit);

         // If the converted timeout is too small, it gets to 0. This means the transport will wait until completed.
         // Instead, we set 1 and let the transport do the work. Very likely, timeout.
         long t = unit.toMillis(timeout);
         res &= localTopologyManager.leave(cacheName, t == 0 ? 1 : t, true);
      }

      return res;
   }

   @Stop
   protected void internalStop() {
      if (log.isTraceEnabled()) {
         log.tracef("Shutting down StateTransferManager of cache %s on node %s", cacheName, rpcManager.getAddress());
      }
      initialStateTransferComplete.complete(null);
      try {
         localTopologyManager.leave(cacheName, configuration.clustering().remoteTimeout(), false);
      } catch (InterruptedException e) {
         Thread.currentThread().interrupt();
      }
   }

   @ManagedAttribute(description = "If true, the node has successfully joined the grid and is considered to hold state.  If false, the join process is still in progress.", displayName = "Is join completed?", dataType = DataType.TRAIT)
   @Override
   public boolean isJoinComplete() {
      return initialStateTransferComplete.isDone();
   }

   @ManagedAttribute(description = "Retrieves the rebalancing status for this cache. Possible values are PENDING, SUSPENDED, IN_PROGRESS, COMPLETE", displayName = "Rebalancing progress", dataType = DataType.TRAIT)
   @Override
   public String getRebalancingStatus() throws Exception {
      return localTopologyManager.getRebalancingStatus(cacheName).toString();
   }

   @ManagedAttribute(description = "Checks whether the local node is receiving state from other nodes", displayName = "Is state transfer in progress?", dataType = DataType.TRAIT)
   @Override
   public boolean isStateTransferInProgress() {
      return stateConsumer.isStateTransferInProgress();
   }

   @ManagedAttribute(description = "The number of in-flight segments the local node requested from other nodes", displayName = "In-flight requested segments", dataType = DataType.MEASUREMENT)
   @Override
   public long getInflightSegmentTransferCount() {
      return stateConsumer.inflightRequestCount();
   }

   @ManagedAttribute(description = "The number of in-flight transactional segments the local node requested from other nodes", displayName = "In-flight requested transactional segments", dataType = DataType.MEASUREMENT)
   @Override
   public long getInflightTransactionalSegmentCount() {
      return stateConsumer.inflightTransactionSegmentCount();
   }

   @Override
   public StateConsumer getStateConsumer() {
      return stateConsumer;
   }

   @Override
   public StateProvider getStateProvider() {
      return stateProvider;
   }

   @Override
   public String toString() {
      return "StateTransferManagerImpl [" + cacheName + "@" + rpcManager.getAddress() + "]";
   }
}
