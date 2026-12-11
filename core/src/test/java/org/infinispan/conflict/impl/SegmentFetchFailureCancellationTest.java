package org.infinispan.conflict.impl;

import static org.infinispan.test.TestingUtil.wrapInboundInvocationHandler;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;

import org.infinispan.AdvancedCache;
import org.infinispan.commands.conflict.GetBucketHashesCommand;
import org.infinispan.commands.remote.CacheRpcCommand;
import org.infinispan.commands.statetransfer.ConflictResolutionStartCommand;
import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.partitionhandling.PartitionHandling;
import org.infinispan.remoting.inboundhandler.AbstractDelegatingHandler;
import org.infinispan.remoting.inboundhandler.DeliverOrder;
import org.infinispan.remoting.inboundhandler.PerCacheInboundInvocationHandler;
import org.infinispan.remoting.inboundhandler.Reply;
import org.infinispan.remoting.responses.CacheNotFoundResponse;
import org.infinispan.remoting.responses.SuccessfulResponse;
import org.infinispan.test.MultipleCacheManagersTest;
import org.infinispan.test.TestingUtil;
import org.infinispan.topology.CacheTopology;
import org.testng.annotations.Test;

import io.reactivex.rxjava3.functions.Consumer;
import io.reactivex.rxjava3.plugins.RxJavaPlugins;

/**
 * Cancelling an attempt while some segment fetches have already failed must not route those failures to RxJava's
 * global undeliverable handler: no subscriber remains to receive them, and reporting them globally is pure noise.
 * This is the cancellation counterpart of {@link ConcurrentSegmentFetchFailureTest}.
 */
@Test(groups = "functional", testName = "conflict.impl.SegmentFetchFailureCancellationTest")
public class SegmentFetchFailureCancellationTest extends MultipleCacheManagersTest {

   @Override
   protected void createCacheManagers() throws Throwable {
      ConfigurationBuilder builder = getDefaultClusteredCacheConfig(CacheMode.DIST_SYNC);
      builder.clustering().partitionHandling()
            .whenSplit(PartitionHandling.ALLOW_READ_WRITES)
            .mergePolicy((preferredEntry, otherEntries) -> preferredEntry);
      // Both nodes own every segment so that each one has exactly one remote replica (node 1) to fetch state from.
      builder.clustering().hash().numOwners(2);
      createClusteredCaches(2, builder);
   }

   public void testCancelWithPendingSegmentFailures() {
      for (int i = 0; i < 10; i++)
         cache(0).put("key-" + i, "value-" + i);

      AtomicInteger stateRequests = new AtomicInteger();
      wrapInboundInvocationHandler(cache(1), handler -> new FirstFailsRestStallHandler(handler, stateRequests));

      List<Throwable> undeliverable = Collections.synchronizedList(new ArrayList<>());
      Consumer<? super Throwable> previousHandler = RxJavaPlugins.getErrorHandler();
      RxJavaPlugins.setErrorHandler(undeliverable::add);
      try {
         AdvancedCache<Object, Object> cache = advancedCache(0);
         InternalConflictManager<Object, Object> cm = TestingUtil.extractComponent(cache, InternalConflictManager.class);
         CacheTopology topology = cache.getDistributionManager().getCacheTopology();

         CompletionStage<Void> stage = cm.resolveConflicts(topology, new HashSet<>(topology.getMembers()));

         // The first fetch fails while the others stall. The attempt keeps requesting segments afterwards (>= 5
         // requests proves the pipeline did not terminate on the first failure), so the failure is pending when the
         // attempt is cancelled below.
         eventually(() -> stateRequests.get() >= 5);
         Thread.sleep(500);

         cm.cancelConflictResolution();
         assertTrue(stage.toCompletableFuture().isDone(), "Cancelling must complete the returned stage");
         Thread.sleep(500);

         assertEquals(Collections.emptyList(), undeliverable,
               "Cancelling with pending segment failures must not report them to RxJava's global handler");
      } catch (InterruptedException e) {
         Thread.currentThread().interrupt();
         throw new AssertionError(e);
      } finally {
         RxJavaPlugins.setErrorHandler(previousHandler);
      }
   }

   /**
    * Reports no bucket hashes so that every segment falls back to a full fetch through
    * {@link StateReceiverImpl#getAllReplicasForSegment}, then fails the first state request and never answers the rest.
    */
   private static class FirstFailsRestStallHandler extends AbstractDelegatingHandler {
      final AtomicInteger stateRequests;

      FirstFailsRestStallHandler(PerCacheInboundInvocationHandler delegate, AtomicInteger stateRequests) {
         super(delegate);
         this.stateRequests = stateRequests;
      }

      @Override
      public void handle(CacheRpcCommand command, Reply reply, DeliverOrder order) {
         if (command instanceof GetBucketHashesCommand) {
            reply.reply(SuccessfulResponse.SUCCESSFUL_EMPTY_RESPONSE);
            return;
         }
         if (command instanceof ConflictResolutionStartCommand) {
            if (stateRequests.incrementAndGet() == 1) {
               reply.reply(CacheNotFoundResponse.INSTANCE);
            }
            return;
         }
         delegate.handle(command, reply, order);
      }
   }
}
