package org.infinispan.conflict.impl;

import static org.infinispan.test.TestingUtil.wrapInboundInvocationHandler;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

import org.infinispan.commands.conflict.GetBucketHashesCommand;
import org.infinispan.commands.remote.CacheRpcCommand;
import org.infinispan.commands.statetransfer.ConflictResolutionStartCommand;
import org.infinispan.remoting.inboundhandler.AbstractDelegatingHandler;
import org.infinispan.remoting.inboundhandler.DeliverOrder;
import org.infinispan.remoting.inboundhandler.PerCacheInboundInvocationHandler;
import org.infinispan.remoting.inboundhandler.Reply;
import org.infinispan.remoting.responses.CacheNotFoundResponse;
import org.infinispan.remoting.responses.SuccessfulResponse;
import org.infinispan.remoting.transport.Address;
import org.infinispan.test.TestingUtil;
import org.infinispan.topology.CacheTopology;
import org.testng.annotations.Test;

/**
 * Concurrent segment-fetch failures are reported as a {@code CompositeException}. A {@link
 * org.infinispan.remoting.transport.jgroups.SuspectException} combined into that exception must still be recognised by
 * {@link org.infinispan.topology.ClusterCacheStatus}, otherwise the attempt is completed instead of being retried once
 * the new view removes the crashed node.
 */
@Test(groups = "functional", testName = "conflict.impl.SegmentFetchFailureRetryTest")
public class SegmentFetchFailureRetryTest extends CrashedNodeDuringConflictResolutionTest {

   @Override
   protected void performMerge() throws Exception {
      CompletableFuture<Void> failureHandled = new CompletableFuture<>();
      observeConflictResolutionFailure(failureHandled);
      for (int i = 0; i < numMembersInCluster; i++) {
         boolean failSegmentFetches = i == 2;
         wrapInboundInvocationHandler(cache(i), handler -> new SegmentFetchHandler(handler, failSegmentFetches));
      }

      partition(0).merge(partition(1), false);
      // Let the coordinator handle the fetch failures before it learns that the node left.
      failureHandled.get(30, TimeUnit.SECONDS);
      TestingUtil.crashCacheManagers(manager(2));
      TestingUtil.waitForNoRebalance(cache(0), cache(1), cache(3));
      // The inherited assertions verify that the surviving replicas contain the resolved values.
   }

   private void observeConflictResolutionFailure(CompletableFuture<Void> failureHandled) {
      InternalConflictManager<?, ?> delegate = TestingUtil.extractComponent(cache(0), InternalConflictManager.class);
      InternalConflictManager<?, ?> manager = mock(InternalConflictManager.class, delegatesTo(delegate));
      doAnswer(invocation -> {
         CacheTopology topology = invocation.getArgument(0);
         Set<Address> preferredNodes = invocation.getArgument(1);
         CompletableFuture<Void> observed = new CompletableFuture<>() {
            @Override
            public CompletableFuture<Void> whenComplete(BiConsumer<? super Void, ? super Throwable> action) {
               return super.whenComplete((value, failure) -> {
                  action.accept(value, failure);
                  if (failure != null) {
                     failureHandled.complete(null);
                  }
               });
            }
         };
         CompletionStage<Void> attempt = delegate.resolveConflicts(topology, preferredNodes);
         attempt.whenComplete((value, failure) -> {
            if (failure == null) {
               observed.complete(value);
            } else {
               observed.completeExceptionally(failure);
            }
         });
         return observed;
      }).when(manager).resolveConflicts(any(), any());
      TestingUtil.replaceComponent(cache(0), InternalConflictManager.class, manager, true);
   }

   private static class SegmentFetchHandler extends AbstractDelegatingHandler {
      private final boolean failSegmentFetches;

      SegmentFetchHandler(PerCacheInboundInvocationHandler delegate, boolean failSegmentFetches) {
         super(delegate);
         this.failSegmentFetches = failSegmentFetches;
      }

      @Override
      public void handle(CacheRpcCommand command, Reply reply, DeliverOrder order) {
         if (command instanceof GetBucketHashesCommand) {
            reply.reply(SuccessfulResponse.SUCCESSFUL_EMPTY_RESPONSE);
         } else if (failSegmentFetches && command instanceof ConflictResolutionStartCommand) {
            reply.reply(CacheNotFoundResponse.INSTANCE);
         } else {
            delegate.handle(command, reply, order);
         }
      }
   }
}
