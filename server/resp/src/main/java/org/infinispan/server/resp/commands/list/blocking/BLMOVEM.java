package org.infinispan.server.resp.commands.list.blocking;

import java.util.ArrayDeque;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.stream.Stream;

import org.infinispan.AdvancedCache;
import org.infinispan.commons.util.Util;
import org.infinispan.encoding.DataConversion;
import org.infinispan.multimap.impl.EmbeddedMultimapListCache;
import org.infinispan.multimap.impl.ListBucket;
import org.infinispan.notifications.Listener;
import org.infinispan.notifications.cachelistener.annotation.CacheEntryCreated;
import org.infinispan.notifications.cachelistener.annotation.CacheEntryModified;
import org.infinispan.notifications.cachelistener.event.CacheEntryEvent;
import org.infinispan.server.resp.AclCategory;
import org.infinispan.server.resp.Resp3Handler;
import org.infinispan.server.resp.RespRequestHandler;
import org.infinispan.server.resp.commands.Resp3Command;
import org.infinispan.server.resp.commands.list.AbstractLMOVEM;
import org.infinispan.server.resp.filter.EventListenerConverter;
import org.infinispan.server.resp.filter.EventListenerKeysFilter;
import org.infinispan.server.resp.meta.ClientMetadata;
import org.infinispan.server.resp.serialization.ResponseWriter;
import org.infinispan.server.resp.tx.TransactionContext;

import io.netty.channel.ChannelHandlerContext;

/**
 * BLMOVEM
 *
 * @see <a href="https://redis.io/commands/blmovem/">BLMOVEM</a>
 * @since 16.3
 */
public class BLMOVEM extends AbstractLMOVEM implements Resp3Command {
   public BLMOVEM() {
      this(-6,
            AclCategory.WRITE.mask() | AclCategory.LIST.mask() | AclCategory.SLOW.mask() | AclCategory.BLOCKING.mask());
   }

   protected BLMOVEM(int arity, long aclMask) {
      super(arity, aclMask);
   }

   @Override
   public CompletionStage<RespRequestHandler> perform(Resp3Handler handler, ChannelHandlerContext ctx,
                                                      List<byte[]> arguments) {
      LmovemConfig config = parseArguments(handler, arguments, true);
      if (config == null) return handler.myStage();

      return handler.stageToReturn(moveOrBlock(handler, ctx, config), ctx, ResponseWriter.ARRAY_BULK_STRING_OR_NIL);
   }

   /**
    * Moves immediately if the source has elements, otherwise blocks until it does or the timeout expires.
    * Inside MULTI it never blocks.
    */
   protected CompletionStage<Collection<byte[]>> moveOrBlock(Resp3Handler handler, ChannelHandlerContext ctx,
                                                             LmovemConfig config) {
      EmbeddedMultimapListCache<byte[], byte[]> listMultimap = handler.getListMultimap();
      CompletionStage<Collection<byte[]>> moveStage = executeLmovem(getName(), listMultimap, config);

      if (TransactionContext.isInTransactionContext(ctx)) {
         return moveStage;
      }

      return moveStage.thenCompose(v -> {
         if (v != null && !v.isEmpty()) {
            return CompletableFuture.completedFuture(v);
         }
         return addSubscriber(config, handler, getName());
      });
   }

   private CompletableFuture<Collection<byte[]>> addSubscriber(LmovemConfig config, Resp3Handler handler, String command) {
      AdvancedCache<byte[], Object> cache = handler.typedCache(null);
      DataConversion vc = cache.getValueDataConversion();
      MoveListener listener = new MoveListener(handler, cache, config, command);
      EventListenerKeysFilter filter = new EventListenerKeysFilter(Stream.of(config.source()));
      long timeout = config.timeout();
      long deadline = AbstractBlockingPop.deadline(handler, timeout);

      CompletionStage<Void> addListenerStage = cache.addListenerAsync(listener, filter,
            new EventListenerConverter<Object, Object, byte[]>(vc));
      addListenerStage.whenComplete((ignore, t) -> {
         if (t != null) {
            listener.synchronizer.resultFuture.completeExceptionally(t);
            return;
         }
         if (timeout > 0) {
            long remaining = handler.respServer().getTimeService().remainingTime(deadline, TimeUnit.MILLISECONDS);
            if (remaining <= 0) {
               cache.removeListenerAsync(listener);
               listener.synchronizer.resultFuture.complete(null);
               return;
            }
            listener.startTimer(remaining);
         }
         listener.synchronizer.onListenerAdded();
      });

      ClientMetadata metadata = handler.respServer().metadataRepository().client();
      metadata.incrementBlockedClients();
      metadata.recordBlockedKeys(1);
      // Return the dependent future, so the metadata is updated before the reply is written to the client.
      return listener.getFuture().whenComplete((ignore, t) -> {
         metadata.decrementBlockedClients();
         metadata.recordBlockedKeys(-1);
      });
   }

   @Listener(clustered = true)
   public static class MoveListener {
      private final AdvancedCache<byte[], Object> cache;
      private volatile ScheduledFuture<?> scheduledTimer;
      private final Resp3Handler handler;
      private final MoveSynchronizer synchronizer;

      private MoveListener(Resp3Handler handler, AdvancedCache<byte[], Object> cache, LmovemConfig config, String command) {
         this.cache = cache;
         this.handler = handler;
         this.synchronizer = new MoveSynchronizer(handler.getListMultimap(), config, command);

         synchronizer.resultFuture.whenComplete((ignore_v, ignore_t) -> {
            deleteTimer();
            cache.removeListenerAsync(this);
         });
      }

      public CompletableFuture<Collection<byte[]>> getFuture() {
         return synchronizer.resultFuture;
      }

      private void startTimer(long timeout) {
         deleteTimer();
         scheduledTimer = (timeout > 0) ? handler.getScheduler().schedule(() -> {
            // No further attempts start after the timeout.
            cache.removeListenerAsync(this);
            synchronizer.onTimeout();
         }, timeout, TimeUnit.MILLISECONDS) : null;
      }

      private void deleteTimer() {
         if (scheduledTimer != null)
            scheduledTimer.cancel(true);
         scheduledTimer = null;
      }

      @CacheEntryCreated
      @CacheEntryModified
      public void onEvent(CacheEntryEvent<Object, Object> entryEvent) {
         try {
            if (entryEvent.getValue() instanceof ListBucket) {
               synchronizer.onEvent();
            }
         } catch (Exception ex) {
            synchronizer.resultFuture.completeExceptionally(ex);
         }
      }
   }

   private static class MoveSynchronizer {
      // Queued when the timeout expires and never removed, so it acts like a tombstone to avoid further attempts.
      private static final Object TIMEOUT = new Object();

      private final ArrayDeque<Object> eventQueue;
      final CompletableFuture<Collection<byte[]>> resultFuture;
      private final EmbeddedMultimapListCache<byte[], byte[]> multimapList;
      private final LmovemConfig config;
      private final String command;
      private final BiConsumer<? super Collection<byte[]>, ? super Throwable> whenCompleteConsumer;

      MoveSynchronizer(EmbeddedMultimapListCache<byte[], byte[]> multimapList, LmovemConfig config, String command) {
         this.eventQueue = new ArrayDeque<>();
         this.resultFuture = new CompletableFuture<>();
         this.multimapList = multimapList;
         this.config = config;
         this.command = command;
         this.whenCompleteConsumer = (v, t) -> {
            if (t != null) {
               // A *source* that is not a list completes with null, other failures complete exceptionally.
               resultFuture.completeExceptionally(Util.getRootCause(t));
            } else if (v != null && !v.isEmpty()) {
               resultFuture.complete(v);
            } else {
               Object next;
               synchronized (this) {
                  eventQueue.poll();
                  next = eventQueue.peek();
               }

               if (next == TIMEOUT) {
                  // The timeout expired during the polling attempt, which failed, otherwise it would have completed above.
                  // Now, we proceed with timing out the command.
                  resultFuture.complete(null);
               } else if (next != null) {
                  // Another event was received while performing the poll, try again.
                  tryMove();
               }
            }
         };
      }

      private void tryMove() {
         // While blocked and listening to the events, a source that is not a list keeps the client waiting.
         // The event handling will skip if the value is not a list.
         // However, there could happen a concurrent request replacing the entry type, so we need to handle that case.
         AbstractLMOVEM.executeLmovem(command, multimapList, config, false).whenComplete(whenCompleteConsumer);
      }

      void onListenerAdded() {
         boolean emptyQueue;
         synchronized (this) {
            emptyQueue = eventQueue.isEmpty();
            eventQueue.offer(this);
         }
         if (emptyQueue) {
            tryMove();
         }
      }

      void onEvent() {
         boolean emptyQueue;
         synchronized (this) {
            emptyQueue = eventQueue.isEmpty();
            eventQueue.offer(Boolean.TRUE);
         }
         if (emptyQueue) {
            tryMove();
         }
      }

      /**
       * Ends the wait for the command because its timeout expired.
       *
       * <p>
       * When no move attempt is in progress, the command completes with {@code null} before this method returns.
       * When an attempt is in progress, that attempt is the last one: once it finishes, the command completes with its
       * outcome, which is the moved elements, its failure, or {@code null} when it moved nothing. No attempt starts
       * after this method is called, whatever list events arrive later.
       * </p>
       *
       * <p>
       * This method is safe to call from any thread, concurrently with list events and with an attempt finishing. It must
       * be called at most once per command. When the command has already completed, it changes nothing that the caller
       * can observe.
       * </p>
       */
      void onTimeout() {
         boolean attemptRunning;
         synchronized (this) {
            // The current head of the queue is an attempt currently underway.
            Object running = eventQueue.peek();
            attemptRunning = running != null;

            // The listener has timed out, so no more attempts should be made after this.
            eventQueue.clear();
            if (attemptRunning)
               eventQueue.offer(running);
            eventQueue.offer(TIMEOUT);
         }
         // If there's no attempt running now, we complete the operation here.
         // If an attempt is still running, the callback will handle it after.
         if (!attemptRunning)
            resultFuture.complete(null);
      }
   }
}
