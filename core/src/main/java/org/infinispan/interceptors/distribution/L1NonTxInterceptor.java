package org.infinispan.interceptors.distribution;

import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import org.infinispan.commands.CommandsFactory;
import org.infinispan.commands.DataCommand;
import org.infinispan.commands.FlagAffectedCommand;
import org.infinispan.commands.VisitableCommand;
import org.infinispan.commands.functional.ReadWriteKeyCommand;
import org.infinispan.commands.functional.ReadWriteKeyValueCommand;
import org.infinispan.commands.functional.ReadWriteManyCommand;
import org.infinispan.commands.functional.ReadWriteManyEntriesCommand;
import org.infinispan.commands.functional.WriteOnlyKeyCommand;
import org.infinispan.commands.functional.WriteOnlyKeyValueCommand;
import org.infinispan.commands.functional.WriteOnlyManyCommand;
import org.infinispan.commands.functional.WriteOnlyManyEntriesCommand;
import org.infinispan.commands.read.AbstractDataCommand;
import org.infinispan.commands.read.GetCacheEntryCommand;
import org.infinispan.commands.read.GetKeyValueCommand;
import org.infinispan.commands.write.ComputeCommand;
import org.infinispan.commands.write.ComputeIfAbsentCommand;
import org.infinispan.commands.write.DataWriteCommand;
import org.infinispan.commands.write.InvalidateL1Command;
import org.infinispan.commands.write.PutKeyValueCommand;
import org.infinispan.commands.write.PutMapCommand;
import org.infinispan.commands.write.RemoveAllCommand;
import org.infinispan.commands.write.RemoveCommand;
import org.infinispan.commands.write.RemoveExpiredCommand;
import org.infinispan.commands.write.ReplaceCommand;
import org.infinispan.commands.write.WriteCommand;
import org.infinispan.commons.time.TimeService;
import org.infinispan.commons.util.EnumUtil;
import org.infinispan.commons.util.concurrent.AggregateCompletionStage;
import org.infinispan.commons.util.concurrent.CompletableFutures;
import org.infinispan.commons.util.concurrent.CompletionStages;
import org.infinispan.configuration.cache.ClusteringConfiguration;
import org.infinispan.container.entries.InternalCacheEntry;
import org.infinispan.container.impl.EntryFactory;
import org.infinispan.container.impl.InternalDataContainer;
import org.infinispan.context.InvocationContext;
import org.infinispan.context.impl.FlagBitSets;
import org.infinispan.distribution.L1Manager;
import org.infinispan.distribution.ch.KeyPartitioner;
import org.infinispan.factories.annotations.Inject;
import org.infinispan.factories.annotations.Start;
import org.infinispan.interceptors.impl.BaseRpcInterceptor;
import org.infinispan.interceptors.impl.MultiSubCommandInvoker;
import org.infinispan.interceptors.locking.ClusteringDependentLogic;
import org.infinispan.statetransfer.StateTransferLock;
import org.infinispan.util.concurrent.BlockingManager;
import org.infinispan.util.logging.Log;
import org.infinispan.util.logging.LogFactory;

/**
 * Interceptor that handles L1 logic for non-transactional caches.
 *
 * @author Mircea Markus
 * @author William Burns
 */
public class L1NonTxInterceptor extends BaseRpcInterceptor {

   private static final Log log = LogFactory.getLog(L1NonTxInterceptor.class);

   @Inject
   protected L1Manager l1Manager;
   @Inject
   protected ClusteringDependentLogic cdl;
   @Inject
   protected EntryFactory entryFactory;
   @Inject
   protected CommandsFactory commandsFactory;
   @Inject
   protected InternalDataContainer dataContainer;
   @Inject
   protected StateTransferLock stateTransferLock;
   @Inject
   protected KeyPartitioner keyPartitioner;
   @Inject
   protected BlockingManager blockingManager;
   @Inject
   protected TimeService timeService;

   private long l1Lifespan;
   private long replicationTimeout;

   /**
    * This map holds all the current write synchronizers registered for a given key.  This map is only added to when an
    * operation is invoked that would cause a remote get to occur (which is controlled by whether or not the
    * {@link L1NonTxInterceptor#skipL1Lookup(FlagAffectedCommand, Object)} method returns
    * true.  This map <b>MUST</b> have the value inserted removed in a finally block after the remote get is done to
    * prevent reference leaks.
    * <p>
    * Having a value in this map allows for other concurrent operations that require a remote get to not have to
    * actually perform a remote get as the first thread is doing this.  So in this case any subsequent operations
    * wanting the remote value can just call the
    * {@link L1WriteSynchronizer#get()} method or one of it's overridden
    * methods.  Note the way to tell if another thread is performing the remote get is to use the
    * {@link ConcurrentMap#putIfAbsent(Object, Object)} method and check if the return value is null or not.
    * <p>
    * Having a value in this map allows for a concurrent write or L1 invalidation to try to stop the synchronizer from
    * updating the L1 value by invoking it's
    * {@link L1WriteSynchronizer#trySkipL1Update()} method.  If this method
    * returns false, then the write or L1 invalidation <b>MUST</b> wait for the synchronizer to complete before
    * continuing to ensure it is able to remove the newly cached L1 value as it is now invalid.  This waiting should be
    * done by calling {@link L1WriteSynchronizer#get()} method or one of it's
    * overridden methods.  Failure to wait for the update to occur could cause a L1 data inconsistency as the
    * invalidation may not invalidate the new value.
    */
   private final ConcurrentMap<Object, L1WriteSynchronizer> concurrentWrites = new ConcurrentHashMap<>();

   @Start
   public void start() {
      l1Lifespan = cacheConfiguration.clustering().l1().lifespan();
      replicationTimeout = cacheConfiguration.clustering().remoteTimeout();
      cacheConfiguration.clustering()
            .attributes().attribute(ClusteringConfiguration.REMOTE_TIMEOUT)
            .addListener((a, ignored) -> {
               replicationTimeout = a.get().longValue();
            });
   }

   @Override
   public final Object visitGetKeyValueCommand(InvocationContext ctx, GetKeyValueCommand command)
         throws Throwable {
      return visitDataReadCommand(ctx, command, false);
   }

   @Override
   public final Object visitGetCacheEntryCommand(InvocationContext ctx, GetCacheEntryCommand command)
         throws Throwable {
      return visitDataReadCommand(ctx, command, true);
   }

   private Object visitDataReadCommand(InvocationContext ctx, AbstractDataCommand command,
                                       boolean isEntry) throws Throwable {
      // The entry wrapping interceptor runs before this one, so a value it found locally is already in the context
      // and nothing has to be retrieved from an owner. Registering an L1 synchronizer anyway would leave one that
      // no remote retrieval ever completes, and a concurrent read of the same key would then wait on it until the
      // replication timeout. A peek that found an expired L1 copy is the case that brings this out: it is the one
      // read that keeps such a copy, so skipL1Lookup reports the key as absent while the context already has it.
      if (ctx.isOriginLocal() && ctx.lookupEntry(command.getKey()) != null) {
         return invokeNext(ctx, command);
      }
      return performCommandWithL1WriteIfAble(ctx, command, isEntry, false, true);
   }

   protected Object performCommandWithL1WriteIfAble(InvocationContext ctx, DataCommand command,
                                                    boolean isEntry, boolean shouldAlwaysRunNextInterceptor, boolean registerL1) throws Throwable {
      if (ctx.isOriginLocal()) {
         Object key = command.getKey();
         // If the command isn't going to return a remote value - just pass it down the interceptor chain
         if (!skipL1Lookup(command, key)) {
            return performL1Lookup(ctx, command, shouldAlwaysRunNextInterceptor, key, isEntry);
         }
      } else {
         // If this is a remote command, and we found a value in our cache
         // we store it so that we can later invalidate it
         if (registerL1) {
            l1Manager.addRequestor(command.getKey(), ctx.getOrigin());
         }
      }
      return invokeNext(ctx, command);
   }

   private Object performL1Lookup(InvocationContext ctx, VisitableCommand command,
                                  boolean runInterceptorOnConflict, Object key, boolean isEntry) throws Throwable {
      // Most times the putIfAbsent will be successful, so not doing a get first
      L1WriteSynchronizer l1WriteSync = new L1WriteSynchronizer(dataContainer, l1Lifespan, stateTransferLock,
            cdl, timeService);
      L1WriteSynchronizer presentSync = concurrentWrites.putIfAbsent(key, l1WriteSync);

      // If the sync was null that means we are the first to register for the given key.  If not that means there is
      // a concurrent request that also wants to do a remote get for the key.  If there was another thread requesting
      // the key we should wait until they get the value instead of doing another remote get.
      if (presentSync == null) {
         // Note this is the same synchronizer we just created that is registered with the L1Manager
         l1Manager.registerL1WriteSynchronizer(key, l1WriteSync);
         return invokeNextAndFinally(ctx, command, (rCtx, rCommand, rv, t) -> {
            if (t != null) {
               l1WriteSync.retrievalEncounteredException(t);
            }
            // TODO Do we need try/finally here?
            l1Manager.unregisterL1WriteSynchronizer(key, l1WriteSync);
            concurrentWrites.remove(key);
         });
      } else {
         if (log.isTraceEnabled()) {
            log.tracef("Found current request for key %s, waiting for their invocation's response", key);
         }
         CompletionStage<Object> stage = blockingManager.supplyBlocking(() -> {
            try {
               return presentSync.get(replicationTimeout, TimeUnit.MILLISECONDS);
            } catch (ExecutionException e) {
               throw new CompletionException(e.getCause());
            } catch (InterruptedException | TimeoutException e) {
               throw new CompletionException(e);
            }
         }, "l1-sync-retrieval");

         if (runInterceptorOnConflict) {
            // The command needs to write something. Execute the rest of the invocation chain.
            return asyncInvokeNext(ctx, command, stage.exceptionally(t -> {
               if (t instanceof CompletionException && t.getCause() instanceof TimeoutException) {
                  log.warnf("Synchronizer didn't return in %s milliseconds - running command normally!", replicationTimeout);
                  return null;
               }
               throw CompletableFutures.asCompletionException(t);
            }));
         }

         return asyncValue(stage).andHandle(ctx, command, (rCtx, rCommand, rv, rt) -> {
            if (rt != null) {
               if (rt instanceof CompletionException && rt.getCause() instanceof TimeoutException) {
                  return invokeNext(ctx, command);
               }
               throw rt;
            }
            if (!isEntry) {
               // The command is read-only, and we found the value in the L1 cache. Return it.
               if (rv instanceof InternalCacheEntry) {
                  return ((InternalCacheEntry) rv).getValue();
               }
            }
            return rv;
         });
      }
   }

   protected boolean skipL1Lookup(FlagAffectedCommand command, Object key) {
      return command.hasAnyFlag(FlagBitSets.CACHE_MODE_LOCAL) || command.hasAnyFlag(FlagBitSets.SKIP_REMOTE_LOOKUP)
            || command.hasAnyFlag(FlagBitSets.IGNORE_RETURN_VALUES) || cdl.getCacheTopology().isWriteOwner(key)
            || hasValueInMemory(key);
   }

   /**
    * Whether this node has a value for the key that can be used instead of retrieving it from a remote node.
    * <p>
    * An expired entry is reported as not present, so that the value is retrieved remotely. Note that
    * {@link InternalDataContainer#containsKey(Object)} is deliberately not used here: it starts the expiration
    * removal of the entry in the invoking thread and waits for it to complete. The removal is a command for the
    * same key that goes through this interceptor again, while the current command is still deciding whether it
    * needs an L1 lookup, which stalls the invocation. Expired entries are removed by the
    * {@link org.infinispan.expiration.impl.InternalExpirationManager}, either from the expiration reaper or when
    * the entry is wrapped in the {@link org.infinispan.container.impl.EntryFactory}.
    */
   private boolean hasValueInMemory(Object key) {
      InternalCacheEntry<?, ?> entry = dataContainer.peek(key);
      return entry != null && !entry.isExpired(timeService.wallClockTime());
   }

   @Override
   public Object visitPutKeyValueCommand(InvocationContext ctx, PutKeyValueCommand command)
         throws Throwable {
      return handleDataWriteCommand(ctx, command, true);
   }

   @Override
   public Object visitWriteOnlyKeyCommand(InvocationContext ctx, WriteOnlyKeyCommand command) throws Throwable {
      return handleDataWriteCommand(ctx, command, false);
   }

   @Override
   public Object visitReadWriteKeyValueCommand(InvocationContext ctx, ReadWriteKeyValueCommand command) throws Throwable {
      return handleDataWriteCommand(ctx, command, false);
   }

   @Override
   public Object visitReadWriteKeyCommand(InvocationContext ctx, ReadWriteKeyCommand command) throws Throwable {
      return handleDataWriteCommand(ctx, command, false);
   }

   @Override
   public Object visitWriteOnlyManyEntriesCommand(InvocationContext ctx, WriteOnlyManyEntriesCommand command) throws Throwable {
      return handleWriteManyCommand(ctx, command);
   }

   @Override
   public Object visitWriteOnlyKeyValueCommand(InvocationContext ctx, WriteOnlyKeyValueCommand command) throws Throwable {
      return handleDataWriteCommand(ctx, command, false);
   }

   @Override
   public Object visitWriteOnlyManyCommand(InvocationContext ctx, WriteOnlyManyCommand command) throws Throwable {
      return handleWriteManyCommand(ctx, command);
   }

   @Override
   public Object visitReadWriteManyCommand(InvocationContext ctx, ReadWriteManyCommand command) throws Throwable {
      return handleWriteManyCommand(ctx, command);
   }

   @Override
   public Object visitReadWriteManyEntriesCommand(InvocationContext ctx, ReadWriteManyEntriesCommand command) throws Throwable {
      return handleWriteManyCommand(ctx, command);
   }

   @Override
   public Object visitRemoveCommand(InvocationContext ctx, RemoveCommand command) throws Throwable {
      return handleDataWriteCommand(ctx, command, false);
   }

   @Override
   public Object visitRemoveExpiredCommand(InvocationContext ctx, RemoveExpiredCommand command) throws Throwable {
      // Remove expired is never transactional and never needs the remote value, so it must not perform an L1
      // lookup. The expiration is started from the thread that found the entry expired, which may well be an
      // invocation for the same key that is waiting for this command to complete.
      return handleDataWriteCommand(ctx, command, false);
   }

   @Override
   public Object visitReplaceCommand(InvocationContext ctx, ReplaceCommand command) throws Throwable {
      return handleDataWriteCommand(ctx, command, true);
   }

   @Override
   public Object visitComputeCommand(InvocationContext ctx, ComputeCommand command) throws Throwable {
      return handleDataWriteCommand(ctx, command, true);
   }

   @Override
   public Object visitComputeIfAbsentCommand(InvocationContext ctx, ComputeIfAbsentCommand command) throws Throwable {
      return handleDataWriteCommand(ctx, command, true);
   }

   @Override
   public Object visitPutMapCommand(InvocationContext ctx, PutMapCommand command) throws Throwable {
      return handleWriteManyCommand(ctx, command);
   }

   @Override
   public Object visitRemoveAllCommand(InvocationContext ctx, RemoveAllCommand command) throws Throwable {
      return handleWriteManyCommand(ctx, command);
   }

   private Object handleWriteManyCommand(InvocationContext ctx, WriteCommand command) {
      Collection<?> keys = command.getAffectedKeys();
      Set<Object> toInvalidate = new HashSet<>(keys.size());
      for (Object k : keys) {
         if (cdl.getCacheTopology().isWriteOwner(k)) {
            toInvalidate.add(k);
         }
      }

      CompletableFuture<?> invalidationFuture =
            !toInvalidate.isEmpty() ? l1Manager.flushCache(toInvalidate, ctx.getOrigin(), true) : null;

      //we also need to remove from L1 the keys that are not ours
      Iterator<?> keyIterator = keys.stream()
            .filter(k -> !cdl.getCacheTopology().isWriteOwner(k)).iterator();
      CompletionStage<List<VisitableCommand>> stage = CompletionStages.performSequentially(keyIterator,
            k -> removeFromL1Command(ctx, k, keyPartitioner.getSegment(k)), Collectors.toList());
      return asyncValue(stage.thenApply(list ->
            invokeNextAndHandle(ctx, command, (InvocationContext rCtx, WriteCommand writeCommand, Object rv, Throwable ex) -> {
               if (ex != null) {
                  if (mustSyncInvalidation(invalidationFuture, writeCommand)) {
                     return asyncValue(invalidationFuture).thenApply(rCtx, writeCommand, (rCtx1, rCommand1, rv1) -> {
                        throw ex;
                     });
                  }
                  throw ex;
               } else {
                  if (mustSyncInvalidation(invalidationFuture, writeCommand)) {
                     return asyncValue(invalidationFuture).thenApply(null, null,
                           (rCtx2, rCommand2, rv2) -> MultiSubCommandInvoker.invokeEach(rCtx, list.iterator(), this, rv));
                  } else {
                     return MultiSubCommandInvoker.invokeEach(rCtx, list.iterator(), this, rv);
                  }
               }
            })
      ));
   }

   @Override
   public Object visitInvalidateL1Command(InvocationContext ctx, InvalidateL1Command invalidateL1Command)
         throws Throwable {
      AggregateCompletionStage<Void> l1Aborts = CompletionStages.aggregateCompletionStage();
      for (Object key : invalidateL1Command.getKeys()) {
         CompletionStage<Void> stage = abortL1UpdateOrWait(key);
         if (stage != null) {
            l1Aborts.dependsOn(stage);
         }
         // If our invalidation was sent when the value wasn't yet cached but is still being requested the context
         // may not have the value - if so we need to add it then now that we know we waited for the get response
         // to complete
         if (ctx.lookupEntry(key) == null) {
            // The entry is wrapped without checking for expiration, like in removeFromL1Command: the copy is being
            // removed from L1 either way, and an expired entry would otherwise start a cluster wide expiration
            // removal for a lifespan that is only the L1 lifespan, delaying this invalidation by a remote round
            // trip and re-entering this interceptor for the same key.
            entryFactory.wrapEntryForWritingSkipExpiration(ctx, key, keyPartitioner.getSegment(key), true);
         }
      }
      return asyncInvokeNext(ctx, invalidateL1Command, l1Aborts.freeze());
   }

   private CompletionStage<Void> abortL1UpdateOrWait(Object key) {
      L1WriteSynchronizer sync = concurrentWrites.remove(key);
      if (sync != null) {
         if (sync.trySkipL1Update()) {
            if (log.isTraceEnabled()) {
               log.tracef("Aborted possible L1 update due to concurrent invalidation for key %s", key);
            }
         } else {
            if (log.isTraceEnabled()) {
               log.tracef("L1 invalidation found a pending update for key %s - need to block until finished", key);
            }
            return blockingManager.runBlocking(() -> {
               // We have to wait for the pending L1 update to complete before we can properly invalidate.  Any additional
               // gets that come in after this invalidation we ignore for now.
               boolean success;
               try {
                  sync.get();
                  success = true;
               } catch (InterruptedException e) {
                  success = false;
                  // Save the interruption status, but don't throw an explicit exception
                  Thread.currentThread().interrupt();
               } catch (ExecutionException e) {
                  // We don't care what the L1 update exception was
                  success = false;
               }
               if (log.isTraceEnabled()) {
                  log.tracef("Pending L1 update completed successfully: %b - L1 invalidation can occur for key %s", success, key);
               }
            }, "l1-invalidation");
         }
      }
      return CompletableFutures.completedNull();
   }

   private Object handleDataWriteCommand(InvocationContext ctx, DataWriteCommand command,
                                         boolean assumeOriginKeptEntryInL1) {
      if (command.hasAnyFlag(FlagBitSets.CACHE_MODE_LOCAL)) {
         if (log.isTraceEnabled()) {
            log.tracef("local mode forced, suppressing L1 calls.");
         }
         return invokeNext(ctx, command);
      }
      CompletableFuture<?> l1InvalidationFuture = invalidateL1InCluster(ctx, command, assumeOriginKeptEntryInL1);
      return invokeNextAndHandle(ctx, command, (InvocationContext rCtx, DataWriteCommand dataWriteCommand, Object rv, Throwable ex) -> {
         if (ex != null) {
            if (mustSyncInvalidation(l1InvalidationFuture, dataWriteCommand)) {
               return asyncValue(l1InvalidationFuture).thenApply(rCtx, dataWriteCommand, (rCtx1, rCommand1, rv1) -> {
                  throw ex;
               });
            }
            throw ex;
         } else {
            if (mustSyncInvalidation(l1InvalidationFuture, dataWriteCommand)) {
               if (shouldRemoveFromLocalL1(rCtx, dataWriteCommand)) {
                  CompletionStage<VisitableCommand> removeFromL1CommandStage = removeFromL1Command(rCtx, dataWriteCommand.getKey(),
                        dataWriteCommand.getSegment());
                  return delayedValue(l1InvalidationFuture.thenCombine(removeFromL1CommandStage,
                        (___, vc) -> invokeNext(ctx, vc)), rv);

               } else {
                  return asyncValue(l1InvalidationFuture).thenApply(rCtx, dataWriteCommand, (rCtx1, rCommand1, rv1) -> rv);
               }
            } else if (shouldRemoveFromLocalL1(rCtx, dataWriteCommand)) {
               CompletionStage<VisitableCommand> removeFromL1CommandStage = removeFromL1Command(rCtx, dataWriteCommand.getKey(),
                     dataWriteCommand.getSegment());
               return delayedValue(removeFromL1CommandStage.thenApply(removeFromL1Command ->
                     invokeNext(ctx, removeFromL1Command)), rv);

            } else if (log.isTraceEnabled()) {
               log.trace("Allowing entry to commit as local node is owner");
            }
         }
         return rv;
      });
   }

   private boolean mustSyncInvalidation(CompletableFuture<?> invalidationFuture, WriteCommand writeCommand) {
      return invalidationFuture != null && !invalidationFuture.isDone() && isSynchronous(writeCommand);
   }

   private boolean shouldRemoveFromLocalL1(InvocationContext ctx, DataWriteCommand command) {
      return ctx.isOriginLocal() && !cdl.getCacheTopology().isWriteOwner(command.getKey());
   }

   private CompletionStage<VisitableCommand> removeFromL1Command(InvocationContext ctx, Object key, int segment) {
      if (log.isTraceEnabled()) {
         log.tracef("Removing entry from L1 for key %s", key);
      }
      CompletionStage<Void> l1Abort = abortL1UpdateOrWait(key);
      ctx.removeLookedUpEntry(key);
      // The entry is wrapped without checking for expiration: it is being removed from L1 either way, and an
      // expired entry would otherwise start an expiration removal for this very key, which ends up here again.
      entryFactory.wrapEntryForWritingSkipExpiration(ctx, key, segment, true);

      return l1Abort.thenApply(___ -> commandsFactory.buildInvalidateFromL1Command(EnumUtil.EMPTY_BIT_SET,
            Collections.singleton(key)));
   }

   private CompletableFuture<?> invalidateL1InCluster(InvocationContext ctx, DataWriteCommand command, boolean assumeOriginKeptEntryInL1) {
      CompletableFuture<?> l1InvalidationFuture = null;
      if (cdl.getCacheTopology().isWriteOwner(command.getKey())) {
         l1InvalidationFuture = l1Manager.flushCache(Collections.singletonList(command.getKey()), ctx.getOrigin(), assumeOriginKeptEntryInL1);
      } else if (log.isTraceEnabled()) {
         log.tracef("Not invalidating key '%s' as local node(%s) is not owner", command.getKey(), rpcManager.getAddress());
      }
      return l1InvalidationFuture;
   }

   @Override
   protected Log getLog() {
      return log;
   }
}
