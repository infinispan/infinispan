package org.infinispan.hibernate.cache.v6.impl;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.hibernate.cache.CacheException;
import org.hibernate.engine.spi.SharedSessionContractImplementor;
import org.infinispan.AdvancedCache;
import org.infinispan.commands.CommandInvocationId;
import org.infinispan.commons.util.CloseableIterator;
import org.infinispan.context.Flag;
import org.infinispan.hibernate.cache.commons.util.Caches;
import org.infinispan.hibernate.cache.v6.InfinispanRegionFactory;
import org.infinispan.notifications.Listener;
import org.infinispan.notifications.cachelistener.annotation.CacheEntryModified;
import org.infinispan.notifications.cachelistener.annotation.CacheEntryRemoved;
import org.infinispan.notifications.cachelistener.event.CacheEntryModifiedEvent;
import org.infinispan.notifications.cachelistener.event.CacheEntryRemovedEvent;

@Listener
public class ClusteredTimestampsRegionImpl extends TimestampsRegionImpl {
   /**
    * Maintains a local (authoritative) cache of timestamps along with the
    * replicated cache held in Infinispan. It listens for changes in the
    * cache and updates the local cache accordingly. This approach allows
    * timestamp changes to be replicated asynchronously.
    */
   private final Map localCache = new ConcurrentHashMap();
   /**
    * Keys whose timestamp in {@link #localCache} is a pre-invalidation that has not completed yet, see
    * {@link #updateLocalCache}.
    */
   private final Map<Object, PreInvalidation> preInvalidations = new ConcurrentHashMap<>();

   private enum PreInvalidation {
      /**
       * Written by a single transaction, so the next invalidation completes it.
       */
      PENDING,
      /**
       * Merged with the pre-invalidation of another transaction. An invalidation could complete either of them, so
       * none does until the timestamp expires.
       */
      OVERLAPPING
   }

   /**
    * Clustered timestamps region constructor.
    *
    * @param cache instance to store update timestamps
    * @param name of the update timestamps region
    * @param factory for the update timestamps region
    */
   public ClusteredTimestampsRegionImpl(
         AdvancedCache cache,
         String name, InfinispanRegionFactory factory) {
      super(cache, name, factory);
      cache.addListener(this);
      populateLocalCache();
   }

   @Override
   protected AdvancedCache getTimestampsPutCache(AdvancedCache cache) {
      return Caches.asyncWriteCache(cache, Flag.SKIP_LOCKING);
   }

   @Override
   @SuppressWarnings("unchecked")
   public Object getFromCache(Object key, SharedSessionContractImplementor session) {
      Object value = localCache.get(key);

      if (value == null && checkValid()) {
         value = cache.get(key);

         if (value != null) {
            localCache.put(key, value);
            trackPreInvalidation(key, value);
         }
      }
      return value;
   }

   @Override
   @SuppressWarnings("unchecked")
   public void putIntoCache(Object key, Object value, SharedSessionContractImplementor session) {
      // Local write: always replace. Hibernate issues preInvalidate (now+timeout) then
      // invalidate (now) in guaranteed sequential order on this node, so the second write
      // must win unconditionally. Using Math.max here would permanently retain the larger
      // preInvalidate timestamp and keep queries stale for the full timeout period.
      localCache.put(key, value);
      trackPreInvalidation(key, value);
      super.putIntoCache(key, value, session);
   }

   @Override
   public void invalidateRegion() {
      // Invalidate first
      super.invalidateRegion();
      localCache.clear();
      preInvalidations.clear();
   }

   @Override
   public void destroy() throws CacheException {
      localCache.clear();
      preInvalidations.clear();
      cache.removeListener(this);
      super.destroy();
   }

   /**
    * Brings all data from the distributed cache into our local cache.
    */
   private void populateLocalCache() {
      try (CloseableIterator iterator = cache.keySet().iterator()) {
         while (iterator.hasNext()) {
            getFromCache(iterator.next(), null);
         }
      }
   }

   /**
    * Monitors cache events and updates the local cache
    *
    * @param event The event
    */
   @CacheEntryModified
   @SuppressWarnings({"unused", "unchecked"})
   public void nodeModified(CacheEntryModifiedEvent event) {
      if (!event.isPre()) {
         if (isWrittenByThisNode(event)) {
            // Already handled synchronously in putIntoCache; skip here to avoid the
            // remote merge racing with a subsequent local write on this same node.
            return;
         }
         updateLocalCache(event.getKey(), event.getValue());
      }
   }

   /**
    * Whether {@link #putIntoCache} on this node issued the write. The timestamps cache writes asynchronously through
    * the primary owner, so this node can be notified of its own write as a backup, with
    * {@link CacheEntryModifiedEvent#isOriginLocal()} returning {@code false}. The write command still identifies the
    * node that issued it.
    */
   private boolean isWrittenByThisNode(CacheEntryModifiedEvent event) {
      if (event.isOriginLocal()) {
         return true;
      }
      return event.getSource() instanceof CommandInvocationId invocationId
            && invocationId.getAddress() != null
            && invocationId.getAddress().equals(cache.getCacheManager().getAddress());
   }

   /**
    * Monitors cache events and updates the local cache
    *
    * @param event The event
    */
   @CacheEntryRemoved
   @SuppressWarnings("unused")
   public void nodeRemoved(CacheEntryRemovedEvent event) {
      if (event.isPre()) {
         return;
      }
      localCache.remove(event.getKey());
      preInvalidations.remove(event.getKey());
   }

   /**
    * Records whether a timestamp that replaces the previous one unconditionally is a pending pre-invalidation.
    */
   private void trackPreInvalidation(Object key, Object value) {
      if (value instanceof Number && isPreInvalidation(((Number) value).longValue(), nextTimestamp())) {
         preInvalidations.put(key, PreInvalidation.PENDING);
      } else {
         preInvalidations.remove(key);
      }
   }

   /**
    * Whether a timestamp that has just been written is a pre-invalidation. Hibernate writes pre-invalidations a full
    * timeout ahead, so this tolerates a clock skew of up to half the timeout between the nodes.
    */
   private boolean isPreInvalidation(long timestamp, long now) {
      return timestamp > now + factory.getTimeout() / 2;
   }

   /**
    * Applies a timestamp written by another node. Hibernate writes {@code now + timeout} before a transaction modifies
    * a table ({@code TimestampsCache#preInvalidate}) and then {@code now} once the transaction completes
    * ({@code TimestampsCache#invalidate}). The timestamps cache replicates asynchronously, so writes can arrive out of
    * order, and they carry the clock of the node that wrote them, which can be skewed against this node's clock.
    * <p>
    * The larger timestamp wins, so a delayed write never makes cached query results valid again. The exception is the
    * completion of a pending pre-invalidation: without it, queries would miss until the pre-invalidation expires.
    * <ul>
    *    <li>An incoming timestamp is a pre-invalidation when it is more than half the timeout ahead of this node's
    *    clock, see {@link #isPreInvalidation}.</li>
    *    <li>Once identified, a pre-invalidation stays pending until it completes or expires. Another pre-invalidation
    *    that arrives meanwhile, even with the same timestamp, belongs to an overlapping transaction: neither can be
    *    told apart from the other, so no invalidation completes them and the larger timestamp is kept until it
    *    expires.</li>
    *    <li>A smaller timestamp completes a pending pre-invalidation that did not overlap another one, if the
    *    pre-invalidation is still more than half the timeout ahead and the timestamp was written after it, that is, it
    *    is at least the pre-invalidation minus the timeout. The completed timestamp is then at least this node's
    *    current time, so every query result cached here so far is invalidated, whatever the skew between the
    *    clocks.</li>
    * </ul>
    * When the order cannot be told apart, the larger timestamp is kept: queries miss until it expires, but stale
    * results are never served.
    * <p>
    * Used only for remote events; local writes are applied by {@link #putIntoCache}.
    */
   // TODO: with recent Infinispan we should access the cache directly
   private void updateLocalCache(Object key, Object value) {
      localCache.compute(key, (k, current) -> {
         if (!(value instanceof Number)) {
            preInvalidations.remove(k);
            return value;
         }
         long newTimestamp = ((Number) value).longValue();
         long now = nextTimestamp();
         boolean incomingPending = isPreInvalidation(newTimestamp, now);
         if (!(current instanceof Number)) {
            setPending(k, incomingPending);
            return value;
         }
         long currentTimestamp = ((Number) current).longValue();
         PreInvalidation state = preInvalidations.get(k);
         boolean currentPending = state != null && currentTimestamp > now;
         if (!currentPending) {
            long merged = Math.max(currentTimestamp, newTimestamp);
            setPending(k, incomingPending && merged == newTimestamp);
            return merged;
         }
         if (incomingPending) {
            // Transactions overlap: a later invalidation could complete either of them.
            preInvalidations.put(k, PreInvalidation.OVERLAPPING);
            return Math.max(currentTimestamp, newTimestamp);
         }
         if (state == PreInvalidation.PENDING && isPreInvalidation(currentTimestamp, now)
               && newTimestamp >= currentTimestamp - factory.getTimeout()) {
            preInvalidations.remove(k);
            return Math.max(newTimestamp, now);
         }
         return currentTimestamp;
      });
   }

   private void setPending(Object key, boolean pending) {
      if (pending) {
         preInvalidations.put(key, PreInvalidation.PENDING);
      } else {
         preInvalidations.remove(key);
      }
   }
}
