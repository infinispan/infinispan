package org.infinispan.persistence.manager;

import java.lang.invoke.MethodHandles;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Predicate;

import org.infinispan.commons.time.TimeService;
import org.infinispan.commons.util.IntSet;
import org.infinispan.commons.util.concurrent.AggregateCompletionStage;
import org.infinispan.commons.util.concurrent.CompletionStages;
import org.infinispan.configuration.cache.StoreConfiguration;
import org.infinispan.container.impl.InternalDataContainer;
import org.infinispan.distribution.ch.KeyPartitioner;
import org.infinispan.factories.annotations.Inject;
import org.infinispan.factories.impl.ComponentRef;
import org.infinispan.persistence.spi.MarshallableEntry;
import org.infinispan.persistence.spi.NonBlockingStore;
import org.infinispan.persistence.support.DelegatingPersistenceManager;
import org.infinispan.util.logging.Log;
import org.infinispan.util.logging.LogFactory;
import org.reactivestreams.Publisher;

import io.reactivex.rxjava3.core.Flowable;

public class PassivationPersistenceManager extends DelegatingPersistenceManager {
   private static final Log log = LogFactory.getLog(MethodHandles.lookup().lookupClass());

   // Maximum number of failed passivation entries to retain in memory to prevent unbounded growth (ISPN-18113).
   // When this limit is exceeded, an arbitrary older entry is evicted to make room for the new failure.
   private static final int MAX_PENDING_PASSIVATIONS = 10000;

   private final ConcurrentMap<Object, MarshallableEntry> map = new ConcurrentHashMap<>();

   @Inject KeyPartitioner keyPartitioner;
   @Inject TimeService timeService;
   @Inject ComponentRef<InternalDataContainer<Object, Object>> dataContainerRef;

   public PassivationPersistenceManager(PersistenceManager persistenceManager) {
      super(persistenceManager);
   }

   public CompletionStage<Void> passivate(MarshallableEntry marshallableEntry, int segment) {
      Object key = marshallableEntry.getKey();
      if (log.isTraceEnabled()) {
         log.tracef("Storing entry temporarily during passivation for key %s", key);
      }

      map.put(key, marshallableEntry);
      return writeToAllNonTxStores(marshallableEntry, segment, AccessMode.PRIVATE)
            .whenComplete((ignore, t) -> {
               if (t == null) {
                  // Remove only the specific entry that was successfully written (ISPN-18113).
                  // A newer passivation may have already replaced this entry in the map.
                  map.remove(key, marshallableEntry);
                  if (log.isTraceEnabled()) {
                     log.tracef("Removed temporary entry during passivation for key %s", key);
                  }
               } else {
                  // The store write failed. The entry has already been evicted from the data container, so removing
                  // it from this in-memory map as well would silently lose it (ISPN-18113). Instead we retain it here
                  // so it stays visible to reads, iteration and size, and can be flushed to the store again on a later
                  // passivation of the same key or on shutdown via flushPendingPassivations(). The exception is still
                  // propagated so the caller logs the passivation failure.

                  // Enforce bounded retention: if map exceeds limit, evict one entry to make room (ISPN-18113).
                  // This prevents unbounded growth while ensuring the current entry is not lost.
                  if (map.size() > MAX_PENDING_PASSIVATIONS) {
                     evictOneRetainedEntry();
                  }

                  if (log.isTraceEnabled()) {
                     log.tracef(t, "Retaining entry for key %s in memory after passivation failure", key);
                  }
               }
            });
   }

   /**
    * Evicts one entry from the retained passivation map when the limit is exceeded.
    * Uses an arbitrary eviction policy (first key found) since all retained entries
    * have already failed passivation and are equally candidates for eviction.
    */
   private void evictOneRetainedEntry() {
      // Find and remove an arbitrary entry to make room for the new one
      for (Object keyToEvict : map.keySet()) {
         if (map.remove(keyToEvict) != null) {
            log.warnf("Evicted retained passivation entry for key %s due to reaching limit (%d). " +
                  "Store appears unavailable - investigate persistent store health.",
                  keyToEvict, MAX_PENDING_PASSIVATIONS);
            break;  // Only remove one entry
         }
      }
   }

   /**
    * Attempts to write every entry that is still held in memory because a previous passivation failed to the
    * underlying stores. Entries that are written successfully are removed from the in-memory map; entries that fail
    * again are retained. This is used on shutdown to give quarantined entries a final chance to be persisted once the
    * store has (potentially) recovered.
    *
    * @return a stage that completes once every pending entry has been attempted.
    */
   public CompletionStage<Void> flushPendingPassivations() {
      if (map.isEmpty()) {
         return CompletableFuture.completedFuture(null);
      }
      long now = timeService.wallClockTime();
      // Copy the keys so concurrent modifications to the map do not interfere with the iteration.
      AggregateCompletionStage<Void> aggregate = CompletionStages.aggregateCompletionStage();
      for (Object key : new HashSet<>(map.keySet())) {
         MarshallableEntry entry = map.get(key);
         if (entry == null) {
            continue;
         }
         // Remove expired entries without writing them (ISPN-18113).
         if (entry.isExpired(now)) {
            map.remove(key, entry);
            if (log.isTraceEnabled()) {
               log.tracef("Removed expired retained entry for key %s during flush", key);
            }
            continue;
         }
         // Skip writing the retained entry if a newer value exists in the data container (ISPN-18113).
         // This prevents overwriting a newer value with an older failed-passivation entry during shutdown.
         InternalDataContainer<Object, Object> dataContainer = dataContainerRef.running();
         if (dataContainer != null && dataContainer.peek(key) != null) {
            map.remove(key, entry);
            if (log.isTraceEnabled()) {
               log.tracef("Skipping flush of stale retained entry for key %s - newer value exists in data container", key);
            }
            continue;
         }
         int segment = keyPartitioner.getSegment(key);
         // Swallow individual failures so a store that is still unavailable does not abort the shutdown flush.
         aggregate.dependsOn(writeToAllNonTxStores(entry, segment, AccessMode.PRIVATE)
               .handle((ignore, t) -> {
                  if (t == null) {
                     map.remove(key, entry);
                  } else if (log.isTraceEnabled()) {
                     log.tracef(t, "Unable to flush pending passivation entry for key %s", key);
                  }
                  return null;
               }));
      }
      return aggregate.freeze();
   }

   @Override
   public CompletionStage<Boolean> deleteFromAllStores(Object key, int segment,
                                                       Predicate<? super StoreConfiguration> predicate) {
      // Drop any entry retained after a failed passivation so a removed key cannot be resurrected from the in-memory map.
      map.remove(key);
      return super.deleteFromAllStores(key, segment, predicate);
   }

   @Override
   public CompletionStage<Void> clearAllStores(Predicate<? super StoreConfiguration> predicate) {
      // Clear the map only after the store clear succeeds (ISPN-18113).
      // Take a snapshot of the current map to preserve entries added concurrently after the clear began.
      Set<Object> keysToRemove = new HashSet<>(map.keySet());
      return super.clearAllStores(predicate)
            .thenRun(() -> {
               // Remove only the keys that existed when the clear started
               keysToRemove.forEach(map::remove);
               if (log.isTraceEnabled()) {
                  log.tracef("Cleared %d retained passivation entries after successful store clear", keysToRemove.size());
               }
            });
   }

   @Override
   public <K, V> CompletionStage<MarshallableEntry<K, V>> loadFromAllStores(Object key, int segment,
                                                                            boolean localInvocation, boolean includeStores) {
      MarshallableEntry entry = map.get(key);
      if (entry != null) {
         // Check if the retained entry has expired (ISPN-18113).
         if (entry.isExpired(timeService.wallClockTime())) {
            map.remove(key, entry);
            if (log.isTraceEnabled()) {
               log.tracef("Removed expired retained entry for key %s", key);
            }
         } else {
            if (log.isTraceEnabled()) {
               log.tracef("Retrieved entry for key %s from temporary passivation map", key);
            }
            return CompletableFuture.completedFuture(entry);
         }
      }
      return super.loadFromAllStores(key, segment, localInvocation, includeStores);
   }

   @Override
   public <K, V> CompletionStage<MarshallableEntry<K, V>> loadFromAllStores(Object key, boolean localInvocation,
                                                                            boolean includeStores) {
      MarshallableEntry entry = map.get(key);
      if (entry != null) {
         // Check if the retained entry has expired (ISPN-18113).
         if (entry.isExpired(timeService.wallClockTime())) {
            map.remove(key, entry);
            if (log.isTraceEnabled()) {
               log.tracef("Removed expired retained entry for key %s", key);
            }
         } else {
            if (log.isTraceEnabled()) {
               log.tracef("Retrieved entry for key %s from temporary passivation map", key);
            }
            return CompletableFuture.completedFuture(entry);
         }
      }
      return super.loadFromAllStores(key, localInvocation, includeStores);
   }

   @Override
   public <K> Publisher<K> publishKeys(Predicate<? super K> filter, Predicate<? super StoreConfiguration> predicate) {
      if (map.isEmpty()) {
         return super.publishKeys(filter, predicate);
      }
      long now = timeService.wallClockTime();
      Set<K> keys = (Set<K>) new HashSet<>(map.keySet());
      Predicate<K> filterToUse = key -> !keys.contains(key);
      // Filter out expired entries (ISPN-18113)
      Flowable<K> mapFlowable = Flowable.fromIterable(keys)
            .filter(key -> {
               MarshallableEntry entry = map.get(key);
               if (entry != null && entry.isExpired(now)) {
                  map.remove(key, entry);
                  return false;
               }
               return entry != null;
            });
      if (filter != null) {
         filterToUse = filterToUse.and(filter);
         mapFlowable = mapFlowable.filter(filter::test);
      }

      return Flowable.concat(
            mapFlowable,
            super.publishKeys(filterToUse, predicate)
      );
   }

   @Override
   public <K> Publisher<K> publishKeys(IntSet segments, Predicate<? super K> filter,
                                       Predicate<? super StoreConfiguration> predicate) {
      if (map.isEmpty()) {
         return super.publishKeys(segments, filter, predicate);
      }
      long now = timeService.wallClockTime();
      Set<K> keys = (Set<K>) new HashSet<>(map.keySet());
      Predicate<K> filterToUse = key -> !keys.contains(key);
      // Filter by segments and check expiration (ISPN-18113)
      Flowable<K> mapFlowable = Flowable.fromIterable(keys)
            .filter(key -> {
               // Check segment membership
               if (segments != null && !segments.contains(keyPartitioner.getSegment(key))) {
                  return false;
               }
               MarshallableEntry entry = map.get(key);
               if (entry != null && entry.isExpired(now)) {
                  map.remove(key, entry);
                  return false;
               }
               return entry != null;
            });
      if (filter != null) {
         filterToUse = filterToUse.and(filter);
         mapFlowable = mapFlowable.filter(filter::test);
      }

      return Flowable.concat(
            mapFlowable,
            super.publishKeys(segments, filterToUse, predicate)
      );
   }

   @Override
   public <K, V> Publisher<MarshallableEntry<K, V>> publishEntries(boolean fetchValue, boolean fetchMetadata) {
      if (map.isEmpty()) {
         return super.publishEntries(fetchValue, fetchMetadata);
      }
      long now = timeService.wallClockTime();
      Map<Object, MarshallableEntry<K, V>> entries = new HashMap(map);
      Predicate<K> filterToUse = key -> !entries.containsKey(key);
      // Filter out expired entries (ISPN-18113)
      Flowable<MarshallableEntry<K, V>> mapFlowable = Flowable.fromIterable(entries.values())
            .filter(entry -> {
               if (entry.isExpired(now)) {
                  map.remove(entry.getKey(), entry);
                  return false;
               }
               return true;
            });
      return Flowable.concat(
            mapFlowable,
            super.publishEntries(filterToUse, fetchValue, fetchMetadata, AccessMode.BOTH)
      );
   }

   @Override
   public <K, V> Publisher<MarshallableEntry<K, V>> publishEntries(Predicate<? super K> filter, boolean fetchValue,
                                                                   boolean fetchMetadata,
                                                                   Predicate<? super StoreConfiguration> predicate) {
      if (map.isEmpty()) {
         return super.publishEntries(filter, fetchValue, fetchMetadata, predicate);
      }
      long now = timeService.wallClockTime();
      Map<Object, MarshallableEntry<K, V>> entries = new HashMap(map);
      Predicate<K> filterToUse = key -> !entries.containsKey(key);
      // Filter out expired entries (ISPN-18113)
      Flowable<MarshallableEntry<K, V>> mapFlowable = Flowable.fromIterable(entries.values())
            .filter(entry -> {
               if (entry.isExpired(now)) {
                  map.remove(entry.getKey(), entry);
                  return false;
               }
               return true;
            });
      if (filter != null) {
         filterToUse = filterToUse.and(filter);
         mapFlowable = mapFlowable.filter(entry -> filter.test(entry.getKey()));
      }

      return Flowable.concat(
            mapFlowable,
            super.publishEntries(filterToUse, fetchValue, fetchMetadata, predicate)
      );
   }

   @Override
   public <K, V> Publisher<MarshallableEntry<K, V>> publishEntries(IntSet segments, Predicate<? super K> filter,
                                                                   boolean fetchValue, boolean fetchMetadata,
                                                                   Predicate<? super StoreConfiguration> predicate) {
      if (map.isEmpty()) {
         return super.publishEntries(segments, filter, fetchValue, fetchMetadata, predicate);
      }
      long now = timeService.wallClockTime();
      Map<Object, MarshallableEntry<K, V>> entries = new HashMap(map);
      Predicate<K> filterToUse = key -> !entries.containsKey(key);
      // Filter by segments and check expiration (ISPN-18113)
      Flowable<MarshallableEntry<K, V>> mapFlowable = Flowable.fromIterable(entries.values())
            .filter(entry -> {
               // Check segment membership
               if (segments != null && !segments.contains(keyPartitioner.getSegment(entry.getKey()))) {
                  return false;
               }
               if (entry.isExpired(now)) {
                  map.remove(entry.getKey(), entry);
                  return false;
               }
               return true;
            });
      if (filter != null) {
         filterToUse = filterToUse.and(filter);
         mapFlowable = mapFlowable.filter(entry -> filter.test(entry.getKey()));
      }

      return Flowable.concat(
            mapFlowable,
            super.publishEntries(segments, filterToUse, fetchValue, fetchMetadata, predicate)
      );
   }

   @Override
   public CompletionStage<Long> size(Predicate<? super StoreConfiguration> predicate) {
      if (map.isEmpty()) {
         return super.size(predicate);
      }
      // We can't use optimized size and require iteration if we have entries
      return NonBlockingStore.SIZE_UNAVAILABLE_FUTURE;
   }

   public int pendingPassivations() {
      return map.size();
   }
}
