package org.infinispan.core.test.jupiter;

import java.util.EnumSet;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Predicate;

import org.infinispan.commons.util.IntSet;
import org.infinispan.persistence.spi.MarshallableEntry;
import org.infinispan.persistence.spi.NonBlockingStore;
import org.reactivestreams.Publisher;

/**
 * A {@link SimpleInMemoryStore} which declares
 * {@link NonBlockingStore.Characteristic#SEGMENTABLE} but not
 * {@link NonBlockingStore.Characteristic#BULK_READ}.
 * <p>
 * Used to validate that {@link AbstractNonBlockingStoreTest} does not require
 * bulk operations from a store which does not support them.
 */
public class SegmentableInMemoryStore<K, V> extends SimpleInMemoryStore<K, V> {

   @Override
   public Set<Characteristic> characteristics() {
      return EnumSet.of(Characteristic.EXPIRATION, Characteristic.SEGMENTABLE);
   }

   @Override
   public CompletionStage<Long> size(IntSet segments) {
      throw new UnsupportedOperationException("Store does not support " + Characteristic.BULK_READ);
   }

   @Override
   public Publisher<MarshallableEntry<K, V>> publishEntries(IntSet segments, Predicate<? super K> filter,
                                                            boolean fetchValue) {
      throw new UnsupportedOperationException("Store does not support " + Characteristic.BULK_READ);
   }

   @Override
   public CompletionStage<Long> approximateSize(IntSet segments) {
      return CompletableFuture.completedFuture(-1L);
   }
}
