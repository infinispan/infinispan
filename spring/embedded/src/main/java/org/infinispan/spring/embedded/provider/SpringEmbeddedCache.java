package org.infinispan.spring.embedded.provider;

import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiFunction;
import java.util.function.Supplier;

import org.infinispan.Cache;
import org.infinispan.commons.CacheException;
import org.infinispan.commons.util.concurrent.CompletableFutures;
import org.infinispan.spring.common.provider.SpringCache;

import jakarta.transaction.SystemException;
import jakarta.transaction.Transaction;
import jakarta.transaction.TransactionManager;

/**
 * A {@link SpringCache} backed by an embedded {@link Cache}.
 * <p>
 * When {@code putForExternalReadOnLoad} is enabled, values computed by a value loader on a cache miss
 * ({@link #get(Object, Callable)}, used by {@code @Cacheable(sync = true)}, and
 * {@link #retrieve(Object, Supplier)}) are stored with {@link Cache#putForExternalRead(Object, Object)}, or with
 * {@link Cache#putForExternalReadAsync(Object, Object)} in reactive mode.
 * Such values come from the source of truth, so in invalidation mode they are stored locally without
 * invalidating the key on the other nodes. Explicit writes ({@link #put(Object, Object)}, used by
 * {@code @CachePut} and by {@code @Cacheable} without {@code sync}) and evictions still invalidate.
 * <p>
 * If a transaction is active on the cache's transaction manager, loaded values are stored with the default
 * {@code putIfAbsent} so that the write participates in the transaction and is discarded on rollback. In reactive mode,
 * if the value loader completes on a thread that is not associated with the caller's transaction, the loaded value is
 * returned but not stored, because the write could not take part in the transaction.
 *
 * @since 16.4
 */
public class SpringEmbeddedCache extends SpringCache {

   private final Cache<Object, Object> embeddedCache;
   private final boolean putForExternalReadOnLoad;

   /**
    * @param nativeCache              the embedded cache to delegate to
    * @param reactive                 whether reactive mode is enabled
    * @param putForExternalReadOnLoad whether values computed by a value loader on a cache miss are stored with
    *                                 {@link Cache#putForExternalRead(Object, Object)}
    */
   public SpringEmbeddedCache(Cache<Object, Object> nativeCache, boolean reactive, boolean putForExternalReadOnLoad) {
      super(nativeCache, reactive);
      this.embeddedCache = nativeCache;
      this.putForExternalReadOnLoad = putForExternalReadOnLoad;
   }

   /**
    * @return whether values computed by a value loader on a cache miss are stored with
    * {@link Cache#putForExternalRead(Object, Object)}
    */
   public boolean isPutForExternalReadOnLoad() {
      return putForExternalReadOnLoad;
   }

   @Override
   protected Object storeLoadedValue(Object key, Object encodedValue) {
      if (!putForExternalReadOnLoad || ongoingTransaction() != null) {
         return super.storeLoadedValue(key, encodedValue);
      }
      // putForExternalRead never overwrites an existing entry and fails silently;
      // the freshly loaded value is returned to the caller in any case.
      embeddedCache.putForExternalRead(key, encodedValue);
      return null;
   }

   @Override
   protected BiFunction<Object, Object, CompletableFuture<Object>> loadedValueStoreAsync() {
      BiFunction<Object, Object, CompletableFuture<Object>> putIfAbsent = super.loadedValueStoreAsync();
      if (!putForExternalReadOnLoad) {
         return putIfAbsent;
      }
      Transaction transaction = ongoingTransaction();
      if (transaction == null) {
         return (key, encodedValue) -> embeddedCache.putForExternalReadAsync(key, encodedValue).thenApply(ignore -> null);
      }
      return (key, encodedValue) -> {
         if (transaction.equals(ongoingTransaction())) {
            return putIfAbsent.apply(key, encodedValue);
         }
         // A write on this thread would not be part of the caller's transaction and would survive a rollback
         return CompletableFutures.completedNull();
      };
   }

   private Transaction ongoingTransaction() {
      TransactionManager tm = embeddedCache.getAdvancedCache().getTransactionManager();
      try {
         return tm != null ? tm.getTransaction() : null;
      } catch (SystemException e) {
         throw new CacheException(e);
      }
   }
}
