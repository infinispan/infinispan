package org.infinispan.multimap.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.infinispan.functional.FunctionalTestUtils.await;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.infinispan.AdvancedCache;
import org.infinispan.commons.time.ControlledTimeService;
import org.infinispan.commons.time.TimeService;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.container.entries.CacheEntry;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.notifications.Listener;
import org.infinispan.notifications.cachelistener.annotation.CacheEntryModified;
import org.infinispan.notifications.cachelistener.event.CacheEntryModifiedEvent;
import org.infinispan.test.SingleCacheManagerTest;
import org.infinispan.test.TestingUtil;
import org.infinispan.test.fwk.TestCacheManagerFactory;
import org.testng.annotations.Test;

/**
 * Updating the contents of a multimap bucket must not discard the expiration metadata of the entry.
 *
 * @see <a href="https://github.com/infinispan/infinispan/issues/18833">ZREM and HDEL remove existing key TTL</a>
 */
@Test(groups = "functional", testName = "multimap.impl.EmbeddedMultimapExpirationTest")
public class EmbeddedMultimapExpirationTest extends SingleCacheManagerTest {

   private static final String CACHE_NAME = "expiration-test";
   private static final long LIFESPAN = 300_000;
   private static final long MAX_IDLE = 120_000;

   private final ControlledTimeService timeService = new ControlledTimeService();
   private final ModificationCounter modifications = new ModificationCounter();

   private EmbeddedMultimapPairCache<String, String, String> pairCache;
   private EmbeddedMultimapSortedSetCache<String, String> sortedSetCache;
   private EmbeddedMultimapListCache<String, String> listCache;
   private EmbeddedSetCache<String, String> setCache;
   private AdvancedCache<String, Object> rawCache;

   @Override
   protected EmbeddedCacheManager createCacheManager() throws Exception {
      EmbeddedCacheManager cm = TestCacheManagerFactory.createCacheManager(MultimapSCI.INSTANCE);
      TestingUtil.replaceComponent(cm, TimeService.class, timeService, true);
      cm.createCache(CACHE_NAME, new ConfigurationBuilder().build());

      EmbeddedMultimapCacheManager<String, String> multimapCacheManager = new EmbeddedMultimapCacheManager<>(cm);
      pairCache = multimapCacheManager.getMultimapPair(CACHE_NAME);
      sortedSetCache = multimapCacheManager.getMultimapSortedSet(CACHE_NAME);
      listCache = multimapCacheManager.getMultimapList(CACHE_NAME);
      setCache = multimapCacheManager.getMultimapSet(CACHE_NAME);

      rawCache = cm.<String, Object>getCache(CACHE_NAME).getAdvancedCache();
      rawCache.addListener(modifications);
      return cm;
   }

   public void testHashRemovePreservesExpiration() {
      String key = "hash-remove";
      await(pairCache.set(key, Map.entry("field1", "value1"), Map.entry("field2", "value2")));
      long deadline = expire(key);

      timeService.advance(LIFESPAN / 3);
      assertThat(await(pairCache.remove(key, List.of("field1")))).isEqualTo(1);
      assertExpiresAt(key, deadline);

      // A removal that does not change the hash must not rewrite the entry.
      int writes = modifications.count();
      assertThat(await(pairCache.remove(key, List.of("unknown")))).isEqualTo(0);
      assertThat(modifications.count()).isEqualTo(writes);
      assertExpiresAt(key, deadline);

      assertThat(await(pairCache.get(key))).containsExactly(Map.entry("field2", "value2"));

      // The entry is still removed on the original deadline.
      timeService.advance(LIFESPAN);
      assertThat(rawCache.get(key)).isNull();
   }

   public void testHashPutPreservesExpiration() {
      String key = "hash-put";
      await(pairCache.set(key, Map.entry("field1", "value1")));
      long deadline = expire(key);

      timeService.advance(LIFESPAN / 3);
      assertThat(await(pairCache.set(key, Map.entry("field2", "value2")))).isEqualTo(1);
      assertExpiresAt(key, deadline);

      assertThat(await(pairCache.set(key, Map.entry("field2", "other")))).isEqualTo(0);
      assertExpiresAt(key, deadline);
   }

   public void testHashRemoveAllFieldsRemovesEntry() {
      String key = "hash-remove-all";
      await(pairCache.set(key, Map.entry("field1", "value1")));
      expire(key);

      assertThat(await(pairCache.remove(key, List.of("field1")))).isEqualTo(1);
      assertThat(rawCache.getCacheEntry(key)).isNull();
   }

   public void testSortedSetRemovePreservesExpiration() {
      String key = "sorted-set-remove";
      await(sortedSetCache.addMany(key, List.of(ScoredValue.of(1, "member1"), ScoredValue.of(2, "member2"),
            ScoredValue.of(3, "member3")), SortedSetAddArgs.create().build()));
      long deadline = expire(key);

      timeService.advance(LIFESPAN / 3);
      assertThat(await(sortedSetCache.removeAll(key, List.of("member1")))).isEqualTo(1);
      assertExpiresAt(key, deadline);

      int writes = modifications.count();
      assertThat(await(sortedSetCache.removeAll(key, List.of("unknown")))).isEqualTo(0);
      assertThat(modifications.count()).isEqualTo(writes);
      assertExpiresAt(key, deadline);

      // Removals by score and by index keep the expiration as well.
      assertThat(await(sortedSetCache.removeAll(key, 2d, true, 2d, true))).isEqualTo(1);
      assertExpiresAt(key, deadline);

      assertThat(await(sortedSetCache.addMany(key, List.of(ScoredValue.of(4, "member4")),
            SortedSetAddArgs.create().build()))).isEqualTo(1);
      assertExpiresAt(key, deadline);

      assertThat(await(sortedSetCache.incrementScore(key, 1, "member3", SortedSetAddArgs.create().build())))
            .isEqualTo(4);
      assertExpiresAt(key, deadline);

      assertThat(await(sortedSetCache.pop(key, true, 1))).hasSize(1);
      assertExpiresAt(key, deadline);

      timeService.advance(LIFESPAN);
      assertThat(rawCache.get(key)).isNull();
   }

   public void testListOperationsPreserveExpiration() {
      String key = "list-operations";
      await(listCache.offerLast(key, List.of("e1", "e2", "e3", "e4")));
      long deadline = expire(key);

      timeService.advance(LIFESPAN / 3);
      await(listCache.offerLast(key, "e5"));
      assertExpiresAt(key, deadline);

      assertThat(await(listCache.pollFirst(key, 1))).containsExactly("e1");
      assertExpiresAt(key, deadline);

      assertThat(await(listCache.remove(key, 1, "e2"))).isEqualTo(1);
      assertExpiresAt(key, deadline);

      assertThat(await(listCache.set(key, 0, "other"))).isTrue();
      assertExpiresAt(key, deadline);

      assertThat(await(listCache.insert(key, true, "other", "before"))).isEqualTo(4);
      assertExpiresAt(key, deadline);

      assertThat(await(listCache.rotate(key, false))).isNotNull();
      assertExpiresAt(key, deadline);

      assertThat(await(listCache.trim(key, 0, 1))).isTrue();
      assertExpiresAt(key, deadline);

      timeService.advance(LIFESPAN);
      assertThat(rawCache.get(key)).isNull();
   }

   public void testSetOperationsPreserveExpiration() {
      String key = "set-operations";
      await(setCache.add(key, List.of("e1", "e2", "e3")));
      long deadline = expire(key);

      timeService.advance(LIFESPAN / 3);
      assertThat(await(setCache.add(key, "e4"))).isEqualTo(1);
      assertExpiresAt(key, deadline);

      assertThat(await(setCache.remove(key, "e1"))).isEqualTo(1);
      assertExpiresAt(key, deadline);

      int writes = modifications.count();
      assertThat(await(setCache.remove(key, "unknown"))).isEqualTo(0);
      assertThat(modifications.count()).isEqualTo(writes);
      assertExpiresAt(key, deadline);

      assertThat(await(setCache.pop(key, 1L, true))).hasSize(1);
      assertExpiresAt(key, deadline);

      timeService.advance(LIFESPAN);
      assertThat(rawCache.get(key)).isNull();
   }

   public void testMaxIdleIsPreserved() {
      String key = "max-idle";
      await(pairCache.set(key, Map.entry("field1", "value1"), Map.entry("field2", "value2")));
      Object value = rawCache.get(key);
      rawCache.put(key, value, -1, TimeUnit.MILLISECONDS, MAX_IDLE, TimeUnit.MILLISECONDS);

      assertThat(await(pairCache.remove(key, List.of("field1")))).isEqualTo(1);

      CacheEntry<String, Object> entry = rawCache.getCacheEntry(key);
      assertThat(entry).isNotNull();
      assertThat(entry.getMaxIdle()).isEqualTo(MAX_IDLE);
      assertThat(entry.getLifespan()).isEqualTo(-1);
   }

   public void testImmortalEntriesStayImmortal() {
      String key = "immortal";
      await(pairCache.set(key, Map.entry("field1", "value1"), Map.entry("field2", "value2")));
      await(sortedSetCache.addMany("immortal-sorted-set",
            List.of(ScoredValue.of(1, "member1"), ScoredValue.of(2, "member2")), SortedSetAddArgs.create().build()));

      assertThat(await(pairCache.remove(key, List.of("field1")))).isEqualTo(1);
      assertThat(await(sortedSetCache.removeAll("immortal-sorted-set", List.of("member1")))).isEqualTo(1);

      assertThat(rawCache.getCacheEntry(key).getLifespan()).isEqualTo(-1);
      assertThat(rawCache.getCacheEntry(key).getMaxIdle()).isEqualTo(-1);
      assertThat(rawCache.getCacheEntry("immortal-sorted-set").getLifespan()).isEqualTo(-1);
   }

   public void testReplacingTheWholeValueDiscardsExpiration() {
      String listKey = "replaced-list";
      await(listCache.offerLast(listKey, List.of("e1", "e2")));
      expire(listKey);
      assertThat(await(listCache.replace(listKey, List.of("other")))).isEqualTo(1);
      assertThat(rawCache.getCacheEntry(listKey).getLifespan()).isEqualTo(-1);

      String setKey = "replaced-set";
      await(setCache.add(setKey, List.of("e1", "e2")));
      expire(setKey);
      assertThat(await(setCache.set(setKey, List.of("other")))).isEqualTo(1);
      assertThat(rawCache.getCacheEntry(setKey).getLifespan()).isEqualTo(-1);

      String sortedSetKey = "replaced-sorted-set";
      await(sortedSetCache.addMany(sortedSetKey, List.of(ScoredValue.of(1, "member1")),
            SortedSetAddArgs.create().build()));
      expire(sortedSetKey);
      assertThat(await(sortedSetCache.addMany(sortedSetKey, List.of(ScoredValue.of(2, "member2")),
            SortedSetAddArgs.create().replace().build()))).isEqualTo(1);
      assertThat(rawCache.getCacheEntry(sortedSetKey).getLifespan()).isEqualTo(-1);
   }

   /**
    * Sets an expiration on an existing entry, the same way the RESP {@code EXPIRE} command does.
    *
    * @return the expiration deadline of the entry.
    */
   private long expire(String key) {
      Object value = rawCache.get(key);
      assertThat(value).isNotNull();
      rawCache.put(key, value, LIFESPAN, TimeUnit.MILLISECONDS);

      CacheEntry<String, Object> entry = rawCache.getCacheEntry(key);
      assertThat(entry.getLifespan()).isEqualTo(LIFESPAN);
      return entry.getCreated() + LIFESPAN;
   }

   private void assertExpiresAt(String key, long deadline) {
      CacheEntry<String, Object> entry = rawCache.getCacheEntry(key);
      assertThat(entry).isNotNull();
      assertThat(entry.getLifespan()).isEqualTo(LIFESPAN);
      assertThat(entry.getCreated() + entry.getLifespan()).isEqualTo(deadline);
   }

   @Listener
   public static class ModificationCounter {
      private final AtomicInteger modifications = new AtomicInteger();

      @CacheEntryModified
      public void onModification(CacheEntryModifiedEvent<?, ?> event) {
         if (!event.isPre()) {
            modifications.incrementAndGet();
         }
      }

      int count() {
         return modifications.get();
      }
   }
}
