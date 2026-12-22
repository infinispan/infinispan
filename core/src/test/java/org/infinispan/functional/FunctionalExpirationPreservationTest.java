package org.infinispan.functional;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.infinispan.functional.FunctionalTestUtils.await;

import java.util.Optional;

import org.infinispan.Cache;
import org.infinispan.commons.time.ControlledTimeService;
import org.infinispan.commons.time.TimeService;
import org.infinispan.container.entries.CacheEntry;
import org.infinispan.functional.impl.EntryViews;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.test.SingleCacheManagerTest;
import org.infinispan.test.TestingUtil;
import org.infinispan.test.fwk.TestCacheManagerFactory;
import org.testng.annotations.Test;

/**
 * Tests {@link EntryViews#setPreservingExpiration(EntryView.ReadWriteEntryView, Object)} and the meta parameter
 * interoperability with entries written through the {@link org.infinispan.Cache} API.
 */
@Test(groups = "functional", testName = "functional.FunctionalExpirationPreservationTest")
public class FunctionalExpirationPreservationTest extends SingleCacheManagerTest {

   private static final long LIFESPAN = 10_000;
   private static final long MAX_IDLE = 5_000;

   private final ControlledTimeService timeService = new ControlledTimeService();

   private Cache<String, String> stringCache;

   @Override
   protected EmbeddedCacheManager createCacheManager() throws Exception {
      EmbeddedCacheManager cm = TestCacheManagerFactory.createCacheManager(false);
      TestingUtil.replaceComponent(cm, TimeService.class, timeService, true);
      cm.start();
      cache = cm.getCache();
      stringCache = cm.getCache();
      return cm;
   }

   public void testLifespanIsReadFromEntriesWrittenWithTheCacheApi() {
      stringCache.put("read-lifespan", "v", LIFESPAN, MILLISECONDS);

      Optional<MetaParam.MetaLifespan> lifespan = await(readOnlyMap()
            .eval("read-lifespan", view -> view.findMetaParam(MetaParam.MetaLifespan.class)));
      assertThat(lifespan).isEqualTo(Optional.of(new MetaParam.MetaLifespan(LIFESPAN)));

      stringCache.put("read-max-idle", "v", -1, MILLISECONDS, MAX_IDLE, MILLISECONDS);
      Optional<MetaParam.MetaMaxIdle> maxIdle = await(readOnlyMap()
            .eval("read-max-idle", view -> view.findMetaParam(MetaParam.MetaMaxIdle.class)));
      assertThat(maxIdle).isEqualTo(Optional.of(new MetaParam.MetaMaxIdle(MAX_IDLE)));

      stringCache.put("read-immortal", "v");
      Optional<MetaParam.MetaLifespan> immortal = await(readOnlyMap()
            .eval("read-immortal", view -> view.findMetaParam(MetaParam.MetaLifespan.class)));
      assertThat(immortal).isEmpty();
   }

   public void testUpdateKeepsLifespanAndDeadline() {
      String key = "preserve-lifespan";
      stringCache.put(key, "v", LIFESPAN, MILLISECONDS);
      long deadline = deadline(key);

      // Several updates spread over the lifetime of the entry must not postpone the deadline.
      for (int i = 0; i < 3; i++) {
         timeService.advance(LIFESPAN / 4);
         update(key, "v" + i);
         assertThat(stringCache.get(key)).isEqualTo("v" + i);
         assertThat(stringCache.getAdvancedCache().getCacheEntry(key).getLifespan()).isEqualTo(LIFESPAN);
         assertThat(deadline(key)).isEqualTo(deadline);
      }

      timeService.advance(LIFESPAN);
      assertThat(stringCache.get(key)).isNull();
   }

   public void testUpdateKeepsMaxIdle() {
      String key = "preserve-max-idle";
      stringCache.put(key, "v", -1, MILLISECONDS, MAX_IDLE, MILLISECONDS);

      update(key, "v1");

      CacheEntry<String, String> entry = stringCache.getAdvancedCache().getCacheEntry(key);
      assertThat(entry.getMaxIdle()).isEqualTo(MAX_IDLE);
      assertThat(entry.getLifespan()).isEqualTo(-1);

      timeService.advance(MAX_IDLE + 1);
      assertThat(stringCache.get(key)).isNull();
   }

   public void testUpdateKeepsImmortalEntriesImmortal() {
      String key = "immortal";
      stringCache.put(key, "v");

      update(key, "v1");

      CacheEntry<String, String> entry = stringCache.getAdvancedCache().getCacheEntry(key);
      assertThat(entry.getValue()).isEqualTo("v1");
      assertThat(entry.getLifespan()).isEqualTo(-1);
      assertThat(entry.getMaxIdle()).isEqualTo(-1);
   }

   public void testUpdateCreatesEntryWithoutExpirationWhenMissing() {
      String key = "missing";

      update(key, "v");

      CacheEntry<String, String> entry = stringCache.getAdvancedCache().getCacheEntry(key);
      assertThat(entry.getValue()).isEqualTo("v");
      assertThat(entry.getLifespan()).isEqualTo(-1);
   }

   public void testExpirationSetAfterUpdateIsApplied() {
      String key = "expire-after-update";
      stringCache.put(key, "v", LIFESPAN, MILLISECONDS);

      timeService.advance(LIFESPAN / 2);
      update(key, "v1");

      // A new expiration replaces the preserved one, restarting the deadline.
      stringCache.put(key, "v2", LIFESPAN, MILLISECONDS);
      assertThat(deadline(key)).isEqualTo(timeService.wallClockTime() + LIFESPAN);

      timeService.advance(LIFESPAN / 2);
      assertThat(stringCache.get(key)).isEqualTo("v2");
      timeService.advance(LIFESPAN / 2 + 1);
      assertThat(stringCache.get(key)).isNull();
   }

   private void update(String key, String value) {
      Boolean updated = await(FunctionalMap.create(stringCache.getAdvancedCache()).toReadWriteMap()
            .eval(key, view -> {
               EntryViews.setPreservingExpiration(view, value);
               return Boolean.TRUE;
            }));
      assertThat(updated).isTrue();
   }

   private FunctionalMap.ReadOnlyMap<String, String> readOnlyMap() {
      return FunctionalMap.create(stringCache.getAdvancedCache()).toReadOnlyMap();
   }

   private long deadline(String key) {
      CacheEntry<String, String> entry = stringCache.getAdvancedCache().getCacheEntry(key);
      return entry.getCreated() + entry.getLifespan();
   }
}
