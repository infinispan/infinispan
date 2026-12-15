package org.infinispan.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.infinispan.Cache;
import org.infinispan.cache.impl.AbstractDelegatingCache;
import org.infinispan.cache.impl.SimpleCacheImpl;
import org.infinispan.commons.time.ControlledTimeService;
import org.infinispan.commons.time.TimeService;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.configuration.cache.StorageType;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.test.SingleCacheManagerTest;
import org.infinispan.test.TestingUtil;
import org.infinispan.test.fwk.TestCacheManagerFactory;
import org.testng.annotations.Test;

/**
 * Updates to an existing key in a simple cache backed by off-heap storage.
 * <p>
 * Off-heap keeps a serialized copy of every entry, so the entry a data container hands to a compute action is
 * deserialized from native memory and detached from what is stored. Updating an existing key used to mutate that
 * detached entry and return the very same instance, which the container takes for "nothing changed", so the write
 * was silently discarded and the key kept its previous value. Heap storage hid the defect, because there the entry
 * handed out is the stored object.
 *
 * @see <a href="https://github.com/infinispan/infinispan/issues/18739">#18739</a>
 */
@Test(groups = "functional", testName = "api.SimpleCacheOffHeapTest")
public class SimpleCacheOffHeapTest extends SingleCacheManagerTest {

   private static final String CACHE_NAME = "offHeapSimpleCache";

   private final ControlledTimeService timeService = new ControlledTimeService();

   @Override
   protected EmbeddedCacheManager createCacheManager() throws Exception {
      EmbeddedCacheManager cm = TestCacheManagerFactory.createCacheManager();
      TestingUtil.replaceComponent(cm, TimeService.class, timeService, true);
      ConfigurationBuilder cb = new ConfigurationBuilder();
      cb.simpleCache(true);
      cb.memory().storage(StorageType.OFF_HEAP);
      cache = cm.createCache(CACHE_NAME, cb.build());
      // The encoding layer must stay in place: off-heap stores WrappedBytes, not the user objects.
      assertInstanceOf(SimpleCacheImpl.class, AbstractDelegatingCache.unwrapCache(cache));
      return cm;
   }

   public void testPutOverwritesExistingValue() {
      Cache<Object, Object> c = cache;
      assertNull(c.put("key", "one"));
      assertEquals("one", c.get("key"));

      assertEquals("one", c.put("key", "uno"));
      assertEquals("uno", c.get("key"));
      assertEquals(1, c.size());
   }

   public void testReplaceOverwritesExistingValue() {
      Cache<Object, Object> c = cache;
      c.put("key", "one");

      assertEquals("one", c.replace("key", "uno"));
      assertEquals("uno", c.get("key"));

      assertTrue(c.replace("key", "uno", "dos"));
      assertEquals("dos", c.get("key"));

      assertFalse(c.replace("key", "not-the-value", "tres"));
      assertEquals("dos", c.get("key"));
      assertEquals(1, c.size());
   }

   public void testComputeOverwritesExistingValue() {
      Cache<Object, Object> c = cache;
      c.put("key", "one");

      assertEquals("uno", c.compute("key", (k, v) -> "uno"));
      assertEquals("uno", c.get("key"));

      assertEquals("dos", c.computeIfPresent("key", (k, v) -> "dos"));
      assertEquals("dos", c.get("key"));
      assertEquals(1, c.size());
   }

   public void testMergeOverwritesExistingValue() {
      Cache<Object, Object> c = cache;
      c.put("key", "one");

      assertEquals("one-uno", c.merge("key", "uno", (oldValue, newValue) -> oldValue + "-" + newValue));
      assertEquals("one-uno", c.get("key"));
      assertEquals(1, c.size());
   }

   public void testPutAllOverwritesExistingValue() {
      Cache<Object, Object> c = cache;
      c.put("key", "one");

      c.putAll(Map.of("key", "uno"));

      assertEquals("uno", c.get("key"));
      assertEquals(1, c.size());
   }

   public void testReplaceAllOverwritesExistingValues() {
      Cache<Object, Object> c = cache;
      c.putAll(Map.of("key-1", "one", "key-2", "two"));

      c.replaceAll((key, value) -> key + ":" + value);

      assertEquals("key-1:one", c.get("key-1"));
      assertEquals("key-2:two", c.get("key-2"));
      assertEquals(2, c.size());
   }

   public void testOverwriteRestartsLifespan() {
      Cache<Object, Object> c = cache;
      c.put("key", "one", 1000, TimeUnit.MILLISECONDS);
      timeService.advance(600);
      assertEquals("one", c.get("key"));

      assertEquals("one", c.put("key", "uno", 1000, TimeUnit.MILLISECONDS));
      timeService.advance(600);
      // The original lifespan has elapsed, but the replacement is still live.
      assertEquals("uno", c.get("key"));

      timeService.advance(401);
      assertNull(c.get("key"));
   }

   public void testPutIfAbsentKeepsExistingValue() {
      Cache<Object, Object> c = cache;
      c.put("key", "one");

      assertEquals("one", c.putIfAbsent("key", "uno"));
      assertEquals("one", c.get("key"));
      assertEquals(1, c.size());
   }

   public void testRepeatedOverwritesKeepTheLastValue() {
      Cache<Object, Object> c = cache;
      c.put("key", "value-0");
      for (int i = 1; i <= 50; i++) {
         assertEquals("value-" + (i - 1), c.put("key", "value-" + i));
      }

      assertEquals("value-50", c.get("key"));
      assertEquals(1, c.size());
   }

   public void testRemoveAfterOverwrite() {
      Cache<Object, Object> c = cache;
      c.put("key", "one");
      c.put("key", "uno");

      assertEquals("uno", c.remove("key"));
      assertNull(c.get("key"));
      assertEquals(0, c.size());
   }
}
