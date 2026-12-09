package org.infinispan.counter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.infinispan.counter.api.CounterConfiguration;
import org.infinispan.counter.api.CounterType;
import org.infinispan.counter.impl.BaseCounterTest;
import org.infinispan.counter.impl.CounterModuleLifecycle;
import org.infinispan.manager.EmbeddedCacheManager;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Tests the lazy cache creation
 *
 * @author Pedro Ruivo
 * @since 9.2
 */
@Tag("functional")
public class EagerCacheStartTest extends BaseCounterTest {

   @Test
   public void testLazyStart() {
      for (EmbeddedCacheManager manager : cacheManagers) {
         assertTrue(manager.isRunning(CounterModuleLifecycle.COUNTER_CACHE_NAME));
      }
      counterManager(0).defineCounter("some-counter", CounterConfiguration.builder(CounterType.WEAK).build());
      assertEquals(0, counterManager(0).getWeakCounter("some-counter").getValue());
   }

   @Override
   protected int clusterSize() {
      return 3;
   }

}
