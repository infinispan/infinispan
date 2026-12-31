package org.infinispan.persistence.manager;

import static org.infinispan.persistence.manager.PersistenceManager.AccessMode.BOTH;
import static org.infinispan.test.TestingUtil.extractComponent;
import static org.infinispan.test.TestingUtil.getFirstStore;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.Future;

import org.infinispan.commons.util.IntSet;
import org.infinispan.commons.util.IntSets;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.distribution.ch.KeyPartitioner;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.persistence.spi.MarshallableEntry;
import org.infinispan.persistence.support.DelayStore;
import org.infinispan.test.SingleCacheManagerTest;
import org.infinispan.test.fwk.CleanupAfterMethod;
import org.infinispan.test.fwk.TestCacheManagerFactory;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import io.reactivex.rxjava3.core.Flowable;

/**
 * Tests the publishers of {@link PassivationPersistenceManager} while a passivation is in flight, i.e. while the
 * entry is held in the temporary map because it has left the data container but has not reached the store yet.
 */
@Tag("unit")
@CleanupAfterMethod
public class PassivationPersistenceManagerTest extends SingleCacheManagerTest {

   private static final int NUM_SEGMENTS = 256;

   @Override
   protected EmbeddedCacheManager createCacheManager() throws Exception {
      ConfigurationBuilder cb = new ConfigurationBuilder();
      cb.clustering().hash().numSegments(NUM_SEGMENTS);
      cb.persistence().passivation(true).addStore(DelayStore.ConfigurationBuilder.class);
      return TestCacheManagerFactory.createCacheManager(cb);
   }

   /**
    * An entry that is being passivated must only be published for the segment it belongs to. Publishing it for
    * every segment makes a segment scoped reader, such as conflict resolution or state transfer, believe the
    * entry lives in a segment it does not own.
    */
   @Test
   public void testInFlightPassivationIsOnlyPublishedForItsOwnSegment() throws Exception {
      String key = "k";
      cache.put(key, "v");

      KeyPartitioner keyPartitioner = extractComponent(cache, KeyPartitioner.class);
      int keySegment = keyPartitioner.getSegment(key);
      int otherSegment = (keySegment + 1) % NUM_SEGMENTS;

      PassivationPersistenceManager pm =
            (PassivationPersistenceManager) extractComponent(cache, PersistenceManager.class);
      DelayStore store = getFirstStore(cache);

      store.delayBeforeModification(1);
      Future<Void> eviction = fork(() -> cache.evict(key));
      try {
         eventually(() -> pm.pendingPassivations() == 1);

         assertEquals(List.of(), publishedKeys(pm, IntSets.immutableSet(otherSegment)),
               "The passivating entry must not be published for a segment it does not belong to");
         assertEquals(List.of(key), publishedKeys(pm, IntSets.immutableSet(keySegment)),
               "The passivating entry must still be published for its own segment");

         assertEquals(List.of(), keys(pm, IntSets.immutableSet(otherSegment)),
               "The passivating key must not be published for a segment it does not belong to");
         assertEquals(List.of(key), keys(pm, IntSets.immutableSet(keySegment)),
               "The passivating key must still be published for its own segment");

         // Without a segment restriction the entry is still visible, otherwise it would be lost entirely
         // while the store write is in flight.
         assertTrue(publishedKeys(pm, IntSets.immutableRangeSet(NUM_SEGMENTS)).contains(key));
      } finally {
         store.endDelay();
         eviction.get();
      }
   }

   private List<Object> publishedKeys(PersistenceManager pm, IntSet segments) {
      return Flowable.fromPublisher(pm.publishEntries(segments, null, true, true, BOTH))
            .map(MarshallableEntry::getKey)
            .toList()
            .blockingGet();
   }

   private List<Object> keys(PersistenceManager pm, IntSet segments) {
      return Flowable.<Object>fromPublisher(pm.publishKeys(segments, null, BOTH))
            .toList()
            .blockingGet();
   }
}
