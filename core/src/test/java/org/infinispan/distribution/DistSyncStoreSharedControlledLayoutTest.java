package org.infinispan.distribution;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.configuration.internal.PrivateCacheConfigurationBuilder;
import org.infinispan.distribution.ch.ConsistentHash;
import org.infinispan.marshall.persistence.impl.MarshalledEntryUtil;
import org.infinispan.persistence.dummy.DummyInMemoryStore;
import org.infinispan.persistence.spi.PersistenceException;
import org.infinispan.remoting.transport.Address;
import org.infinispan.test.TestingUtil;
import org.infinispan.util.ControlledConsistentHashFactory;
import org.testng.annotations.Test;

/**
 * Regression test for #18696: {@code getMagicKey()} assumes that c1 and c2 co-own a segment,
 * which is not guaranteed under a valid consistent hash. This test pins a layout where c1 and
 * c2 never co-own a segment (segment 0 = [c1, c4], segment 1 = [c2, c3]) and runs the
 * stale-store scenario of {@link DistSyncStoreSharedTest#testGetOnlyQueriesCacheOnOwners()},
 * which only needs a key owned by c1 (primary) and not owned by c3.
 */
@Test(groups = "functional", testName = "distribution.DistSyncStoreSharedControlledLayoutTest")
public class DistSyncStoreSharedControlledLayoutTest
      extends BaseDistStoreTest<Object, String, DistSyncStoreSharedControlledLayoutTest> {

   public DistSyncStoreSharedControlledLayoutTest() {
      testRetVals = true;
      shared = true;
      segmented = false;
   }

   @Override
   public Object[] factory() {
      return new Object[] { new DistSyncStoreSharedControlledLayoutTest() };
   }

   @Override
   protected ConfigurationBuilder buildConfiguration() {
      ConfigurationBuilder cfg = super.buildConfiguration();
      // segment 0 -> [c1, c4], segment 1 -> [c2, c3]: c1 and c2 never co-own a segment
      cfg.clustering().hash().numSegments(2);
      cfg.addModule(PrivateCacheConfigurationBuilder.class)
            .consistentHashFactory(new ControlledConsistentHashFactory.Default(new int[][] { { 0, 3 }, { 1, 2 } }));
      return cfg;
   }

   public void testGetOnlyQueriesCacheOnOwners() throws PersistenceException {
      // 1. Assert the controlled layout: 2 segments, 2 owners each, c1 and c2 never co-occur
      ConsistentHash ch = getCacheTopology(c1).getWriteConsistentHash();
      assertEquals(ch.getNumSegments(), 2);
      Address a1 = addressOf(c1), a2 = addressOf(c2);
      for (int s = 0; s < 2; s++) {
         List<Address> owners = ch.locateOwnersForSegment(s);
         assertEquals(owners.size(), 2);
         assertFalse(owners.contains(a1) && owners.contains(a2), "segment " + s + ": " + owners);
      }
      assertEquals(List.of(addressOf(c1), addressOf(c4)), ch.locateOwnersForSegment(0));
      assertEquals(List.of(addressOf(c2), addressOf(c3)), ch.locateOwnersForSegment(1));

      // 2. Select the key with the real property this test needs: owned by c1, not owned by c3
      final MagicKey k = getMagicKeyOwnedByExcluding(c1, c3);
      assertTrue(isOwner(c1, k));
      assertFalse(isOwner(c3, k));

      // 3. Original stale-store scenario of DistSyncStoreSharedTest#testGetOnlyQueriesCacheOnOwners
      final String v1 = "real-data";
      final String v2 = "stale-data";

      // Simulate c3 was by itself and someone wrote a value that is now stale
      DummyInMemoryStore store = TestingUtil.getFirstStore(c3);
      store.write(MarshalledEntryUtil.create(k, v2, c3));

      c1.put(k, v1);

      assertEquals(v1, c3.get(k));
   }
}
