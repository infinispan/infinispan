package org.infinispan.distribution;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.infinispan.Cache;
import org.infinispan.commands.write.RemoveExpiredCommand;
import org.infinispan.commons.time.ControlledTimeService;
import org.infinispan.commons.time.TimeService;
import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.container.entries.CacheEntry;
import org.infinispan.container.entries.InternalCacheEntry;
import org.infinispan.context.Flag;
import org.infinispan.context.InvocationContext;
import org.infinispan.interceptors.BaseCustomAsyncInterceptor;
import org.infinispan.metadata.EmbeddedMetadata;
import org.infinispan.test.MultipleCacheManagersTest;
import org.infinispan.test.TestDataSCI;
import org.infinispan.test.TestingUtil;
import org.infinispan.transaction.LockingMode;
import org.testng.annotations.Test;

/**
 * Tests that operations invoked on a non owner still complete when the L1 copy of the key is expired.
 *
 * @since 16.4
 */
@Test(groups = "functional", testName = "distribution.L1ExpiredEntryTest")
public class L1ExpiredEntryTest extends MultipleCacheManagersTest {

   private static final int NUMBER_OF_NODES = 3;
   private static final int NON_OWNER = 2;
   private static final long L1_LIFESPAN = TimeUnit.MINUTES.toMillis(10);
   private static final long ENTRY_LIFESPAN = TimeUnit.MINUTES.toMillis(30);
   private static final long REMOTE_TIMEOUT = TimeUnit.SECONDS.toMillis(10);
   /**
    * An operation that has to go remote completes in a few milliseconds. Anything longer than this means the
    * invocation is waiting for the expiration removal it started itself, which only unblocks, if ever, after the
    * remote timeout.
    */
   private static final long MAX_OPERATION_SECONDS = 5;

   private final List<ControlledTimeService> timeServices = new ArrayList<>(NUMBER_OF_NODES);

   @Override
   public Object[] factory() {
      return new Object[]{
            new L1ExpiredEntryTest().transactional(true).lockingMode(LockingMode.OPTIMISTIC),
            new L1ExpiredEntryTest().transactional(true).lockingMode(LockingMode.PESSIMISTIC),
            new L1ExpiredEntryTest().transactional(false),
      };
   }

   @Override
   protected void createCacheManagers() throws Throwable {
      ConfigurationBuilder builder = new ConfigurationBuilder();
      builder.clustering().cacheMode(CacheMode.DIST_SYNC)
            .remoteTimeout(REMOTE_TIMEOUT)
            .hash().numOwners(2);
      builder.clustering().l1().enable().lifespan(L1_LIFESPAN);
      builder.transaction().transactionMode(transactionMode()).lockingMode(lockingMode);
      // The reaper would remove the expired entries on its own, we want the operations to find them
      builder.expiration().disableReaper();

      createCluster(TestDataSCI.INSTANCE, builder, NUMBER_OF_NODES);
      waitForClusterToForm();
      injectTimeServices();
   }

   private void injectTimeServices() {
      timeServices.clear();
      for (int i = 0; i < NUMBER_OF_NODES; ++i) {
         ControlledTimeService timeService = new ControlledTimeService();
         TestingUtil.replaceComponent(manager(i), TimeService.class, timeService, true);
         timeServices.add(timeService);
      }
   }

   public void testReadWithExpiredL1Entry() throws Exception {
      MagicKey key = new MagicKey("read", cache(0), cache(1));
      cache(0).put(key, "value");

      expireL1Entry(key);

      Future<Object> read = fork(() -> cache(NON_OWNER).get(key));
      assertEquals("value", read.get(MAX_OPERATION_SECONDS, TimeUnit.SECONDS));

      // The entry is immortal on the owners, only its L1 copy expired
      assertEquals("value", cache(0).get(key));
      assertEquals("value", cache(1).get(key));
      assertNotExpired(l1Entry(key));
   }

   public void testReadEntryWithExpiredL1Entry() throws Exception {
      MagicKey key = new MagicKey("read-entry", cache(0), cache(1));
      cache(0).put(key, "value");

      expireL1Entry(key);

      Future<CacheEntry<Object, Object>> read = fork(() -> cache(NON_OWNER).getAdvancedCache().getCacheEntry(key));
      CacheEntry<Object, Object> entry = read.get(MAX_OPERATION_SECONDS, TimeUnit.SECONDS);
      assertNotNull(entry);
      assertEquals("value", entry.getValue());
   }

   /**
    * A peek returns an entry this node considers expired on purpose, as documented on
    * {@link org.infinispan.AdvancedCache#peek(Object)}, and it leaves the data container untouched. The expired L1
    * copy is no exception: the read must not drop it or go to an owner for it.
    */
   public void testPeekWithExpiredL1Entry() throws Exception {
      MagicKey key = new MagicKey("peek", cache(0), cache(1));
      cache(0).put(key, "value");

      expireL1Entry(key);
      // Updates the owners without invalidating the L1 copy, so that the stale value can be told apart
      updateOwnersLocally(key, "new-value");

      Future<CacheEntry<Object, Object>> peek = fork(() -> cache(NON_OWNER).getAdvancedCache().peek(key));
      CacheEntry<Object, Object> entry = peek.get(MAX_OPERATION_SECONDS, TimeUnit.SECONDS);
      assertNotNull(entry);
      assertEquals("value", entry.getValue());
      // The peek left the expired copy in place, only the reaper removes it
      assertNotNull(l1Entry(key));
   }

   /**
    * The expired L1 copy is dropped by the read itself, so it does not stay in memory until the reaper runs. The
    * read is local, so nothing can replace the copy and the removal is the only thing that can clear it.
    */
   public void testExpiredL1EntryIsDroppedByLocalRead() {
      MagicKey key = new MagicKey("drop", cache(0), cache(1));
      cache(0).put(key, "value");

      expireL1Entry(key);

      assertNull(cache(NON_OWNER).getAdvancedCache().withFlags(Flag.SKIP_REMOTE_LOOKUP).get(key));
      assertNull(l1Entry(key));

      // The copy was dropped locally, the entry is untouched on its owners
      assertEquals("value", cache(0).get(key));
      assertEquals("value", cache(1).get(key));
   }

   public void testGetAllWithExpiredL1Entry() throws Exception {
      MagicKey key = new MagicKey("get-all", cache(0), cache(1));
      cache(0).put(key, "value");

      expireL1Entry(key);

      Future<Map<Object, Object>> read = fork(() -> cache(NON_OWNER).getAdvancedCache().getAll(Collections.singleton(key)));
      assertEquals(Collections.singletonMap(key, "value"), read.get(MAX_OPERATION_SECONDS, TimeUnit.SECONDS));
   }

   public void testReadWithEntryExpiredEverywhere() throws Exception {
      MagicKey key = new MagicKey("read-expired", cache(0), cache(1));
      cache(0).put(key, "value", ENTRY_LIFESPAN, TimeUnit.MILLISECONDS);

      // Caches the value in L1 on the non owner, its lifespan is capped by the L1 lifespan
      assertEquals("value", cache(NON_OWNER).get(key));
      advanceTimeOnAllNodes(ENTRY_LIFESPAN + 1);

      Future<Object> read = fork(() -> cache(NON_OWNER).get(key));
      assertNull(read.get(MAX_OPERATION_SECONDS, TimeUnit.SECONDS));

      // The owner reads run in a fork as well, so that the deadline covers them instead of the remote timeout
      Future<Object> firstOwnerRead = fork(() -> cache(0).get(key));
      assertNull(firstOwnerRead.get(MAX_OPERATION_SECONDS, TimeUnit.SECONDS));
      Future<Object> secondOwnerRead = fork(() -> cache(1).get(key));
      assertNull(secondOwnerRead.get(MAX_OPERATION_SECONDS, TimeUnit.SECONDS));

      eventually(() -> l1Entry(key) == null);
   }

   public void testPutWithExpiredL1Entry() throws Exception {
      MagicKey key = new MagicKey("put", cache(0), cache(1));
      cache(0).put(key, "value");

      expireL1Entry(key);

      Future<Object> put = fork(() -> cache(NON_OWNER).put(key, "other-value"));
      assertEquals("value", put.get(MAX_OPERATION_SECONDS, TimeUnit.SECONDS));

      assertEquals("other-value", cache(0).get(key));
      assertEquals("other-value", cache(1).get(key));
   }

   public void testRemoveWithExpiredL1Entry() throws Exception {
      MagicKey key = new MagicKey("remove", cache(0), cache(1));
      cache(0).put(key, "value");

      expireL1Entry(key);

      Future<Object> remove = fork(() -> cache(NON_OWNER).remove(key));
      assertEquals("value", remove.get(MAX_OPERATION_SECONDS, TimeUnit.SECONDS));

      assertNull(cache(0).get(key));
      assertNull(cache(1).get(key));
      assertNull(l1Entry(key));
   }

   public void testComputeIfPresentWithExpiredL1Entry() throws Exception {
      MagicKey key = new MagicKey("compute", cache(0), cache(1));
      cache(0).put(key, "value");

      expireL1Entry(key);

      Future<Object> compute = fork(() -> cache(NON_OWNER).computeIfPresent(key, (k, v) -> v + "-computed"));
      assertEquals("value-computed", compute.get(MAX_OPERATION_SECONDS, TimeUnit.SECONDS));

      assertEquals("value-computed", cache(0).get(key));
      assertEquals("value-computed", cache(1).get(key));
   }

   /**
    * The entry expires on the owners while the non owner still considers its L1 copy valid, the owners have to
    * invalidate it.
    */
   public void testExpirationOnOwnerInvalidatesL1Copy() {
      MagicKey key = new MagicKey("invalidate", cache(0), cache(1));
      cache(0).put(key, "value", ENTRY_LIFESPAN, TimeUnit.MILLISECONDS);

      assertEquals("value", cache(NON_OWNER).get(key));
      assertNotNull(l1Entry(key));

      // Only the owners see the entry as expired
      timeServices.get(0).advance(ENTRY_LIFESPAN + 1);
      timeServices.get(1).advance(ENTRY_LIFESPAN + 1);

      assertNull(cache(0).get(key));

      eventually(() -> l1Entry(key) == null);
   }

   /**
    * An owner updating the key invalidates the L1 copy on the non owner, where that copy is already expired. The
    * invalidation drops it without starting a cluster wide expiration removal: that removal carries the L1
    * lifespan, so the owners reject it, and it needs the lock the owner is holding for the very write that is
    * waiting for this invalidation.
    */
   public void testInvalidationOfExpiredL1Entry() throws Exception {
      MagicKey key = new MagicKey("invalidate-expired", cache(0), cache(1));
      cache(0).put(key, "value");

      expireL1Entry(key);
      AtomicInteger removeExpiredCommands = countRemoveExpiredCommands(cache(NON_OWNER));

      Future<Object> put = fork(() -> cache(0).put(key, "other-value"));
      assertEquals("value", put.get(MAX_OPERATION_SECONDS, TimeUnit.SECONDS));

      // The reaper is disabled, the invalidation is the only thing that can remove the copy
      eventually(() -> l1Entry(key) == null, MAX_OPERATION_SECONDS, TimeUnit.SECONDS);
      assertEquals(0, removeExpiredCommands.get());

      Future<Object> read = fork(() -> cache(NON_OWNER).get(key));
      assertEquals("other-value", read.get(MAX_OPERATION_SECONDS, TimeUnit.SECONDS));
   }

   /**
    * Counts the {@link RemoveExpiredCommand}s the cache starts, so that a test can tell a plain L1 removal apart
    * from a cluster wide expiration of the key.
    */
   private AtomicInteger countRemoveExpiredCommands(Cache<Object, Object> cache) {
      AtomicInteger counter = new AtomicInteger();
      TestingUtil.extractInterceptorChain(cache).addInterceptor(new BaseCustomAsyncInterceptor() {
         @Override
         public Object visitRemoveExpiredCommand(InvocationContext ctx, RemoveExpiredCommand command) {
            counter.incrementAndGet();
            return invokeNext(ctx, command);
         }
      }, 0);
      return counter;
   }

   /**
    * Caches the key in L1 on the non owner and then moves its clock past the L1 lifespan, so that only the L1 copy
    * is expired.
    */
   private void expireL1Entry(MagicKey key) {
      assertEquals("value", cache(NON_OWNER).get(key));
      assertNotNull(l1Entry(key));

      timeServices.get(NON_OWNER).advance(L1_LIFESPAN + 1);
      assertTrue(l1Entry(key).isExpired(timeServices.get(NON_OWNER).wallClockTime()));
   }

   /**
    * Writes the value straight into the data container of both owners, so that no invalidation is sent and the L1
    * copy on the non owner is left in place and becomes stale.
    */
   private void updateOwnersLocally(MagicKey key, String value) {
      for (int i = 0; i < NON_OWNER; ++i) {
         cache(i).getAdvancedCache().getDataContainer().put(key, value, new EmbeddedMetadata.Builder().build());
      }
      assertNotNull(l1Entry(key));
   }

   private void advanceTimeOnAllNodes(long milliseconds) {
      timeServices.forEach(timeService -> timeService.advance(milliseconds));
   }

   private InternalCacheEntry<Object, Object> l1Entry(MagicKey key) {
      return cache(NON_OWNER).getAdvancedCache().getDataContainer().peek(key);
   }

   private void assertNotExpired(InternalCacheEntry<Object, Object> entry) {
      assertNotNull(entry);
      assertTrue(!entry.canExpire() || !entry.isExpired(timeServices.get(NON_OWNER).wallClockTime()));
   }
}
