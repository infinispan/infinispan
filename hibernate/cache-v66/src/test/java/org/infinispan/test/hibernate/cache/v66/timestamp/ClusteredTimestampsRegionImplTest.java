package org.infinispan.test.hibernate.cache.v66.timestamp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.Properties;

import org.infinispan.AdvancedCache;
import org.infinispan.commands.CommandInvocationId;
import org.infinispan.commons.time.ControlledTimeService;
import org.infinispan.hibernate.cache.v6.impl.ClusteredTimestampsRegionImpl;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.notifications.cachelistener.event.Event;
import org.infinispan.notifications.cachelistener.event.impl.EventImpl;
import org.infinispan.remoting.transport.Address;
import org.infinispan.test.TestingUtil;
import org.infinispan.test.fwk.TestCacheManagerFactory;
import org.infinispan.test.hibernate.cache.commons.util.TestRegionFactory;
import org.infinispan.test.hibernate.cache.v66.util.TestInfinispanRegionFactory;
import org.infinispan.testing.TestResourceTracker;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * How {@link ClusteredTimestampsRegionImpl} merges update timestamps written by other nodes. The events are delivered
 * directly, so that the order is deterministic, including orders that asynchronous replication produces only rarely.
 */
public class ClusteredTimestampsRegionImplTest {

   private static final String SPACE = "Person";
   private static final long TIMEOUT = 60000;

   private final ControlledTimeService timeService = new ControlledTimeService();
   private EmbeddedCacheManager cacheManager;
   private AdvancedCache<Object, Object> cache;
   private ClusteredTimestampsRegionImpl region;

   @Before
   public void setUp() {
      TestResourceTracker.testStarted(getClass().getSimpleName());
      cacheManager = TestCacheManagerFactory.createClusteredCacheManager();
      cache = cacheManager.getCache().getAdvancedCache();
      Properties properties = new Properties();
      properties.put(TestRegionFactory.TIME_SERVICE, timeService);
      region = new ClusteredTimestampsRegionImpl(cache, "timestamps", new TestInfinispanRegionFactory(properties));
   }

   @After
   public void tearDown() {
      try {
         if (region != null) {
            region.destroy();
         }
         TestingUtil.killCacheManagers(cacheManager);
      } finally {
         TestResourceTracker.testFinished(getClass().getSimpleName());
      }
   }

   @Test
   public void testRemoteInvalidationReplacesPendingPreInvalidation() {
      long now = timeService.wallClockTime();
      remoteWrite(now + TIMEOUT);
      assertLastUpdate(now + TIMEOUT);

      remoteWrite(now);
      assertLastUpdate(now);
   }

   @Test
   public void testRemotePreInvalidationReplacesCommittedTimestamp() {
      long now = timeService.wallClockTime();
      remoteWrite(now - 10);
      remoteWrite(now + TIMEOUT);
      assertLastUpdate(now + TIMEOUT);
   }

   @Test
   public void testLaterRemoteTimestampReplacesEarlierOne() {
      long now = timeService.wallClockTime();
      remoteWrite(now - 20);
      remoteWrite(now - 10);
      assertLastUpdate(now - 10);
   }

   @Test
   public void testDelayedRemoteTimestampDoesNotReplaceLaterOne() {
      long now = timeService.wallClockTime();
      remoteWrite(now - 10);
      remoteWrite(now - 20);
      assertLastUpdate(now - 10);
   }

   @Test
   public void testDelayedRemoteTimestampDoesNotReplaceExpiredPreInvalidation() {
      long now = timeService.wallClockTime();
      remoteWrite(now + TIMEOUT);
      // The pre-invalidation timeout elapsed, so this is now an ordinary timestamp in the past.
      timeService.advance(TIMEOUT);
      remoteWrite(now);
      assertLastUpdate(now + TIMEOUT);
   }

   @Test
   public void testDelayedTimestampDoesNotReplacePendingPreInvalidation() {
      long now = timeService.wallClockTime();
      remoteWrite(now + TIMEOUT);
      // Written before the transaction that is still in progress started, so it must not cancel its pre-invalidation.
      remoteWrite(now - 10);
      assertLastUpdate(now + TIMEOUT);
   }

   @Test
   public void testDelayedPreInvalidationIsKept() {
      long now = timeService.wallClockTime();
      timeService.advance(5);
      // The invalidation arrives before the pre-invalidation the same transaction wrote 5 ms earlier. The
      // pre-invalidation cannot be told apart from one of a transaction still in progress, so queries miss until it
      // expires rather than risk serving stale results.
      remoteWrite(now + 5);
      remoteWrite(now + TIMEOUT);
      assertLastUpdate(now + TIMEOUT);
   }

   @Test
   public void testInvalidationFromNodeWithClockAheadReplacesPreInvalidation() {
      long now = timeService.wallClockTime();
      // The writing node's clock is 5 ms ahead, so the invalidation is still in the future here.
      remoteWrite(now + 5 + TIMEOUT);
      remoteWrite(now + 5);
      assertLastUpdate(now + 5);
   }

   @Test
   public void testInvalidationFromNodeWithClockBehindReplacesPreInvalidation() {
      long now = timeService.wallClockTime();
      remoteWrite(now - 5 + TIMEOUT);
      // The invalidation is older than a query cached here in the last 5 ms, so this node's time is used instead.
      remoteWrite(now - 5);
      assertLastUpdate(now);
   }

   @Test
   public void testDelayedPairDoesNotUndoNewerInvalidation() {
      long now = timeService.wallClockTime();
      // A newer transaction pre-invalidates and completes, then the pair of an older one arrives late.
      remoteWrite(now - 6 + TIMEOUT);
      remoteWrite(now - 5);
      assertLastUpdate(now);
      remoteWrite(now - 30 + TIMEOUT);
      remoteWrite(now - 25);
      assertLastUpdate(now);
   }

   @Test
   public void testClockSkewBeyondHalfTheTimeoutKeepsLargerTimestamp() {
      long now = timeService.wallClockTime();
      long ahead = TIMEOUT / 2 + 1;
      // The invalidation is indistinguishable from a pre-invalidation, so it does not replace the pending one.
      remoteWrite(now + ahead + TIMEOUT);
      remoteWrite(now + ahead);
      assertLastUpdate(now + ahead + TIMEOUT);
   }

   @Test
   public void testInvalidationOfLongRunningTransactionKeepsPreInvalidation() {
      long now = timeService.wallClockTime();
      remoteWrite(now + TIMEOUT);
      // After more than half the timeout, the pre-invalidation is no longer recognised as pending. Queries miss until
      // it expires, at most half the timeout later.
      timeService.advance(TIMEOUT / 2);
      remoteWrite(now + TIMEOUT / 2);
      assertLastUpdate(now + TIMEOUT);
   }

   @Test
   public void testDelayedTimestampAfterCompletedPreInvalidation() {
      long now = timeService.wallClockTime();
      remoteWrite(now - 100 + TIMEOUT);
      remoteWrite(now + 5);
      assertLastUpdate(now + 5);
      // A completion written before the last one must not lower the timestamp and revive cached results.
      remoteWrite(now - 20);
      assertLastUpdate(now + 5);
   }

   @Test
   public void testInvalidationsOfConcurrentTransactions() {
      long now = timeService.wallClockTime();
      // Transactions on two nodes pre-invalidate the same table, then complete one after the other.
      remoteWrite(now + TIMEOUT);
      timeService.advance(5);
      remoteWrite(now + 5 + TIMEOUT);
      assertLastUpdate(now + 5 + TIMEOUT);

      // Either transaction may complete first, so neither completion lowers the timestamp: queries miss until the
      // larger pre-invalidation expires.
      timeService.advance(5);
      remoteWrite(now + 10);
      assertLastUpdate(now + 5 + TIMEOUT);
      timeService.advance(5);
      remoteWrite(now + 15);
      assertLastUpdate(now + 5 + TIMEOUT);

      // Once it is no longer pending, the next pre-invalidation can be completed again.
      timeService.advance(TIMEOUT);
      long later = timeService.wallClockTime();
      remoteWrite(later + TIMEOUT);
      remoteWrite(later);
      assertLastUpdate(later);
   }

   @Test
   public void testLocalWriteReplacesRemoteTimestamp() {
      long now = timeService.wallClockTime();
      remoteWrite(now - 10);
      region.putIntoCache(SPACE, now + TIMEOUT, null);
      assertLastUpdate(now + TIMEOUT);

      region.putIntoCache(SPACE, now, null);
      assertLastUpdate(now);
   }

   @Test
   public void testIgnoresLocalAndPreEvents() {
      long now = timeService.wallClockTime();
      region.nodeModified(event(now, false, true));
      region.nodeModified(event(now, true, false));
      assertNull(region.getFromCache(SPACE, null));

      remoteWrite(now + TIMEOUT);
      region.nodeModified(event(now, false, true));
      region.nodeModified(event(now, true, false));
      assertLastUpdate(now + TIMEOUT);
   }

   @Test
   public void testEqualPreInvalidationsRemainPending() {
      long now = timeService.wallClockTime();
      remoteWrite(now + TIMEOUT);
      remoteWrite(now + TIMEOUT);
      timeService.advance(1);
      remoteWrite(now + 1);
      assertLastUpdate(now + TIMEOUT);
   }

   @Test
   public void testOverlapAfterHalfTimeoutRemainsPending() {
      remoteWrite(timeService.wallClockTime() + TIMEOUT);
      timeService.advance(TIMEOUT / 2 + 1000);
      long now = timeService.wallClockTime();
      remoteWrite(now + TIMEOUT);
      timeService.advance(1);
      remoteWrite(now + 1);
      assertLastUpdate(now + TIMEOUT);
   }

   @Test
   public void testBackupNotificationIgnoresOnlyOwnWrites() {
      long now = timeService.wallClockTime();
      EventImpl<Object, Object> own = event(now, false, false);
      own.setSource(CommandInvocationId.generateId(cacheManager.getAddress()));
      region.nodeModified(own);
      assertNull(region.getFromCache(SPACE, null));

      EventImpl<Object, Object> peer = event(now, false, false);
      peer.setSource(CommandInvocationId.generateId(Address.random()));
      region.nodeModified(peer);
      assertLastUpdate(now);
   }

   private void remoteWrite(long timestamp) {
      region.nodeModified(event(timestamp, false, false));
   }

   private EventImpl<Object, Object> event(long timestamp, boolean pre, boolean originLocal) {
      EventImpl<Object, Object> event = EventImpl.createEvent(cache, Event.Type.CACHE_ENTRY_MODIFIED);
      event.setPre(pre);
      event.setOriginLocal(originLocal);
      event.setKey(SPACE);
      event.setValue(timestamp);
      return event;
   }

   private void assertLastUpdate(long expected) {
      assertEquals(expected, region.getFromCache(SPACE, null));
   }
}
