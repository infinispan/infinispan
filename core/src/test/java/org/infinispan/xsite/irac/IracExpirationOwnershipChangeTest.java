package org.infinispan.xsite.irac;

import static org.infinispan.test.TestingUtil.extractComponent;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.infinispan.Cache;
import org.infinispan.commands.RequestUUID;
import org.infinispan.commands.irac.IracStateResponseCommand;
import org.infinispan.commons.marshall.Marshaller;
import org.infinispan.commons.time.ControlledTimeService;
import org.infinispan.commons.time.TimeService;
import org.infinispan.commons.util.IntSets;
import org.infinispan.configuration.cache.BackupConfiguration;
import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.configuration.global.GlobalConfigurationBuilder;
import org.infinispan.configuration.internal.PrivateCacheConfigurationBuilder;
import org.infinispan.container.impl.InternalDataContainer;
import org.infinispan.container.versioning.irac.IracTombstoneManager;
import org.infinispan.distribution.DistributionInfo;
import org.infinispan.distribution.DistributionManager;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.metadata.impl.IracMetadata;
import org.infinispan.reactive.publisher.impl.PublisherHandler;
import org.infinispan.remoting.transport.AbstractDelegatingTransport;
import org.infinispan.remoting.transport.Address;
import org.infinispan.remoting.transport.Transport;
import org.infinispan.remoting.transport.XSiteResponse;
import org.infinispan.test.Mocks;
import org.infinispan.test.TestingUtil;
import org.infinispan.transaction.LockingMode;
import org.infinispan.util.ControlledConsistentHashFactory;
import org.infinispan.util.IracUtils;
import org.infinispan.util.concurrent.IsolationLevel;
import org.infinispan.xsite.AbstractMultipleSitesTest;
import org.infinispan.xsite.XSiteBackup;
import org.infinispan.xsite.commands.remote.XSiteRequest;
import org.jgroups.UnreachableException;
import org.testng.SkipException;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Factory;
import org.testng.annotations.Test;

/**
 * Tests that the expiration of a key queued for IRAC reaches the backup site when the key moves to a new primary owner.
 * <p>
 * The key is written while the backup site is unreachable, its lifespan passes, and the key moves to a node that never
 * had the entry. The backup site must remove its old value and the IRAC queues must drain. The old value in the backup
 * site has no lifespan, so only a remove sent by this site can delete it.
 * <p>
 * The tests run with non-transactional and transactional caches, since transactions track the updated keys in a
 * different path.
 */
@Test(groups = "functional", testName = "xsite.irac.IracExpirationOwnershipChangeTest")
public class IracExpirationOwnershipChangeTest extends AbstractMultipleSitesTest {

   private static final String CACHE_NAME = "irac-expiration-ownership";
   private static final long LIFESPAN = TimeUnit.SECONDS.toMillis(2);

   private final ControlledTimeService timeService = new ControlledTimeService();
   private final ControlledExponentialBackOff backOff = new ControlledExponentialBackOff();
   private final ControlledConsistentHashFactory<?> chFactory = new ControlledConsistentHashFactory.Default(0, 1);
   private final List<LinkTransport> links = new ArrayList<>();
   private TxMode txMode;

   @Factory
   public Object[] factory() {
      List<IracExpirationOwnershipChangeTest> tests = new ArrayList<>();
      for (TxMode mode : TxMode.values()) {
         tests.add(new IracExpirationOwnershipChangeTest().txMode(mode));
      }
      return tests.toArray();
   }

   private IracExpirationOwnershipChangeTest txMode(TxMode txMode) {
      this.txMode = txMode;
      return this;
   }

   @Override
   protected String[] parameterNames() {
      return new String[]{"tx"};
   }

   @Override
   protected Object[] parameterValues() {
      return new Object[]{txMode};
   }

   @Override
   protected int defaultNumberOfSites() {
      return 2;
   }

   @Override
   protected int defaultNumberOfNodes() {
      return 3;
   }

   @Override
   protected GlobalConfigurationBuilder defaultGlobalConfigurationForSite(int siteIndex) {
      GlobalConfigurationBuilder builder = super.defaultGlobalConfigurationForSite(siteIndex);
      builder.serialization().addContextInitializer(ControlledConsistentHashFactory.SCI.INSTANCE);
      return builder;
   }

   @Override
   protected void afterSitesCreated() {
      super.afterSitesCreated();
      for (int site = 0; site < defaultNumberOfSites(); ++site) {
         for (EmbeddedCacheManager cm : site(site).cacheManagers()) {
            TestingUtil.replaceComponent(cm, TimeService.class, timeService, true);
            if (site == 0) {
               links.add(TestingUtil.wrapGlobalComponent(cm, Transport.class, LinkTransport::new, true));
            }
         }
      }
      // defined after the components above are replaced: replacing a component re-injects the IRAC manager
      for (int site = 0; site < defaultNumberOfSites(); ++site) {
         defineInSite(site(site), CACHE_NAME, cacheConfiguration(site).build());
         site(site).waitForClusterToForm(CACHE_NAME);
      }
      caches(0, CACHE_NAME).forEach(this::useControlledBackOff);
   }

   private ConfigurationBuilder cacheConfiguration(int siteIndex) {
      ConfigurationBuilder builder = getDefaultClusteredCacheConfig(CacheMode.DIST_SYNC, txMode != TxMode.NON_TX);
      switch (txMode) {
         case OPTIMISTIC_TX -> {
            builder.transaction().lockingMode(LockingMode.OPTIMISTIC);
            builder.locking().isolationLevel(IsolationLevel.REPEATABLE_READ);
         }
         case PESSIMISTIC_TX -> builder.transaction().lockingMode(LockingMode.PESSIMISTIC);
      }
      builder.clustering().hash().numSegments(1).numOwners(2);
      if (siteIndex == 0) {
         builder.addModule(PrivateCacheConfigurationBuilder.class).consistentHashFactory(chFactory);
      }
      builder.expiration().reaperEnabled(false);
      builder.sites().addBackup()
            .site(siteName(1 - siteIndex))
            .strategy(BackupConfiguration.BackupStrategy.ASYNC);
      return builder;
   }

   @BeforeMethod(alwaysRun = true)
   @Override
   public void createBeforeMethod() {
      super.createBeforeMethod();
      setLinkDown(false);
      backOff.release();
      // a clear discards the keys a failed test left in the IRAC queues
      cache(0, CACHE_NAME, 0).clear();
      eventuallyQueuesDrain();
      backOff.cleanupEvents();
      moveOwnership(0, 1);
   }

   /**
    * The lifespan passes before the key is handed off to the new primary owner.
    */
   public void testExpiresBeforeOwnershipChange(Method method) {
      String key = TestingUtil.k(method);
      writeWhileBackupUnreachable(key);

      timeService.advance(LIFESPAN + 1);
      moveOwnership(2, 1);

      reconnectAndAssertRemovedInBackupSite(key);
   }

   /**
    * The lifespan passes after the key is handed off to the new primary owner, while state transfer sends the entries.
    * State transfer skips the expired entry, so the new primary owner must get the tombstone from a previous owner.
    */
   public void testExpiresDuringStateTransfer(Method method) {
      String key = TestingUtil.k(method);
      writeWhileBackupUnreachable(key);

      AtomicBoolean expired = new AtomicBoolean();
      for (Cache<String, String> cache : this.<String, String>caches(0, CACHE_NAME)) {
         PublisherHandler handler = Mocks.replaceComponentWithSpy(cache, PublisherHandler.class);
         doAnswer(invocation -> {
            if (expired.compareAndSet(false, true)) {
               timeService.advance(LIFESPAN + 1);
            }
            return invocation.callRealMethod();
         }).when(handler).register(any());
         useControlledBackOff(cache);
      }
      moveOwnership(2, 1);
      assertTrue(expired.get(), "The entry did not expire during state transfer");
      // The remaining lifespan is measured when the previous owner sends the state, and the time may advance before
      // the new primary owner receives it, so it may see the entry expire later. Let the time move on.
      timeService.advance(LIFESPAN + 1);

      reconnectAndAssertRemovedInBackupSite(key);
   }

   /**
    * The primary owner becomes a backup owner and the backup owner, which still has the expired entry, the primary.
    */
   public void testBackupOwnerBecomesPrimaryWithExpiredEntry(Method method) {
      String key = TestingUtil.k(method);
      writeWhileBackupUnreachable(key);

      timeService.advance(LIFESPAN + 1);
      moveOwnership(1, 0);

      reconnectAndAssertRemovedInBackupSite(key);
   }

   /**
    * The entry is missing, without a tombstone, but the lifespan received from the previous owner has not passed yet.
    * The previous owner measures the remaining lifespan when it sends the state, so state transfer may skip the expired
    * entry a little before the lifespan received passes. The key is kept until it passes, and then the remove is sent,
    * instead of being discarded as an entry that cannot be loaded.
    */
   public void testMissingEntryKeptUntilLifespanPasses(Method method) {
      String key = TestingUtil.k(method);
      writeWhileBackupUnreachable(key);

      Cache<String, String> primary = cache(0, CACHE_NAME, 0);
      DefaultIracManager manager = defaultIracManager(primary);
      RequestUUID owner = pendingOwner(manager, key);
      manager.receiveState(0, key, owner, null, iracMetadata(primary, key), LIFESPAN);
      // as if state transfer skipped the entry
      extractComponent(primary, InternalDataContainer.class).remove(key);

      backOff.cleanupEvents();
      setLinkDown(false);
      backOff.release();
      backOff.eventually("The key was not kept.", ControlledExponentialBackOff.Event.BACK_OFF);
      assertEquals(owner, pendingOwner(manager, key));
      eventuallyAssertInBackupSite(key, "old-value");

      timeService.advance(LIFESPAN + 1);
      eventuallyQueuesDrain();
      eventuallyAssertInBackupSite(key, null);
   }

   /**
    * Control: the entry does not expire, so the new value replaces the old one in the backup site.
    */
   public void testNotExpiredValueIsReplicated(Method method) {
      String key = TestingUtil.k(method);
      writeWhileBackupUnreachable(key);

      moveOwnership(2, 1);

      reconnect();
      eventuallyAssertInBackupSite(key, "new-value");
   }

   /**
    * A new write after the expiration, on the new primary owner, wins over the expiration.
    */
   public void testWriteAfterExpirationWins(Method method) {
      if (txMode == TxMode.OPTIMISTIC_TX) {
         // The backup owner still has the expired entry, the new primary owner doesn't, and the prepare in the backup
         // owner times out. The same happens in an optimistic cache without cross-site replication.
         throw new SkipException("A write fails when only the backup owner has the expired entry");
      }
      String key = TestingUtil.k(method);
      writeWhileBackupUnreachable(key);

      timeService.advance(LIFESPAN + 1);
      moveOwnership(2, 1);
      cache(0, CACHE_NAME, 2).put(key, "latest-value");

      reconnect();
      eventuallyAssertInBackupSite(key, "latest-value");
      for (Cache<String, String> cache : this.<String, String>caches(0, CACHE_NAME)) {
         assertEquals("latest-value", cache.get(key));
      }
   }

   /**
    * The previous owner sends the lifespan of the entry only if the entry was written by the update in the state, that
    * is, if the versions match.
    */
   public void testStateSendsLifespanOnlyForTrackedVersion(Method method) throws InterruptedException {
      String key = TestingUtil.k(method);
      String otherKey = TestingUtil.k(method, "other");
      Cache<String, String> primary = cache(0, CACHE_NAME, 0);
      primary.put(key, "value", LIFESPAN, TimeUnit.MILLISECONDS);
      primary.put(otherKey, "value");
      eventuallyQueuesDrain();
      IracMetadata metadata = iracMetadata(primary, key);
      IracMetadata otherMetadata = iracMetadata(primary, otherKey);

      Cache<String, String> receiver = cache(0, CACHE_NAME, 2);
      ReceivedStateIracManager received = TestingUtil.wrapComponent(receiver, IracManager.class,
            ReceivedStateIracManager::new);
      try {
         useControlledBackOff(receiver);
         DefaultIracManager sender = defaultIracManager(primary);
         Address receiverAddress = receiver.getCacheManager().getAddress();

         // same version: the entry's metadata and remaining lifespan are sent
         timeService.advance(500);
         sender.transferStateTo(receiverAddress, IntSets.immutableSet(0), List.of(
               new IracManagerKeyChangedState(0, key, RequestUUID.localOf(1), false, 1, metadata.getVersion())));
         ReceivedState state = received.poll();
         assertEquals(key, state.key());
         assertEquals(metadata, state.entryMetadata());
         assertEquals(LIFESPAN - 500, state.remainingLifespan());

         // different version: the entry belongs to another update, nothing is sent
         sender.transferStateTo(receiverAddress, IntSets.immutableSet(0), List.of(
               new IracManagerKeyChangedState(0, key, RequestUUID.localOf(2), false, 1, otherMetadata.getVersion())));
         state = received.poll();
         assertEquals(key, state.key());
         assertNull(state.entryMetadata());
         assertTrue(state.remainingLifespan() < 0);
      } finally {
         TestingUtil.replaceComponent(receiver, IracManager.class, received.actual, true);
         useControlledBackOff(receiver);
      }
   }

   /**
    * A state received late from the previous owner does not replace a more recent update in the new primary owner.
    */
   public void testLateStateDoesNotReplaceNewerUpdate(Method method) {
      String key = TestingUtil.k(method);
      writeWhileBackupUnreachable(key);
      moveOwnership(2, 1);

      Cache<String, String> newPrimary = cache(0, CACHE_NAME, 2);
      newPrimary.put(key, "latest-value");
      DefaultIracManager manager = defaultIracManager(newPrimary);
      RequestUUID latest = pendingOwner(manager, key);

      // the previous update, expired, received after the new update
      manager.receiveState(0, key, RequestUUID.localOf(42), null, iracMetadata(newPrimary, key), 0);
      assertEquals(latest, pendingOwner(manager, key));

      reconnect();
      eventuallyAssertInBackupSite(key, "latest-value");
   }

   /**
    * The lifespan of the same update, received while the update is pending, is set in the pending state instead of
    * replacing it. The pending state may be in flight, and its acknowledgement would remove a replacement before the
    * other backup sites receive it. The lifespan of another version of the key is ignored.
    */
   public void testReceivedLifespanSetInPendingState(Method method) {
      String key = TestingUtil.k(method);
      String otherKey = TestingUtil.k(method, "other");
      cache(0, CACHE_NAME, 0).put(otherKey, "value");
      writeWhileBackupUnreachable(key);

      // the backup owner tracks the update too
      Cache<String, String> backup = cache(0, CACHE_NAME, 1);
      DefaultIracManager manager = defaultIracManager(backup);
      IracManagerKeyState pending = pendingState(manager, key);
      RequestUUID owner = pending.getOwner();
      assertTrue(pending.canSend());

      // another version of the key
      manager.receiveState(0, key, owner, null, iracMetadata(backup, otherKey), 0);
      assertSame(pending, pendingState(manager, key));
      assertNull(pending.getMetadata().entryMetadata());

      // the same version, with a remaining lifespan too large to be added to the clock
      IracMetadata metadata = iracMetadata(backup, key);
      manager.receiveState(0, key, owner, null, metadata, Long.MAX_VALUE);
      assertSame(pending, pendingState(manager, key));
      assertFalse(pending.isDone());
      assertEquals(new KeyStateMetadata(metadata.getVersion(), metadata, Long.MAX_VALUE), pending.getMetadata());

      pending.retry();
      reconnect();
      eventuallyAssertInBackupSite(key, "new-value");
   }

   /**
    * The new fields of the state are marshalled, and a state without them is read as unknown.
    */
   public void testStateMarshalling(Method method) throws Exception {
      String key = TestingUtil.k(method);
      cache(0, CACHE_NAME, 0).put(key, "value");
      eventuallyQueuesDrain();
      IracMetadata metadata = iracMetadata(cache(0, CACHE_NAME, 0), key);
      IracManagerKeyInfo keyInfo = new IracManagerKeyInfo(0, key, RequestUUID.localOf(1));
      Marshaller marshaller = TestingUtil.extractGlobalMarshaller(manager(0, 0));
      for (IracStateResponseCommand.State state : List.of(
            new IracStateResponseCommand.State(keyInfo, null, null, null),
            new IracStateResponseCommand.State(keyInfo, metadata, null, null),
            new IracStateResponseCommand.State(keyInfo, null, metadata, 0L),
            new IracStateResponseCommand.State(keyInfo, null, metadata, LIFESPAN))) {
         assertEquals(state, marshaller.objectFromByteBuffer(marshaller.objectToByteBuffer(state)));
      }
   }

   private void writeWhileBackupUnreachable(String key) {
      cache(0, CACHE_NAME, 0).put(key, "old-value");
      eventuallyAssertInBackupSite(key, "old-value");
      eventuallyQueuesDrain();
      // the successful sends above record RESET events
      backOff.cleanupEvents();

      setLinkDown(true);
      cache(0, CACHE_NAME, 0).put(key, "new-value", LIFESPAN, TimeUnit.MILLISECONDS);
      backOff.eventually("The backup did not back-off.", ControlledExponentialBackOff.Event.BACK_OFF);
   }

   private void reconnectAndAssertRemovedInBackupSite(String key) {
      reconnect();
      eventuallyAssertInBackupSite(key, null);
   }

   private void reconnect() {
      setLinkDown(false);
      eventuallyQueuesDrain();
   }

   private void eventuallyAssertInBackupSite(String key, String expected) {
      for (Cache<String, String> cache : this.<String, String>caches(1, CACHE_NAME)) {
         eventuallyEquals(expected, () -> cache.get(key));
      }
   }

   private void eventuallyQueuesDrain() {
      eventually(this::queueReport, () -> {
         // A backup may back off after the last release, for example, a new primary owner that failed to send while
         // the link was down, and it would wait for the next release.
         backOff.release();
         return caches(0, CACHE_NAME).stream().allMatch(c -> defaultIracManager(c).isEmpty());
      }, 10, TimeUnit.SECONDS);
   }

   private static DefaultIracManager defaultIracManager(Cache<?, ?> cache) {
      IracManager manager = extractComponent(cache, IracManager.class);
      if (manager instanceof ControlledIracManager controlled) {
         return controlled.asDefaultIracManager().orElseThrow();
      }
      return (DefaultIracManager) manager;
   }

   private static RequestUUID pendingOwner(DefaultIracManager manager, String key) {
      return manager.pendingKeys()
            .filter(keyInfo -> key.equals(keyInfo.getKey()))
            .map(IracManagerKeyInfo::getOwner)
            .findFirst()
            .orElseThrow();
   }

   private static IracManagerKeyState pendingState(DefaultIracManager manager, String key) {
      Map<Object, IracManagerKeyState> updatedKeys = TestingUtil.extractField(manager, "updatedKeys");
      IracManagerKeyState state = updatedKeys.get(key);
      assertNotNull(state, "No pending state for " + key);
      return state;
   }

   private static IracMetadata iracMetadata(Cache<String, String> cache, String key) {
      //noinspection unchecked
      InternalDataContainer<String, String> dataContainer = extractComponent(cache, InternalDataContainer.class);
      IracMetadata metadata = IracUtils.findIracMetadataFromCacheEntry(dataContainer.peek(key)).orElse(null);
      assertNotNull(metadata);
      return metadata;
   }

   private String queueReport() {
      StringBuilder report = new StringBuilder("IRAC queues did not drain.");
      for (Cache<?, ?> cache : caches(0, CACHE_NAME)) {
         IracManager iracManager = extractComponent(cache, IracManager.class);
         DistributionManager dm = extractComponent(cache, DistributionManager.class);
         //noinspection unchecked
         InternalDataContainer<Object, Object> dataContainer = extractComponent(cache, InternalDataContainer.class);
         IracTombstoneManager tombstoneManager = extractComponent(cache, IracTombstoneManager.class);
         report.append(String.format("%n  %s: queued=%s", cache.getCacheManager().getAddress(),
               iracManager.pendingKeys().map(k -> {
                  DistributionInfo dInfo = dm.getCacheTopology().getDistribution(k.getKey());
                  return k.getKey() + (dInfo.isPrimary() ? " (primary)" : "") +
                        " entry=" + dataContainer.peek(dInfo.segmentId(), k.getKey()) +
                        " tombstone=" + tombstoneManager.getTombstone(k.getKey());
               }).toList()));
      }
      return report.toString();
   }

   private void moveOwnership(int primary, int backup) {
      chFactory.setOwnerIndexes(primary, backup);
      chFactory.triggerRebalance(cache(0, CACHE_NAME, 0));
      site(0).waitForClusterToForm(CACHE_NAME);
   }

   private void useControlledBackOff(Cache<?, ?> cache) {
      defaultIracManager(cache).setBackOff(backup -> backOff);
   }

   private void setLinkDown(boolean down) {
      links.forEach(link -> link.down = down);
   }

   private record ReceivedState(Object key, IracMetadata entryMetadata, long remainingLifespan) {
   }

   private enum TxMode {
      NON_TX,
      OPTIMISTIC_TX,
      PESSIMISTIC_TX,
   }

   /**
    * Records the states received from the previous owners.
    */
   static class ReceivedStateIracManager extends ControlledIracManager {
      private final BlockingQueue<ReceivedState> received = new LinkedBlockingQueue<>();

      ReceivedStateIracManager(IracManager actual) {
         super(actual);
      }

      @Override
      public void receiveState(int segment, Object key, RequestUUID owner, IracMetadata tombstone,
                               IracMetadata entryMetadata, long remainingLifespan) {
         received.add(new ReceivedState(key, entryMetadata, remainingLifespan));
         super.receiveState(segment, key, owner, tombstone, entryMetadata, remainingLifespan);
      }

      ReceivedState poll() throws InterruptedException {
         ReceivedState state = received.poll(10, TimeUnit.SECONDS);
         assertNotNull(state, "No state received");
         return state;
      }
   }

   /**
    * Forwards the cross-site requests to the real backup site, or fails them as unreachable while the link is down.
    */
   static class LinkTransport extends AbstractDelegatingTransport {
      volatile boolean down;

      LinkTransport(Transport actual) {
         super(actual);
      }

      @Override
      public void start() {
         // already started
      }

      @Override
      public <O> XSiteResponse<O> backupRemotely(XSiteBackup backup, XSiteRequest<O> rpcCommand) {
         if (down) {
            return new UnreachableResponse<>(backup);
         }
         return actual.backupRemotely(backup, rpcCommand);
      }
   }

   private static class UnreachableResponse<T> extends CompletableFuture<T> implements XSiteResponse<T> {
      private final XSiteBackup backup;
      private final Throwable throwable = new UnreachableException(null);

      UnreachableResponse(XSiteBackup backup) {
         this.backup = backup;
         completeExceptionally(throwable);
      }

      @Override
      public void whenCompleted(XSiteResponseCompleted listener) {
         listener.onCompleted(backup, System.currentTimeMillis(), 0, throwable);
      }
   }
}
