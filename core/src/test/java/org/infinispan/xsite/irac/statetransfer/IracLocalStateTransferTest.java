package org.infinispan.xsite.irac.statetransfer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.util.LinkedList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import org.infinispan.Cache;
import org.infinispan.commands.RequestUUID;
import org.infinispan.commons.util.concurrent.CompletableFutures;
import org.infinispan.configuration.cache.BackupConfiguration;
import org.infinispan.configuration.cache.BackupConfigurationBuilder;
import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.configuration.cache.IsolationLevel;
import org.infinispan.configuration.global.GlobalConfigurationBuilder;
import org.infinispan.configuration.internal.PrivateCacheConfigurationBuilder;
import org.infinispan.container.entries.InternalCacheEntry;
import org.infinispan.container.impl.InternalDataContainer;
import org.infinispan.distribution.DistributionInfo;
import org.infinispan.distribution.DistributionTestHelper;
import org.infinispan.interceptors.locking.ClusteringDependentLogic;
import org.infinispan.metadata.impl.IracMetadata;
import org.infinispan.metadata.impl.PrivateMetadata;
import org.infinispan.notifications.Listener;
import org.infinispan.notifications.cachelistener.annotation.TopologyChanged;
import org.infinispan.notifications.cachelistener.event.TopologyChangedEvent;
import org.infinispan.test.TestDataSCI;
import org.infinispan.test.TestingUtil;
import org.infinispan.topology.CacheTopology;
import org.infinispan.topology.LocalTopologyManager;
import org.infinispan.transaction.LockingMode;
import org.infinispan.util.ControlledConsistentHashFactory;
import org.infinispan.xsite.AbstractXSiteTest;
import org.infinispan.xsite.irac.ControlledIracManager;
import org.infinispan.xsite.irac.IracManager;
import org.infinispan.xsite.irac.ManualIracManager;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Factory;
import org.testng.annotations.Test;

/**
 * Tests the backup sending while topology change happens in the local cluster.
 *
 * @author Pedro Ruivo
 * @since 11.0
 */
@Test(groups = "functional", testName = "irac.statetransfer.IracLocalStateTransferTest")
public class IracLocalStateTransferTest extends AbstractXSiteTest {

   private static final String LON = "LON-1";
   private static final String NYC = "NYC-2";
   private static final int NUM_NODES = 3;
   private final ControlledConsistentHashFactory<?> lonCHF = new ControlledConsistentHashFactory.Default(0, 1);
   private final ControlledConsistentHashFactory<?> nycCHF = new ControlledConsistentHashFactory.Default(0, 1);

   private TxMode lonTxMode;

   @Factory
   public Object[] factory() {
      List<IracLocalStateTransferTest> tests = new LinkedList<>();
      for (TxMode lon : TxMode.values()) {
         tests.add(new IracLocalStateTransferTest().setLonTxMode(lon));
      }
      return tests.toArray();
   }

   public void testStateTransfer(Method method) {
      String key = TestingUtil.k(method);
      String value = TestingUtil.v(method);

      assertOwnership(key, 0);

      cache(LON, 0).put(key, value);

      IracMetadata metadata = extractMetadataFromPrimaryOwner(key);

      assertEventuallyInSite(NYC, cache -> value.equals(cache.get(key)), 30, TimeUnit.SECONDS);

      changeOwnership(LON, NUM_NODES); //primary owner changes from node-0 to node-3
      addNewNode(site(LON));
      site(LON).waitForClusterToForm(null);

      assertOwnership(key, 3);

      assertInDataContainer(LON, key, value, metadata);
   }

   public void testBackupSendAfterPrimaryFail(Method method) {
      String key = TestingUtil.k(method);
      String value = TestingUtil.v(method);

      assertOwnership(key, 0);

      ManualIracManager iracManager = ManualIracManager.wrapCache(cache(LON, 0));
      iracManager.enable();

      cache(LON, 0).put(key, value);
      IracMetadata metadata = extractMetadataFromPrimaryOwner(key);

      assertInSite(NYC, cache -> assertNull(cache.get(key)));

      site(LON).kill(0); //kill the primary owner
      site(LON).waitForClusterToForm(null);

      assertEventuallyInSite(NYC, cache -> value.equals(cache.get(key)), 30, TimeUnit.SECONDS);

      assertInDataContainer(LON, key, value, metadata);
      assertInDataContainer(NYC, key, value, metadata);
   }

   public void testBackupRemovedKeySendAfterPrimaryFail(Method method) {
      String key = TestingUtil.k(method);
      String value = TestingUtil.v(method);

      assertOwnership(key, 0);
      cache(LON, 0).put(key, value);
      assertEventuallyInSite(NYC, cache -> value.equals(cache.get(key)), 30, TimeUnit.SECONDS);

      ManualIracManager iracManager = ManualIracManager.wrapCache(cache(LON, 0));
      iracManager.enable(); //disable sending

      cache(LON, 0).remove(key);

      assertInSite(NYC, cache -> assertEquals(value, cache.get(key)));

      site(LON).kill(0); //kill the primary owner
      site(LON).waitForClusterToForm(null);

      assertEventuallyInSite(NYC, cache -> cache.get(key) == null, 30, TimeUnit.SECONDS);

      assertNotInDataContainer(LON, key);
      assertNotInDataContainer(NYC, key);
   }

   public void testNewPrimarySend(Method method) {
      String key = TestingUtil.k(method);
      String value = TestingUtil.v(method);

      assertOwnership(key, 0);

      //this is the old primary owner.
      //it won't send the data. the new primary owner (node-3) will send it.
      ManualIracManager iracManager = ManualIracManager.wrapCache(cache(LON, 0));
      iracManager.enable();

      cache(LON, 0).put(key, value);
      IracMetadata metadata = extractMetadataFromPrimaryOwner(key);

      assertInSite(NYC, cache -> assertNull(cache.get(key)));

      changeOwnership(LON, NUM_NODES); //primary owner changes from node-0 to node-3
      addNewNode(site(LON));
      site(LON).waitForClusterToForm(null);

      assertEventuallyInSite(NYC, cache -> value.equals(cache.get(key)), 30, TimeUnit.SECONDS);

      assertInDataContainer(LON, key, value, metadata);
      assertInDataContainer(NYC, key, value, metadata);
   }

   public void testNewPrimarySendRemovedKey(Method method) {
      String key = TestingUtil.k(method);
      String value = TestingUtil.v(method);

      assertOwnership(key, 0);
      cache(LON, 0).put(key, value);
      assertEventuallyInSite(NYC, cache -> value.equals(cache.get(key)), 30, TimeUnit.SECONDS);

      //this is the old primary owner.
      //it won't send the data. the new primary owner (node-3) will send it.
      ManualIracManager iracManager = ManualIracManager.wrapCache(cache(LON, 0));
      iracManager.enable();

      cache(LON, 0).remove(key);

      assertInSite(NYC, cache -> assertEquals(value, cache.get(key)));

      changeOwnership(LON, NUM_NODES); //primary owner changes from node-0 to node-3
      addNewNode(site(LON));
      site(LON).waitForClusterToForm(null);

      assertEventuallyInSite(NYC, cache -> cache.get(key) == null, 30, TimeUnit.SECONDS);

      assertNotInDataContainer(LON, key);
      assertNotInDataContainer(NYC, key);
   }

   /**
    * Tests that the new primary owner sends the key when the state arrives before the rebalance topology is installed.
    *
    * @param method the test method, used to generate the key and the value.
    * @throws Exception if rebalancing cannot be disabled or enabled.
    */
   public void testNewPrimarySendStateBeforeTopologyInstalled(Method method) throws Exception {
      String key = TestingUtil.k(method);
      String value = TestingUtil.v(method);

      ManualIracManager iracManager = ManualIracManager.wrapCache(cache(LON, 0));
      iracManager.enable();
      cache(LON, 0).put(key, value);

      // the joiner starts without segments, so its components can be replaced before the rebalance
      LocalTopologyManager ltm = TestingUtil.extractGlobalComponent(cache(LON, 0).getCacheManager(), LocalTopologyManager.class);
      ltm.setRebalancingEnabled(false);
      try {
         addNewNode(site(LON));
         Cache<String, String> joiner = cache(LON, NUM_NODES);
         joiner.addListener(TestingUtil.wrapComponent(joiner, IracManager.class, im -> new DelayTopologyIracManager(im, key)));
         changeOwnership(LON, NUM_NODES); //primary owner changes from node-0 to node-3
      } finally {
         ltm.setRebalancingEnabled(true);
      }
      site(LON).waitForClusterToForm(null);

      assertEventuallyInSite(NYC, cache -> value.equals(cache.get(key)), 30, TimeUnit.SECONDS);
   }

   @BeforeMethod(alwaysRun = true)
   @Override
   public void createBeforeMethod() {
      super.createBeforeMethod();

      //reset the consistent hash to default ownership
      changeOwnership(LON, 0);
      changeOwnership(NYC, 0);

      //reset the number of nodes
      for (TestSite site : sites) {
         int numNodes = site.cacheManagers().size();
         if (numNodes > NUM_NODES) {
            removeExtraNodes(site);
         } else if (numNodes < NUM_NODES) {
            addMissingNodes(site);
         }
      }

      //reset IracManager
      resetIracManager(LON);
      resetIracManager(NYC);
   }

   @Override
   protected String[] parameterNames() {
      return new String[]{"LON"};
   }

   @Override
   protected Object[] parameterValues() {
      return new Object[]{lonTxMode};
   }

   @Override
   protected void createSites() {
      GlobalConfigurationBuilder lonGCB = globalConfigurationBuilderForSite();
      TestSite lon = addSite(LON);
      for (int i = 0; i < NUM_NODES; ++i) {
         ConfigurationBuilder builder = getLonActiveConfig();
         lon.addCache(lonGCB, builder);
      }

      GlobalConfigurationBuilder nycGCB = globalConfigurationBuilderForSite();
      TestSite nyc = addSite(NYC);
      for (int i = 0; i < NUM_NODES; ++i) {
         ConfigurationBuilder builder = getNycActiveConfig();
         nyc.addCache(nycGCB, builder);
      }

      lon.waitForClusterToForm(null);
      nyc.waitForClusterToForm(null);
   }

   private IracLocalStateTransferTest setLonTxMode(TxMode txMode) {
      this.lonTxMode = txMode;
      return this;
   }

   private void resetIracManager(String site) {
      for (Cache<String, String> cache : this.<String, String>caches(site)) {
         IracManager manager = TestingUtil.extractComponent(cache, IracManager.class);
         if (manager instanceof ManualIracManager) {
            ((ManualIracManager) manager).disable(ManualIracManager.DisableMode.DROP);
         }
      }
   }

   private void assertOwnership(String key, int primaryOwner) {
      assertTrue(getDistributionForKey(cache(LON, primaryOwner), key).isPrimary());
      assertTrue(getDistributionForKey(cache(LON, 1), key).isWriteBackup());
   }

   private void assertInDataContainer(String site, String key, String value, IracMetadata metadata) {
      for (Cache<String, String> cache : this.<String, String>caches(site)) {
         if (isNotWriteOwner(cache, key)) {
            continue;
         }
         InternalDataContainer<String, String> dc = getInternalDataContainer(cache);
         InternalCacheEntry<String, String> ice = dc.peek(key);
         log.debugf("Checking DataContainer in %s. entry=%s", DistributionTestHelper.addressOf(cache), ice);
         assertNotNull(ice, String.format("Internal entry is null for key %s", key));
         assertEquals(key, ice.getKey(), "Internal entry wrong key");
         assertEquals(value, ice.getValue(), "Internal entry wrong value");
         assertEquals(metadata, ice.getInternalMetadata().iracMetadata(), "Internal entry wrong metadata");
      }
   }

   private void assertNotInDataContainer(String site, String key) {
      for (Cache<String, String> cache : this.<String, String>caches(site)) {
         if (isNotWriteOwner(cache, key)) {
            continue;
         }
         InternalDataContainer<String, String> dc = getInternalDataContainer(cache);
         InternalCacheEntry<String, String> ice = dc.peek(key);
         log.debugf("Checking DataContainer in %s. entry=%s", DistributionTestHelper.addressOf(cache), ice);
         assertNull(ice, String.format("Internal entry found for key %s", key));
      }
   }

   private boolean isNotWriteOwner(Cache<String, String> cache, String key) {
      return !getDistributionForKey(cache, key).isWriteOwner();
   }

   private IracMetadata extractMetadataFromPrimaryOwner(String key) {
      Cache<String, String> cache = findPrimaryOwner(key);
      InternalDataContainer<String, String> dataContainer = getInternalDataContainer(cache);
      InternalCacheEntry<String, String> entry = dataContainer.peek(key);
      assertNotNull(entry);
      PrivateMetadata internalMetadata = entry.getInternalMetadata();
      assertNotNull(internalMetadata);
      IracMetadata metadata = internalMetadata.iracMetadata();
      assertNotNull(metadata);
      return metadata;

   }

   private InternalDataContainer<String, String> getInternalDataContainer(Cache<String, String> cache) {
      //noinspection unchecked
      return TestingUtil.extractComponent(cache, InternalDataContainer.class);
   }

   private Cache<String, String> findPrimaryOwner(String key) {
      for (Cache<String, String> c : this.<String, String>caches(LON)) {
         if (getDistributionForKey(c, key).isPrimary()) {
            return c;
         }
      }
      throw new IllegalStateException(String.format("Unable to find primary owner for key %s", key));
   }

   private DistributionInfo getDistributionForKey(Cache<String, String> cache, String key) {
      return TestingUtil.extractComponent(cache, ClusteringDependentLogic.class)
            .getCacheTopology()
            .getDistribution(key);
   }

   private void removeExtraNodes(TestSite site) {
      int numNodes = site.cacheManagers().size();
      while (numNodes > NUM_NODES) {
         site.kill(--numNodes);
      }
      site.waitForClusterToForm(null);
   }


   private void addMissingNodes(TestSite site) {
      int numNodes = site.cacheManagers().size();
      while (numNodes < NUM_NODES) {
         addNewNode(site);
         ++numNodes;
      }
      site.waitForClusterToForm(null);
   }


   private void addNewNode(TestSite site) {
      String siteName = site.getSiteName();
      GlobalConfigurationBuilder gBuilder = globalConfigurationBuilderForSite();
      ConfigurationBuilder builder = LON.equals(siteName) ? getLonActiveConfig() : getNycActiveConfig();
      site.addCache(gBuilder, builder);
   }

   private void changeOwnership(String site, int primaryOwner) {
      ControlledConsistentHashFactory<?> chf = LON.equals(site) ? lonCHF : nycCHF;
      chf.setOwnerIndexes(primaryOwner, 1);
   }

   private GlobalConfigurationBuilder globalConfigurationBuilderForSite() {
      GlobalConfigurationBuilder builder = GlobalConfigurationBuilder.defaultClusteredBuilder();
      builder.serialization().addContextInitializers(TestDataSCI.INSTANCE, ControlledConsistentHashFactory.SCI.INSTANCE);
      return builder;
   }

   private ConfigurationBuilder getNycActiveConfig() {
      ConfigurationBuilder builder = getDefaultClusteredCacheConfig(CacheMode.DIST_SYNC, false);
      builder.clustering().hash().numSegments(1);
      builder.addModule(PrivateCacheConfigurationBuilder.class).consistentHashFactory(nycCHF);
      return builder;
   }

   private ConfigurationBuilder getLonActiveConfig() {
      ConfigurationBuilder builder = lonTxMode.create();
      BackupConfigurationBuilder lonBackupConfigurationBuilder = builder.sites().addBackup();
      lonBackupConfigurationBuilder
            .site(NYC)
            .strategy(BackupConfiguration.BackupStrategy.ASYNC);
      builder.clustering().hash().numSegments(1);
      builder.addModule(PrivateCacheConfigurationBuilder.class).consistentHashFactory(lonCHF);
      return builder;
   }

   private enum TxMode {
      NON_TX {
         @Override
         ConfigurationBuilder create() {
            return getDefaultClusteredCacheConfig(CacheMode.DIST_SYNC, false);
         }
      },
      OPT_TX {//2PC with Versions

         @Override
         ConfigurationBuilder create() {
            ConfigurationBuilder builder = getDefaultClusteredCacheConfig(CacheMode.DIST_SYNC, true);
            builder.transaction().lockingMode(LockingMode.OPTIMISTIC);
            builder.locking().isolationLevel(IsolationLevel.REPEATABLE_READ);
            return builder;
         }
      },
      PES_TX { // 1PC

         @Override
         ConfigurationBuilder create() {
            ConfigurationBuilder builder = getDefaultClusteredCacheConfig(CacheMode.DIST_SYNC, true);
            builder.transaction().lockingMode(LockingMode.PESSIMISTIC);
            builder.locking().isolationLevel(IsolationLevel.REPEATABLE_READ);
            return builder;
         }
      };

      abstract ConfigurationBuilder create();
   }

   /**
    * Holds the installation of a topology, for which the state was already requested, until the state is handled.
    */
   @Listener
   public class DelayTopologyIracManager extends ControlledIracManager {

      private final CompletableFuture<Void> stateReceived = new CompletableFuture<>();
      private final Object key;
      private volatile int requestedTopologyId = -1;

      DelayTopologyIracManager(IracManager actual, Object key) {
         super(actual);
         this.key = key;
      }

      @Override
      public void onTopologyUpdate(CacheTopology oldCacheTopology, CacheTopology newCacheTopology) {
         requestedTopologyId = newCacheTopology.getTopologyId();
         super.onTopologyUpdate(oldCacheTopology, newCacheTopology);
      }

      @Override
      public void receiveState(int segment, Object key, RequestUUID owner, IracMetadata tombstone,
                               IracMetadata entryMetadata, long remainingLifespan) {
         super.receiveState(segment, key, owner, tombstone, entryMetadata, remainingLifespan);
         stateReceived.complete(null);
      }

      @TopologyChanged
      public CompletionStage<Void> onTopologyChanged(TopologyChangedEvent<?, ?> event) {
         if (!event.isPre() || event.getNewTopologyId() != requestedTopologyId) {
            return CompletableFutures.completedNull();
         }
         return stateReceived.thenRunAsync(() -> eventually(() -> !containsKey(key)), testExecutor());
      }
   }
}
