package org.infinispan.persistence.jdbc.stringbased;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.TimeUnit;

import org.infinispan.Cache;
import org.infinispan.commons.time.ControlledTimeService;
import org.infinispan.commons.time.TimeService;
import org.infinispan.commons.util.concurrent.CompletionStages;
import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.configuration.cache.PersistenceConfigurationBuilder;
import org.infinispan.configuration.cache.StoreConfigurationBuilder;
import org.infinispan.container.impl.InternalDataContainer;
import org.infinispan.distribution.BaseDistStoreTest;
import org.infinispan.expiration.impl.InternalExpirationManager;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.persistence.jdbc.UnitTestDatabaseManager;
import org.infinispan.persistence.jdbc.common.connectionfactory.ConnectionFactory;
import org.infinispan.persistence.jdbc.configuration.JdbcStringBasedStoreConfigurationBuilder;
import org.infinispan.persistence.manager.PersistenceManager;
import org.infinispan.persistence.spi.MarshallableEntry;
import org.infinispan.test.TestingUtil;
import org.testng.annotations.Test;

import io.reactivex.rxjava3.processors.UnicastProcessor;

@Test(groups = "functional", testName = "persistence.jdbc.JdbcStringBasedClusterTest")
public class JdbcStringBasedClusterTest extends BaseDistStoreTest<Integer, String, JdbcStringBasedClusterTest> {

   private final ControlledTimeService controlledTimeService = new ControlledTimeService();

   {
      INIT_CLUSTER_SIZE = 2;
      l1CacheEnabled = false;
   }

   @Override
   protected void amendCacheManagerBeforeStart(EmbeddedCacheManager ecm) {
      TestingUtil.replaceComponent(ecm, TimeService.class, controlledTimeService, true);
   }

   @Override
   public Object[] factory() {
      return new Object[]{
            new JdbcStringBasedClusterTest().segmented(true).shared(true).cacheMode(CacheMode.DIST_SYNC),
            new JdbcStringBasedClusterTest().segmented(false).shared(true).cacheMode(CacheMode.DIST_SYNC),
            new JdbcStringBasedClusterTest().segmented(true).cacheMode(CacheMode.LOCAL),
            new JdbcStringBasedClusterTest().segmented(false).cacheMode(CacheMode.LOCAL),
      };
   }

   @Override
   protected StoreConfigurationBuilder addStore(PersistenceConfigurationBuilder persistenceConfigurationBuilder, boolean shared) {
      JdbcStringBasedStoreConfigurationBuilder storeBuilder = persistenceConfigurationBuilder
            .addStore(JdbcStringBasedStoreConfigurationBuilder.class);
      storeBuilder.shared(shared);
      storeBuilder.segmented(segmented);
      UnitTestDatabaseManager.configureUniqueConnectionFactory(storeBuilder);
      UnitTestDatabaseManager.buildTableManipulation(storeBuilder.table());

      return storeBuilder;
   }

   public void testRefreshAfterPurgeDelete() throws SQLException {
      assertRefreshAfterPurgeDelete(TimeUnit.MINUTES.toMillis(10));
   }

   public void testImmortalRefreshAfterPurgeDelete() throws SQLException {
      assertRefreshAfterPurgeDelete(-1);
   }

   private void assertRefreshAfterPurgeDelete(long refreshedLifespan) throws SQLException {
      Cache<String, String> cacheToUse = cache(0, cacheName);
      long lifespan = TimeUnit.MINUTES.toMillis(10);
      cacheToUse.put("refresh", "value", lifespan, TimeUnit.MILLISECONDS);
      controlledTimeService.advance(lifespan + 1);

      PersistenceManager persistenceManager = TestingUtil.extractComponent(cacheToUse, PersistenceManager.class);
      JdbcStringBasedStore<String, String> jdbcStore = persistenceManager.getStores(JdbcStringBasedStore.class).iterator().next();
      var candidates = jdbcStore.getEntriesToBeDeleted();
      assertEquals(1, candidates.size());
      int[] deleted = jdbcStore.deleteEntries(candidates);
      assertEquals(1, deleted[0]);

      // Delay the notification until a same-value write has completed.
      cacheToUse.put("refresh", "value", refreshedLifespan, TimeUnit.MILLISECONDS);
      var notifications = UnicastProcessor.<MarshallableEntry<String, String>>create();
      assertEquals(1, jdbcStore.doNotify(candidates, deleted, notifications));
      notifications.onComplete();
      InternalExpirationManager<String, String> expirationManager =
            TestingUtil.extractComponent(cacheToUse, InternalExpirationManager.class);
      for (var entry : notifications.toList().blockingGet()) {
         CompletionStages.join(expirationManager.handleInStoreExpirationInternal(entry));
      }

      int owners = cacheMode.isClustered() ? cacheManagers.size() : 1;
      for (int i = 0; i < owners; ++i) {
         InternalDataContainer<String, String> container =
               TestingUtil.extractComponent(cache(i, cacheName), InternalDataContainer.class);
         var entry = container.peek("refresh");
         assertNotNull(entry,
               "Delayed store expiration must not remove the refreshed in-memory entry on node " + i);
         assertEquals("value", entry.getValue());
      }
   }

   public void testPurgeExpired() throws SQLException {
      Cache<String, String> cacheToUse = cache(0, cacheName);
      cacheToUse.put("key1", "expired", 10, TimeUnit.MINUTES);
      cacheToUse.put("key2", "value");
      cacheToUse.put("key3", "expired", 10, TimeUnit.MINUTES);
      cacheToUse.put("key4", "value");

      assertEquals(4, cache(0, cacheName).size());

      // Remove all entries from memory
      for (int i = 0; i < cacheManagers.size(); ++i) {
         TestingUtil.extractComponent(cache(i, cacheName), InternalDataContainer.class).clear();
      }

      assertEquals(4, cacheToUse.size());

      // Advance to expire one of the entries
      controlledTimeService.advance(TimeUnit.MINUTES.toMillis(11));

      PersistenceManager persistenceManager = TestingUtil.extractComponent(cache(0, cacheName), PersistenceManager.class);
      CompletionStages.join(persistenceManager.purgeExpired());

      assertEquals(2, cacheToUse.size());

      // Make sure the purge actually removed the data from the database
      JdbcStringBasedStore jdbcStringBasedStore = persistenceManager.getStores(JdbcStringBasedStore.class).iterator().next();
      ConnectionFactory connectionFactory = jdbcStringBasedStore.getConnectionFactory();
      Connection connection = connectionFactory.getConnection();
      try (Statement stat = connection.createStatement()) {
         try (ResultSet rs = stat.executeQuery("SELECT COUNT(1) FROM " + jdbcStringBasedStore.getTableManager().getDataTableName())) {
            assertTrue(rs.next());
            assertEquals(2, rs.getInt(1));
            assertFalse(rs.next());
         }
      } finally {
         connectionFactory.releaseConnection(connection);
      }
   }
}
