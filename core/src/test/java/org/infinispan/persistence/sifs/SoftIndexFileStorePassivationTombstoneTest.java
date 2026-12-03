package org.infinispan.persistence.sifs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.io.File;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import org.infinispan.Cache;
import org.infinispan.commons.util.Util;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.configuration.global.GlobalConfigurationBuilder;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.test.SingleCacheManagerTest;
import org.infinispan.test.TestingUtil;
import org.infinispan.test.fwk.TestCacheManagerFactory;
import org.infinispan.testing.Testing;
import org.testng.annotations.AfterClass;
import org.testng.annotations.Test;

@Test(groups = "functional", testName = "persistence.sifs.SoftIndexFileStorePassivationTombstoneTest")
public class SoftIndexFileStorePassivationTombstoneTest extends SingleCacheManagerTest {
   private static final String CACHE = "tombstones";
   private static final String REPEATED_CACHE = "repeated-tombstones";
   private static final int MAX_FILE_SIZE = 1024;
   private final String tmpDirectory = Testing.tmpDirectory(getClass());

   @Override
   protected EmbeddedCacheManager createCacheManager() {
      GlobalConfigurationBuilder global = new GlobalConfigurationBuilder();
      global.globalState().enable().persistentLocation(tmpDirectory);
      return TestCacheManagerFactory.newDefaultCacheManager(true, global, new ConfigurationBuilder());
   }

   @AfterClass(alwaysRun = true)
   @Override
   protected void destroyAfterClass() {
      super.destroyAfterClass();
      Util.recursiveFileRemove(tmpDirectory);
   }

   public void testRepeatedRemovalOfSameNeverPassivatedKeyReclaimsFiles() {
      // This test owns its cache manager and paths: the sibling test in this class stops the shared manager, and
      // defineConfiguration() on a stopped manager is not permitted.
      String repeatedTmpDirectory = Path.of(tmpDirectory, "repeated").toString();
      GlobalConfigurationBuilder global = new GlobalConfigurationBuilder();
      global.globalState().enable().persistentLocation(repeatedTmpDirectory);
      EmbeddedCacheManager repeatedManager = null;
      try {
         repeatedManager = TestCacheManagerFactory.newDefaultCacheManager(true, global, new ConfigurationBuilder());
         ConfigurationBuilder builder = new ConfigurationBuilder();
         builder.expiration().wakeUpInterval(-1);
         builder.persistence().passivation(true).addSoftIndexFileStore()
               .dataLocation(Path.of(repeatedTmpDirectory, "data").toString())
               .indexLocation(Path.of(repeatedTmpDirectory, "index").toString())
               .segmented(false)
               .maxFileSize(MAX_FILE_SIZE);
         TestingUtil.defineConfiguration(repeatedManager, REPEATED_CACHE, builder.build());
         Cache<String, String> cache = repeatedManager.getCache(REPEATED_CACHE);
         var store = TestingUtil.getFirstStoreWait(cache);

         cache.put("passivated", "keep");
         cache.evict("passivated");
         assertFalse(cache.getAdvancedCache().getDataContainer().containsKey("passivated"));
         assertNotNull(store.loadEntry("passivated"), "Control entry must really be stored");

         // Repeatedly insert and remove the same memory-only key, so each remove supersedes an already-indexed
         // tombstone. The superseded one is freed as the new one arrives and the newest is freed by handleDropped
         // when the record it masks is dropped, so these files reach the compaction threshold.
         for (int i = 0; i < 160; i++) {
            cache.put("never-passivated", "memory-only");
            assertEquals("memory-only", cache.remove("never-passivated"));
         }

         eventually(() -> "Completed repeated-remove tombstone files were not reclaimed: " + SoftIndexFileStoreTestUtils.dataDirectorySize(repeatedTmpDirectory, REPEATED_CACHE) + " data bytes remain",
               () -> SoftIndexFileStoreTestUtils.dataDirectorySize(repeatedTmpDirectory, REPEATED_CACHE) <= 2L * MAX_FILE_SIZE, 10, TimeUnit.SECONDS);
         var survivor = store.loadEntry("passivated");
         assertNotNull(survivor, "Compaction must not discard the passivated control");
         assertEquals("keep", survivor.getValue());
      } finally {
         if (repeatedManager != null) {
            repeatedManager.stop();
         }
      }
   }

   public void testNeverPassivatedEntriesDoNotAccumulateOnDisk() {
      ConfigurationBuilder builder = new ConfigurationBuilder();
      builder.expiration().wakeUpInterval(-1);
      builder.persistence().passivation(true).addSoftIndexFileStore()
            .dataLocation(Path.of(tmpDirectory, "data").toString())
            .indexLocation(Path.of(tmpDirectory, "index").toString())
            .segmented(false)
            .maxFileSize(MAX_FILE_SIZE);
      TestingUtil.defineConfiguration(cacheManager, CACHE, builder.build());
      Cache<String, String> cache = cacheManager.getCache(CACHE);
      var store = TestingUtil.getFirstStoreWait(cache);

      cache.put("passivated", "keep");
      cache.evict("passivated");
      assertFalse(cache.getAdvancedCache().getDataContainer().containsKey("passivated"));
      assertNotNull(store.loadEntry("passivated"), "Control entry must really be stored");

      for (int i = 0; i < 160; i++) {
         String key = "never-passivated-" + i;
         cache.put(key, "memory-only");
         assertEquals("memory-only", cache.remove(key));
      }

      // Permit a file containing the control entry and the active append file.
      eventually(() -> "Completed tombstone files were not reclaimed: " + dataBytes() + " data bytes remain",
            () -> dataBytes() <= 2L * MAX_FILE_SIZE, 10, TimeUnit.SECONDS);
      var survivor = store.loadEntry("passivated");
      assertNotNull(survivor, "Compaction must not discard the passivated control");
      assertEquals("keep", survivor.getValue());

      // The index is an in-memory tree flushed on a clean stop, which is how the reporter saw it grow across
      // restarts. Without compaction the index keeps an entry for every removed memory-only key, so it grows in
      // proportion to the removed entries rather than to the single live one.
      cacheManager.stop();
      eventually(() -> "Index retained entries for removed memory-only keys: " + indexBytes() + " index bytes",
            () -> indexBytes() < 1024, 10, TimeUnit.SECONDS);
   }

   private long dataBytes() {
      return SoftIndexFileStoreTestUtils.dataDirectorySize(tmpDirectory, CACHE);
   }

   private long indexBytes() {
      return treeSize(Path.of(tmpDirectory, "index"));
   }

   private static long treeSize(Path root) {
      File[] files = root.toFile().listFiles();
      if (files == null) return 0;
      long total = 0;
      for (File file : files) {
         total += file.isDirectory() ? treeSize(file.toPath()) : file.length();
      }
      return total;
   }
}
