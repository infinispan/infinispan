package org.infinispan.persistence.sifs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.RandomAccessFile;
import java.lang.reflect.Constructor;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;

import org.infinispan.Cache;
import org.infinispan.commons.marshall.Marshaller;
import org.infinispan.commons.util.Util;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.configuration.global.GlobalConfigurationBuilder;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.test.AbstractInfinispanTest;
import org.infinispan.test.TestingUtil;
import org.infinispan.test.fwk.TestCacheManagerFactory;
import org.infinispan.testing.Testing;
import org.testng.annotations.AfterClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import io.reactivex.rxjava3.processors.FlowableProcessor;
import io.reactivex.rxjava3.processors.UnicastProcessor;

@Test(groups = "functional", testName = "persistence.sifs.SoftIndexFileStoreTombstoneAccountingRestartTest")
public class SoftIndexFileStoreTombstoneAccountingRestartTest extends AbstractInfinispanTest {
   private static final String CACHE = "tombstones";
   private static final int MAX_FILE_SIZE = 1024;
   private static final int STATS_RECORD_SIZE = 20;
   private final Path directory = Path.of(Testing.tmpDirectory(getClass()));

   @AfterClass(alwaysRun = true)
   public void removeDirectory() {
      Util.recursiveFileRemove(directory.toString());
   }

   @DataProvider(name = "snapshots")
   public Object[][] snapshots() {
      return new Object[][]{
            {"legacy-snapshot"}, {"missing-checkpoint"},
            {"partial-checkpoint"}, {"partial-stats-without-checkpoint"}
      };
   }

   @Test(dataProvider = "snapshots")
   public void testUncommittedOrLegacySnapshotRebuildsAndReclaimsFiles(String state) throws Exception {
      Path root = directory.resolve(state);
      EmbeddedCacheManager manager = createManager(root, 1, true);
      try {
         Cache<String, String> cache = manager.getCache(CACHE);
         // Each completed file contains live controls as well as garbage, so the threshold of 1 preserves it.
         // Distinct removed keys make every tombstone independently droppable after the restart.
         for (int i = 0; i < 160; ++i) {
            if (i % 8 == 0) {
               cache.put("control-" + i, "keep");
               cache.evict("control-" + i);
            }
            cache.put("removed-" + i, "memory-only");
            assertEquals("memory-only", cache.remove("removed-" + i));
         }
         NonBlockingSoftIndexFileStore<String, String> store = TestingUtil.getFirstStore(cache);
         Index index = TestingUtil.extractField(store, "index");
         awaitIndex(index);
         Compactor compactor = TestingUtil.extractField(store, "compactor");
         assertTrue(compactor.getFileStats().values().stream()
               .filter(Compactor.Stats::isCompleted).count() > 2);
         assertTrue(compactor.getFileStats().values().stream().filter(Compactor.Stats::isCompleted)
               .allMatch(stats -> stats.getFree() > 0 && stats.getFree() < stats.getTotal()
                     && !stats.isScheduled()), "Fixture must retain uncompacted tombstones");
         manager.stop();
         manager = null;

         long beforeRestart = dataBytes(root);
         assertTrue(beforeRestart > 4L * MAX_FILE_SIZE,
               "Reclamation must still be necessary before altering saved statistics");
         Path stats = indexDirectory(root).resolve("index.stats");
         Path checkpoint = indexDirectory(root).resolve("index-count");
         assertTrue(Files.isRegularFile(checkpoint), "A clean stop must publish the checkpoint");
         assertFalse(Files.exists(indexDirectory(root).resolve("index-count.tmp")));
         assertFalse(Files.exists(indexDirectory(root).resolve("index.stats.version")));
         assertFalse(Files.exists(indexDirectory(root).resolve("index.stats.checksum")));
         assertTrue(Files.size(stats) > 2L * STATS_RECORD_SIZE);
         assertEquals(0L, Files.size(stats) % STATS_RECORD_SIZE);
         assertTrue(SoftIndexFileStoreTestUtils.readStatsFile(root.toString(), CACHE, log).getFreeSize()
               > 4L * MAX_FILE_SIZE, "Persisted evidence must include tombstone bytes awaiting reclamation");

         switch (state) {
            case "legacy-snapshot" -> {
               // Old snapshots have no global magic, old segment magic, and may undercount tombstone bytes.
               byte[] counts = Files.readAllBytes(checkpoint);
               Files.write(checkpoint, java.util.Arrays.copyOfRange(counts, Integer.BYTES, counts.length));
               try (var files = Files.list(indexDirectory(root))) {
                  for (Path file : files.filter(path -> path.getFileName().toString().matches("index\\.\\d+")).toList()) {
                     try (RandomAccessFile segment = new RandomAccessFile(file.toFile(), "rw")) {
                        segment.writeInt(0x512ACEF3);
                     }
                  }
               }
               try (RandomAccessFile file = new RandomAccessFile(stats.toFile(), "rw")) {
                  for (long offset = 8; offset < file.length(); offset += STATS_RECORD_SIZE) {
                     file.seek(offset);
                     file.writeInt(0);
                  }
               }
            }
            case "missing-checkpoint" -> Files.delete(checkpoint);
            case "partial-checkpoint" -> {
               // Interrupted while writing the temporary checkpoint, before publication.
               Path temporary = checkpoint.resolveSibling("index-count.tmp");
               Files.move(checkpoint, temporary);
               try (RandomAccessFile file = new RandomAccessFile(temporary.toFile(), "rw")) {
                  file.setLength(3);
               }
            }
            case "partial-stats-without-checkpoint" -> {
               // Interrupted while rewriting stats: clean segment headers alone must not validate this snapshot.
               Files.delete(checkpoint);
               try (RandomAccessFile file = new RandomAccessFile(stats.toFile(), "rw")) {
                  file.setLength(STATS_RECORD_SIZE + 7);
               }
            }
            default -> throw new IllegalArgumentException(state);
         }
         assertEquals(beforeRestart, dataBytes(root), "Fixture mutation must leave all data files intact");

         manager = createManager(root, 0.5, true);
         cache = manager.getCache(CACHE);
         var restartedStore = TestingUtil.getFirstStoreWait(cache);
         for (int i = 0; i < 160; ++i) {
            assertNull(restartedStore.loadEntry("removed-" + i));
            if (i % 8 == 0) {
               var control = restartedStore.loadEntry("control-" + i);
               assertNotNull(control);
               assertEquals("keep", control.getValue());
            }
         }
         eventually(() -> "Unreclaimed data after " + state + ": " + dataBytes(root),
               () -> dataBytes(root) <= 4L * MAX_FILE_SIZE, 10, TimeUnit.SECONDS);
      } finally {
         if (manager != null) manager.stop();
      }
   }

   public void testNecessaryTombstonesSurviveRepeatedMovesWithoutRescheduling() throws Exception {
      Path root = directory.resolve("necessary");
      EmbeddedCacheManager manager = createManager(root, 0.5, false);
      try {
         Cache<String, String> cache = manager.getCache(CACHE);
         NonBlockingSoftIndexFileStore<String, String> store = TestingUtil.getFirstStore(cache);
         Compactor compactor = TestingUtil.extractField(store, "compactor");
         Index index = TestingUtil.extractField(store, "index");
         Marshaller marshaller = TestingUtil.extractField(store, "marshaller");
         FileProvider provider = TestingUtil.extractField(store, "fileProvider");
         FlowableProcessor<CompletableFuture<Void>> processor = TestingUtil.extractField(compactor, "processor");
         FlowableProcessor<CompletableFuture<Void>> capturedProcessor =
               UnicastProcessor.<CompletableFuture<Void>>create().toSerialized();
         var scheduledRequests = new ConcurrentLinkedQueue<CompletableFuture<Void>>();
         capturedProcessor.subscribe(scheduledRequests::add);
         // Capture automatic scheduling so this test can move only selected files, for a bounded number of rounds.
         // In particular, never dispatch requests for the files containing the old values.
         TestingUtil.replaceField(capturedProcessor, "processor", compactor, Compactor.class);
         List<String> keys = new ArrayList<>();
         List<EntryInfo> oldRecords = new ArrayList<>();
         Set<Integer> oldFiles = new HashSet<>();
         List<Integer> rescheduledOutputs = new ArrayList<>();
         try {
            for (int i = 0; i < 16; ++i) {
               String key = "target-" + i + "-" + "k".repeat(180);
               keys.add(key);
               cache.put(key, "v".repeat(256));
               awaitIndex(index);
               EntryInfo old = info(index, marshaller, key);
               oldRecords.add(old);
               oldFiles.add(old.file);
            }
            cache.put("separator", "s".repeat(900));
            for (String key : keys) assertNotNull(cache.remove(key));
            // Roll the append file so every selected tombstone file is closed before the first move.
            cache.put("tail", "t".repeat(900));
            awaitIndex(index);
            Set<Integer> sources = tombstoneFiles(index, marshaller, keys);
            assertTrue(sources.stream().noneMatch(oldFiles::contains));
            assertTrue(sources.stream().noneMatch(provider::isLogFile));

            Set<String> movedEveryRound = new HashSet<>(keys);
            for (int round = 0; round < 3; ++round) {
               Set<Integer> selected = tombstoneFiles(index, marshaller, keys);
               selected.removeIf(provider::isLogFile);
               assertFalse(selected.isEmpty(), "Each round must really move a completed tombstone file");
               assertTrue(selected.stream().noneMatch(oldFiles::contains), "Old values must stay outside selection");
               Set<String> moving = new HashSet<>();
               for (String key : keys) {
                  if (selected.contains(info(index, marshaller, key).file)) moving.add(key);
               }
               movedEveryRound.retainAll(moving);
               for (int file : selected) compactSelectedFile(processor, file);
               awaitIndex(index);
               for (int i = 0; i < keys.size(); ++i) {
                  EntryInfo current = info(index, marshaller, keys.get(i));
                  assertEquals(2, current.numRecords, "Moving must preserve the older record dependency");
                  assertTrue(current.offset < 0, "A necessary tombstone must remain indexed");
                  assertFalse(selected.contains(current.file), "The selected tombstone must actually move");
                  assertNull(TestingUtil.getFirstStoreWait(cache).loadEntry(keys.get(i)));
                  EntryInfo old = oldRecords.get(i);
                  try (FileProvider.Handle handle = provider.getFile(old.file)) {
                     assertNotNull(handle, "The older value file must remain present");
                     assertTrue(EntryRecord.readEntryHeader(handle, old.offset).valueLength() > 0);
                  }
               }
            }
            assertFalse(movedEveryRound.isEmpty(), "At least one necessary tombstone must move in all three rounds");

            Set<Integer> outputs = tombstoneFiles(index, marshaller, keys);
            outputs.removeIf(provider::isLogFile);
            assertFalse(outputs.isEmpty());
            assertFalse(scheduledRequests.isEmpty(), "The scheduling capture must observe requests");
            for (int output : outputs) {
               Compactor.Stats stats = compactor.getFileStats().get(output);
               assertNotNull(stats);
               assertTrue(stats.isCompleted());
               if (stats.isScheduled()) rescheduledOutputs.add(output);
            }
         } finally {
            TestingUtil.replaceField(processor, "processor", compactor, Compactor.class);
            capturedProcessor.onComplete();
         }

         manager.stop();
         manager = null;
         // Force reconstruction while the original value files still exist: dropping a needed tombstone resurrects data.
         Files.delete(indexDirectory(root).resolve("index-count"));
         manager = createManager(root, 0.5, false);
         cache = manager.getCache(CACHE);
         for (String key : keys) assertNull(cache.get(key), "Rebuild must not resurrect the older value");
         assertEquals("s".repeat(900), cache.get("separator"));
         assertEquals("t".repeat(900), cache.get("tail"));
         assertTrue(rescheduledOutputs.isEmpty(),
               "Completed outputs containing necessary tombstones immediately rescheduled: " + rescheduledOutputs);
      } finally {
         if (manager != null) manager.stop();
      }
   }

   private static EntryInfo info(Index index, Marshaller marshaller, String key) throws Exception {
      EntryInfo info = index.getInfo(key, 0, Index.toIndexKey(marshaller.objectToBuffer(key)));
      assertNotNull(info);
      return info;
   }

   private static Set<Integer> tombstoneFiles(Index index, Marshaller marshaller, List<String> keys) throws Exception {
      Set<Integer> files = new HashSet<>();
      for (String key : keys) {
         EntryInfo info = info(index, marshaller, key);
         assertTrue(info.offset < 0);
         files.add(info.file);
      }
      return files;
   }

   private static void compactSelectedFile(FlowableProcessor<CompletableFuture<Void>> processor, int file) throws Exception {
      // The existing force-all helper would also select the old values that make these tombstones necessary.
      Class<?> requestClass = Class.forName(Compactor.class.getName() + "$CompactionRequest");
      Constructor<?> constructor = requestClass.getDeclaredConstructor(int.class);
      constructor.setAccessible(true);
      CompletableFuture<?> request = (CompletableFuture<?>) constructor.newInstance(file);
      @SuppressWarnings("unchecked")
      CompletableFuture<Void> typedRequest = (CompletableFuture<Void>) request;
      processor.onNext(typedRequest);
      request.get(10, TimeUnit.SECONDS);
   }

   private static void awaitIndex(Index index) throws Exception {
      index.ensureRunOnLast(() -> { }).toCompletableFuture().get(10, TimeUnit.SECONDS);
   }

   private static EmbeddedCacheManager createManager(Path root, double threshold, boolean passivation) {
      GlobalConfigurationBuilder global = new GlobalConfigurationBuilder();
      global.globalState().enable().persistentLocation(root.toString());
      EmbeddedCacheManager manager = TestCacheManagerFactory.newDefaultCacheManager(true, global, new ConfigurationBuilder());
      ConfigurationBuilder builder = new ConfigurationBuilder();
      builder.clustering().hash().numSegments(1);
      builder.expiration().wakeUpInterval(-1);
      builder.persistence().passivation(passivation).addSoftIndexFileStore()
            .dataLocation(root.resolve("data").toString()).indexLocation(root.resolve("index").toString())
            .segmented(false).maxFileSize(MAX_FILE_SIZE).compactionThreshold(threshold);
      TestingUtil.defineConfiguration(manager, CACHE, builder.build());
      return manager;
   }

   private static Path indexDirectory(Path root) {
      return root.resolve("index").resolve(CACHE).resolve("index");
   }

   private static long dataBytes(Path root) {
      return SoftIndexFileStoreTestUtils.dataDirectorySize(root.toString(), CACHE);
   }
}
