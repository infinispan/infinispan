package org.infinispan.persistence.sifs;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import org.infinispan.commons.util.IntSets;
import org.infinispan.commons.util.Util;
import org.infinispan.configuration.cache.Configuration;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.persistence.BaseNonBlockingStoreTest;
import org.infinispan.persistence.spi.MarshallableEntry;
import org.infinispan.persistence.spi.NonBlockingStore;
import org.infinispan.reactive.internal.subscriptions.AsyncSubscription;
import org.infinispan.test.Mocks;
import org.infinispan.test.TestingUtil;
import org.infinispan.test.fwk.CheckPoint;
import org.infinispan.testing.Exceptions;
import org.infinispan.testing.Testing;
import org.infinispan.util.PersistenceMockUtil;
import org.infinispan.util.concurrent.BlockingManager;
import org.mockito.Mockito;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import io.reactivex.rxjava3.processors.FlowableProcessor;
import io.reactivex.rxjava3.processors.UnicastProcessor;
import io.reactivex.rxjava3.subscribers.TestSubscriber;

@Test(groups = "unit", testName = "persistence.sifs.SoftIndexFileStoreTest")
public class SoftIndexFileStoreTest extends BaseNonBlockingStoreTest {

   protected String tmpDirectory;

   @BeforeClass(alwaysRun = true)
   protected void setUpTempDir() {
      tmpDirectory = Testing.tmpDirectory(getClass());
   }

   @AfterClass(alwaysRun = true)
   protected void clearTempDir() {
      Util.recursiveFileRemove(tmpDirectory);
   }

   @Override
   protected NonBlockingStore createStore() {
      return new NonBlockingSoftIndexFileStore();
   }

   @Override
   protected Configuration buildConfig(ConfigurationBuilder configurationBuilder) {
      configurationBuilder.clustering().hash().numSegments(2);
      return configurationBuilder.persistence()
            .addSoftIndexFileStore()
            .dataLocation(Paths.get(tmpDirectory, "data").toString())
            .indexLocation(Paths.get(tmpDirectory, "index").toString())
            .maxFileSize(1000)
            .build();
   }

   // test for ISPN-5753
   public void testOverrideWithExpirableAndCompaction() {
      // write immortal entry
      store.write(marshalledEntry(internalCacheEntry("key", "value1", -1)));
      writeGibberish(-1, true); // make sure that compaction happens - value1 is compacted
      store.write(marshalledEntry(internalCacheEntry("key", "value2", 1)));
      timeService.advance(2);
      writeGibberish(-1, true); // make sure that compaction happens - value2 expires
      store.stop();
      startStore(store);
      // value1 has been overwritten and value2 has expired
      MarshallableEntry entry = store.loadEntry("key");
      assertNull(entry, entry != null ? entry.getKey() + "=" + entry.getValue() : null);
   }

   private void writeGibberish(long lifespan, boolean shouldDelete) {
      for (int i = 0; i < 100; ++i) {
         store.write(marshalledEntry(internalCacheEntry("foo" + i, "bar", lifespan)));
         if (shouldDelete) {
            store.delete("foo" + i);
         }
      }
   }

   public void testStopWithCompactorIndexNotComplete() throws InterruptedException, ExecutionException, TimeoutException {
      long lifespan = 10;
      store.write(marshalledEntry(internalCacheEntry("never", "dies", -1)));
      writeGibberish(lifespan, false);

      store.write(marshalledEntry(internalCacheEntry("foo" + 0, "bar", -1)));

      timeService.advance(lifespan + 1);

      Compactor compactor = TestingUtil.extractField(store.delegate(), "compactor");

      if (compactor.getFiles().isEmpty()) {
         fail("Compactor needs to have more than one file, had: " + compactor.getFileStats());
      }

      Index index = TestingUtil.extractField(compactor, "index");

      FlowableProcessor<IndexRequest>[] processors = TestingUtil.extractField(index, "flowableProcessors");
      assertEquals(2, processors.length);

      FlowableProcessor<IndexRequest> original = processors[0];

      Queue<IndexRequest> queue = new ArrayDeque<>();
      UnicastProcessor<IndexRequest> unicastProcessor = UnicastProcessor.create();
      unicastProcessor.serialize().subscribe(queue::add);

      processors[0] = unicastProcessor;

      CountDownLatch latch = new CountDownLatch(1);

      // We don't care about the actual expiration sub info
      Compactor.CompactionExpirationSubscriber expSub = new Compactor.CompactionExpirationSubscriber() {
         @Override
         public void onEntryPosition(EntryPosition entryPosition) {
         }

         @Override
         public void onEntryEntryRecord(EntryRecord entryRecord) {
         }

         @Override
         public void onComplete() {
            latch.countDown();
         }

         @Override
         public void onError(Throwable t) {
         }
      };

      fork(() -> compactor.performExpirationCompaction(expSub));

      // Compaction shouldn't complete as indexing wasn't allowed to proceed
      assertFalse(latch.await(100, TimeUnit.MILLISECONDS));

      // Finally let the indexing continue
      processors[0] = original;
      queue.forEach(original::onNext);

      // Now expiration compaction should finish as indexing will occur
      assertTrue(latch.await(10, TimeUnit.SECONDS));

      // The stop method blocks for NBSIS as we are faking the blocking manager
      Future<CompletionStage<Void>> stage = fork(() -> store.stop());

      CompletionStage<Void> innerStage = stage.get(10, TimeUnit.SECONDS);

      innerStage.toCompletableFuture().get(10, TimeUnit.SECONDS);

      // Restart to prevent other test failures
      startStore(store);
   }

   public void testCompactLogFileNotInTemporaryTable() throws InterruptedException, TimeoutException, ExecutionException {
      Compactor compactor = TestingUtil.extractField(store.delegate(), "compactor");
      LogAppender logAppender = TestingUtil.extractField(store.delegate(), "logAppender");

      CheckPoint checkPoint = new CheckPoint();
      checkPoint.triggerForever(Mocks.AFTER_RELEASE);
      TemporaryTable original = Mocks.blockingFieldMock(checkPoint, TemporaryTable.class, logAppender, LogAppender.class, "temporaryTable",
            (stubber, temporaryTable) -> stubber.when(temporaryTable).set(anyInt(), any(), anyInt(), anyInt()));

      // Use fork as the index update in the table is blocked
      Future<Void> future = fork(() -> store.write(marshalledEntry(internalCacheEntry("foo", "bar", -1))));

      checkPoint.awaitStrict(Mocks.BEFORE_INVOCATION, 10, TimeUnit.SECONDS);

      Exceptions.expectException(TimeoutException.class, () -> future.get(10, TimeUnit.MILLISECONDS));

      // Put the original table back so our compaction request can work
      TestingUtil.replaceField(original, "temporaryTable", logAppender, LogAppender.class);

      TestSubscriber<Object> testSubscriber = TestSubscriber.create();
      testSubscriber.onSubscribe(new AsyncSubscription());

      // We don't care about the actual expiration sub info
      Compactor.CompactionExpirationSubscriber expSub = new Compactor.CompactionExpirationSubscriber() {
         @Override
         public void onEntryPosition(EntryPosition entryPosition) {
         }

         @Override
         public void onEntryEntryRecord(EntryRecord entryRecord) {
         }

         @Override
         public void onComplete() {
            testSubscriber.onComplete();
         }

         @Override
         public void onError(Throwable t) {
            testSubscriber.onError(t);
         }
      };

      compactor.performExpirationCompaction(expSub);

      testSubscriber.awaitDone(10, TimeUnit.SECONDS)
            .assertComplete().assertNoErrors();

      checkPoint.triggerForever(Mocks.BEFORE_RELEASE);

      future.get(10, TimeUnit.SECONDS);
   }

   public void testWriteDuringCompaction() throws Exception {
      Compactor compactor = TestingUtil.extractField(store.delegate(), "compactor");
      CheckPoint checkPoint = new CheckPoint();

      TemporaryTable ignore = Mocks.blockingFieldMock(checkPoint, TemporaryTable.class, compactor, Compactor.class, "temporaryTable",
            (stubber, table) -> stubber.when(table).get(anyInt(), any()));

      store.write(marshalledEntry(internalCacheEntry("foo", "bar", 10)));

      AtomicInteger expired = new AtomicInteger(0);
      TestSubscriber<Object> testSubscriber = TestSubscriber.create();
      testSubscriber.onSubscribe(new AsyncSubscription());
      // We don't care about the actual expiration sub info
      Compactor.CompactionExpirationSubscriber sub = new Compactor.CompactionExpirationSubscriber() {
         @Override
         public void onEntryPosition(EntryPosition entryPosition) {
         }

         @Override
         public void onEntryEntryRecord(EntryRecord entryRecord) {
            expired.incrementAndGet();
         }

         @Override
         public void onComplete() {
            testSubscriber.onComplete();
         }

         @Override
         public void onError(Throwable t) {
            testSubscriber.onError(t);
         }
      };

      timeService.advance(11);

      Future<Void> compaction = fork(() -> compactor.performExpirationCompaction(sub));
      checkPoint.awaitStrict(Mocks.BEFORE_INVOCATION, 10, TimeUnit.SECONDS);

      // Compaction is still running.
      testSubscriber.assertNotComplete();

      // We write a new entry, concurrently modifying the file during compaction.
      store.write(marshalledEntry(internalCacheEntry("newer", "entry", 10)));

      // Allow compaction to run.
      checkPoint.trigger(Mocks.BEFORE_RELEASE);

      checkPoint.awaitStrict(Mocks.AFTER_INVOCATION, 10, TimeUnit.SECONDS);
      checkPoint.triggerForever(Mocks.AFTER_RELEASE);

      // Compaction finishes successfully.
      eventually(compaction::isDone);
      compaction.get(10, TimeUnit.SECONDS);
      testSubscriber.awaitDone(10, TimeUnit.SECONDS)
            .assertComplete().assertNoErrors();

      // Only a single entry was expired.
      assertThat(expired.get()).isEqualTo(1);
   }

   public void testConcurrentWriteDuringLogFileExpiration() throws Exception {
      Compactor compactor = TestingUtil.extractField(store.delegate(), "compactor");
      CheckPoint checkPoint = new CheckPoint();

      // Block replaceOrLock in the compactor's temporaryTable - this pauses compaction
      // after the tombstone is written to disk but before the IndexRequest is created
      Mocks.blockingFieldMock(checkPoint, TemporaryTable.class, compactor, Compactor.class, "temporaryTable",
            (stubber, table) -> stubber.when(table).replaceOrLock(anyInt(), any(), anyInt(), anyInt(), anyInt(), anyInt()));

      store.write(marshalledEntry(internalCacheEntry("key", "value", 10)));

      AtomicInteger expired = new AtomicInteger(0);
      TestSubscriber<Object> testSubscriber = TestSubscriber.create();
      testSubscriber.onSubscribe(new AsyncSubscription());
      Compactor.CompactionExpirationSubscriber sub = new Compactor.CompactionExpirationSubscriber() {
         @Override
         public void onEntryPosition(EntryPosition entryPosition) {
         }

         @Override
         public void onEntryEntryRecord(EntryRecord entryRecord) {
            expired.incrementAndGet();
         }

         @Override
         public void onComplete() {
            testSubscriber.onComplete();
         }

         @Override
         public void onError(Throwable t) {
            testSubscriber.onError(t);
         }
      };

      timeService.advance(11);

      Future<Void> compaction = fork(() -> compactor.performExpirationCompaction(sub));

      // Compaction has written the tombstone for the expired entry but is blocked
      // before submitting the IndexRequest
      checkPoint.awaitStrict(Mocks.BEFORE_INVOCATION, 10, TimeUnit.SECONDS);

      // Simulate concurrent activation/write for the same key while compaction is paused
      store.write(marshalledEntry(internalCacheEntry("key", "newvalue", -1)));

      // Release compaction - the staleness check should discard the compactor's
      // stale tombstone since the index was updated by the concurrent write
      checkPoint.trigger(Mocks.BEFORE_RELEASE);

      checkPoint.awaitStrict(Mocks.AFTER_INVOCATION, 10, TimeUnit.SECONDS);
      checkPoint.triggerForever(Mocks.AFTER_RELEASE);

      eventually(compaction::isDone);
      compaction.get(10, TimeUnit.SECONDS);
      testSubscriber.awaitDone(10, TimeUnit.SECONDS)
            .assertComplete().assertNoErrors();

      assertThat(expired.get()).isEqualTo(1);

      // The entry must still be loadable - the compactor's stale tombstone was discarded
      MarshallableEntry<?, ?> entry = store.loadEntry("key");
      assertNotNull(entry, "Entry was lost due to compaction race condition");
      assertEquals("newvalue", entry.getValue());
   }

   public void testRemoveSegmentsCleansUpProperly() throws ExecutionException, InterruptedException, TimeoutException {
      Compactor compactor = TestingUtil.extractField(store.delegate(), "compactor");
      var fileStats = compactor.getFileStats();
      assertEquals(0, fileStats.size());
      // We force the entry into segment 0
      TestingUtil.join(store.write(0, marshalledEntry(internalCacheEntry("foo", "bar", 10))));

      // Now remove the segment
      TestingUtil.join(store.removeSegments(IntSets.immutableSet(0)));

      assertNull(TestingUtil.join(store.load(0, "foo")));

      verifyStatsHaveNoData(-77, fileStats);

      // Add the segment back... the value should be gone still
      TestingUtil.join(store.addSegments(IntSets.immutableSet(0)));

      assertNull(TestingUtil.join(store.load(0, "foo")));

      // Note this is -77 since we don't set the size of the file until we complete it or shutdown
      verifyStatsHaveNoData(-77, fileStats);

      // Stop the store so we can restart to test if the entry is still gone or not
      store.stopAndWait();

      // Restart to prevent other test failures
      startStore(store);

      // Technically this will fail if the index is deleted... however that is not an issue as this test is
      // really for DIST Cache mode, and the store should ALWAYS have purgeOnStartup enabled which would prevent this from
      // being an issue
      assertNull(TestingUtil.join(store.load(0, "foo")));

      compactor = TestingUtil.extractField(store.delegate(), "compactor");

      // When the store restarted it compacted the file away
      fileStats = compactor.getFileStats();
      assertTrue(fileStats.isEmpty(), "fileStats were: " + fileStats);

      assertEquals(0, SoftIndexFileStoreTestUtils.dataDirectorySize(tmpDirectory, "mock-cache"));
   }

   private void verifyStatsHaveNoData(long expected, ConcurrentMap<Integer, Compactor.Stats> fileStats) {
      long sizeAfterAddingBack = 0;
      // Note stats file still may be empty here
      for (Compactor.Stats stats : fileStats.values()) {
         sizeAfterAddingBack -= stats.getFree();
         if (stats.getTotal() > 0) {
            sizeAfterAddingBack += stats.getTotal();
         }
      }

      assertEquals(expected, sizeAfterAddingBack);
   }

   public void testFileStatsWriteNotOwnedSegment() throws ExecutionException, InterruptedException, TimeoutException {
      Compactor compactor = TestingUtil.extractField(store.delegate(), "compactor");
      var fileStats = compactor.getFileStats();
      assertEquals(0, fileStats.size());

      TestingUtil.join(store.write(0, marshalledEntry(internalCacheEntry("foo-0", "bar-0", 10))));

      assertTrue(fileStats.isEmpty());

      TestingUtil.join(store.removeSegments(IntSets.immutableSet(1)));

      TestingUtil.join(store.write(1, marshalledEntry(internalCacheEntry("foo-1", "bar-1", 10))));

      // This should contain free data since we wrote an entry to a segment that we no longer own
      verifyStatsHaveNoData(-81, fileStats);
   }

   public void testFileStatsAfterRemovingSegment() throws ExecutionException, InterruptedException, TimeoutException {
      Compactor compactor = TestingUtil.extractField(store.delegate(), "compactor");
      var fileStats = compactor.getFileStats();
      assertEquals(0, fileStats.size());

      TestingUtil.join(store.write(1, marshalledEntry(internalCacheEntry("foo-1", "bar-1", 10))));

      TestingUtil.join(store.removeSegments(IntSets.immutableSet(1)));

      // This should contain free data since we wrote an entry to a segment that we no longer own
      verifyStatsHaveNoData(-81, fileStats);
   }

   public void testFileStatsAfterRemovingWithRemovedEntry() throws ExecutionException, InterruptedException, TimeoutException {
      Compactor compactor = TestingUtil.extractField(store.delegate(), "compactor");
      var fileStats = compactor.getFileStats();
      assertEquals(0, fileStats.size());

      TestingUtil.join(store.write(1, marshalledEntry(internalCacheEntry("foo-1", "bar-1", 10))));

      TestingUtil.join(store.delete(1, "foo-1"));

      // Only the old value is reclaimable while the tombstone still masks it.
      verifyStatsHaveNoData(-81, fileStats);

      TestingUtil.join(store.removeSegments(IntSets.immutableSet(1)));

      // After removing the segment even the removed entries are updated in stats
      verifyStatsHaveNoData(-123, fileStats);
   }

   @DataProvider(name = "booleans")
   Object[][] booleans() {
      return new Object[][]{
            {Boolean.TRUE}, {Boolean.FALSE}};
   }

   @Test(dataProvider = "booleans")
   public void testWriteDuringStop(boolean deleteIndexes) throws InterruptedException, TimeoutException, ExecutionException {
      LogAppender logAppender = TestingUtil.extractField(store.delegate(), "logAppender");

      // This will block the write until after it is written to the logAppender but hasn't completed yet, which means
      // it won't be able to write to the index
      CheckPoint putCheckPoint = new CheckPoint();
      putCheckPoint.triggerForever(Mocks.AFTER_RELEASE);
      Mocks.blockingFieldMock(putCheckPoint, FlowableProcessor.class, logAppender, LogAppender.class, "completionProcessor",
            (stub, processor) -> stub.when(processor).onNext(Mockito.any()));

      Future<Void> putFuture = fork(() -> TestingUtil.join(store.write(1, marshalledEntry(internalCacheEntry("foo-231", "bar-231", -1)))));
      putCheckPoint.awaitStrict(Mocks.BEFORE_INVOCATION, 10, TimeUnit.SECONDS);

      Future<Void> stopFuture = fork(() -> TestingUtil.join(store.stop()));
      // Just an extra sleep to let stop hopefully break things - we can't wait for it to complete as the stop
      // should confirm the write is done first
      Thread.sleep(10);

      putCheckPoint.triggerForever(Mocks.BEFORE_RELEASE);

      putFuture.get(10, TimeUnit.SECONDS);

      stopFuture.get(10, TimeUnit.SECONDS);

      if (deleteIndexes) {
         Util.recursiveFileRemove(Paths.get(tmpDirectory, "index"));
      }

      startStore(store);

      assertNotNull(TestingUtil.join(store.load(1, "foo-231")), "bar-231");
   }

   private <V> V performWhileStarting(Supplier<V> callable) throws InterruptedException, TimeoutException, ExecutionException {
      return performWhileStarting(callable, false);
   }

   private <V> V performWhileStarting(Supplier<V> callable, boolean purge) throws InterruptedException, TimeoutException, ExecutionException {
      PersistenceMockUtil.InvocationContextBuilder builder = new PersistenceMockUtil.InvocationContextBuilder(getClass(), configuration, getMarshaller())
            .setTimeService(timeService)
            .setKeyPartitioner(keyPartitioner);

      CheckPoint checkPoint = new CheckPoint();
      checkPoint.triggerForever(Mocks.AFTER_RELEASE);
      Mocks.blockingFieldMock(checkPoint, BlockingManager.class,
            builder, PersistenceMockUtil.InvocationContextBuilder.class, "blockingManager", (stub, mock) ->
                  stub.when(mock).runBlocking(any(), anyString()));

      Future<Void> startFuture = fork(() -> {
         var context = builder.build();
         if (purge) {
            context = Mockito.spy(context);
            Mockito.doReturn(true).when(context).canStoreDirectlyPurgeOnStartup();
         }
         store.startAndWait(context);
      });

      // Wait until we are about to try to rebuild the index
      checkPoint.awaitStrict(Mocks.BEFORE_INVOCATION, 10, TimeUnit.SECONDS);

      V result = callable.get();

      checkPoint.triggerForever(Mocks.BEFORE_RELEASE);

      startFuture.get(10, TimeUnit.SECONDS);

      return result;
   }

   public void testRestartWhileNotOwningSomeSegments() throws ExecutionException, InterruptedException, TimeoutException, IOException {
      // Remove the first segment
      TestingUtil.join(store.removeSegments(IntSets.immutableRangeSet(1)));

      TestingUtil.join(store.stop());

      // We replace the index so we can verify what happened during startup
      Index index = performWhileStarting(() -> Mocks.replaceFieldWithSpy(store.delegate(), "index"));

      verify(index).load();
      verify(index, never()).reset();
   }

   public void testRestartReusesSequenceId() throws ExecutionException, InterruptedException, TimeoutException, IOException {
      // Write an entry to make sure sequence is an actual value
      store.write(marshalledEntry(internalCacheEntry("never", "dies", -1)));

      TestingUtil.join(store.stop());

      // We replace the index so we can verify what happened during startup
      Index index = performWhileStarting(() -> Mocks.replaceFieldWithSpy(store.delegate(), "index"));

      verify(index).load();
      verify(index).getMaxSeqId();
      verify(index, never()).getOrCalculateMaxSeqId();
   }

   @Test(dataProvider = "booleans")
   public void testPurgeInvalidatesCheckpointBeforeClearing(boolean invalidationFails) throws Exception {
      store.write(marshalledEntry(internalCacheEntry("purge-control", "keep", -1)));
      Index original = TestingUtil.extractField(store.delegate(), "index");
      File checkpoint = TestingUtil.extractField(original, "indexSizeFile");
      store.stopAndWait();
      assertTrue(checkpoint.isFile());
      long dataBytes = SoftIndexFileStoreTestUtils.dataDirectorySize(tmpDirectory, "mock-cache");
      assertTrue(dataBytes > 0);
      Path blocker = checkpoint.toPath().resolve("blocker");
      if (invalidationFails) {
         Files.delete(checkpoint.toPath());
         Files.createDirectory(checkpoint.toPath());
         Files.writeString(blocker, "Prevent checkpoint invalidation");
      }
      Queue<FileProvider> providers = new ArrayDeque<>();
      Supplier<Index> spies = () -> {
         providers.add(Mocks.replaceFieldWithSpy(store.delegate(), "fileProvider"));
         return Mocks.replaceFieldWithSpy(store.delegate(), "index");
      };
      if (invalidationFails) {
         try {
            Throwable failure = Exceptions.extractException(() -> performWhileStarting(spies, true));
            assertNotNull(failure, "Checkpoint invalidation failure must abort startup");
            Exceptions.assertRootCause(java.nio.file.DirectoryNotEmptyException.class, failure);
            verify(providers.remove(), never()).clear();
            assertEquals(dataBytes, SoftIndexFileStoreTestUtils.dataDirectorySize(tmpDirectory, "mock-cache"),
                  "Failed checkpoint invalidation must leave data untouched");
         } finally {
            Files.deleteIfExists(blocker);
            Files.delete(checkpoint.toPath());
            // Shut down the partially started components, then discard that empty index before recovery.
            store.stopAndWait();
            Files.deleteIfExists(checkpoint.toPath());
            startStore(store);
         }
         assertEquals("keep", store.loadEntry("purge-control").getValue());
      } else {
         Index index = performWhileStarting(spies, true);
         FileProvider provider = providers.remove();
         var order = Mockito.inOrder(index, provider);
         order.verify(index).reset();
         order.verify(provider).clear();
         verify(index, never()).load();
         assertFalse(checkpoint.exists());
         assertNull(store.loadEntry("purge-control"));
      }
   }

   public void testFailedCheckpointPublicationRebuilds() throws Exception {
      store.write(marshalledEntry(internalCacheEntry("publication-control", "keep", -1)));
      Index original = TestingUtil.extractField(store.delegate(), "index");
      File checkpoint = TestingUtil.extractField(original, "indexSizeFile");
      FileProvider dataProvider = TestingUtil.extractField(store.delegate(), "fileProvider");
      Path temporary = checkpoint.toPath().resolveSibling("index-count.tmp");
      // Fail opening the temporary checkpoint after the segment and stats writes have finished.
      Files.createDirectory(temporary);
      Path blocker = temporary.resolve("blocker");
      Files.writeString(blocker, "Prevent checkpoint publication");
      try {
         Throwable failure = Exceptions.extractException(() -> store.stopAndWait());
         assertNotNull(failure, "Failed temporary checkpoint creation must fail shutdown");
         assertTrue(Exceptions.getRootCause(failure) instanceof IOException);
         assertFalse(checkpoint.exists());
         assertTrue(Files.isRegularFile(temporary.resolveSibling("index.stats")));
      } finally {
         dataProvider.stop();
         Files.deleteIfExists(blocker);
         Files.delete(temporary);
         startStore(store);
      }
      assertEquals("keep", store.loadEntry("publication-control").getValue());
   }

   @Test(dataProvider = "booleans")
   public void testEmptySnapshotCheckpoint(boolean legacySnapshot) throws Exception {
      Index original = TestingUtil.extractField(store.delegate(), "index");
      File checkpoint = TestingUtil.extractField(original, "indexSizeFile");
      store.stopAndWait();
      assertTrue(checkpoint.isFile());
      if (legacySnapshot) {
         // Old all-empty snapshots may have no segment header from which to discover the accounting version.
         byte[] counts = Files.readAllBytes(checkpoint.toPath());
         Files.write(checkpoint.toPath(), java.util.Arrays.copyOfRange(counts, Integer.BYTES, counts.length));
         for (int i = 0; i < segmentCount; ++i) {
            Files.write(checkpoint.toPath().resolveSibling("index." + i), new byte[0]);
         }
      }
      Index index = performWhileStarting(() -> Mocks.replaceFieldWithSpy(store.delegate(), "index"));
      verify(index).load();
      if (legacySnapshot) {
         verify(index).reset();
      } else {
         verify(index, never()).reset();
      }
      assertFalse(checkpoint.exists(), "Startup must consume the checkpoint even for an empty store");
      assertNull(store.loadEntry("missing"));
   }

   public void testShutdownPublishesCheckpointAfterSegments() throws Exception {
      store.write(marshalledEntry(internalCacheEntry("checkpoint-control", "keep", -1)));
      Index index = TestingUtil.extractField(store.delegate(), "index");
      File checkpoint = TestingUtil.extractField(index, "indexSizeFile");
      CheckPoint checkPoint = new CheckPoint();
      checkPoint.triggerForever(Mocks.AFTER_RELEASE);
      Mocks.blockingFieldMock(checkPoint, FileProvider.class, index, Index.class, "indexFileProvider",
            (stub, provider) -> stub.when(provider).stop());
      Future<Void> stop = fork(() -> store.stopAndWait());
      try {
         checkPoint.awaitStrict(Mocks.BEFORE_INVOCATION, 10, TimeUnit.SECONDS);
         assertFalse(checkpoint.exists(), "Completed segments must not publish the store-wide checkpoint");
         for (int i = 0; i < segmentCount; ++i) {
            try (RandomAccessFile segment = new RandomAccessFile(checkpoint.toPath().resolveSibling("index." + i).toFile(), "r")) {
               assertEquals(0x512ACEF4, segment.readInt(), "Each segment should be ready before global publication");
            }
         }
      } finally {
         checkPoint.triggerForever(Mocks.BEFORE_RELEASE);
         stop.get(10, TimeUnit.SECONDS);
      }
      assertTrue(checkpoint.isFile());
      try (RandomAccessFile count = new RandomAccessFile(checkpoint, "r")) {
         assertEquals(0x512ACEF4, count.readInt());
      }
      Path directory = checkpoint.toPath().getParent();
      assertTrue(Files.isRegularFile(directory.resolve("index.stats")));
      assertFalse(Files.exists(directory.resolve("index-count.tmp")));
      Index restarted = performWhileStarting(() -> Mocks.replaceFieldWithSpy(store.delegate(), "index"));
      verify(restarted).load();
      verify(restarted, never()).reset();
      assertFalse(checkpoint.exists());
      assertEquals("keep", store.loadEntry("checkpoint-control").getValue());
   }

   public void testCleanRestartKeepsNecessaryTombstoneWithoutWalkingIndex() throws Exception {
      String key = "necessary-tombstone";
      int segment = store.getKeyPartitioner().getSegment(key);
      store.write(marshalledEntry(internalCacheEntry(key, "old-value", -1)));
      Index originalIndex = TestingUtil.extractField(store.delegate(), "index");
      originalIndex.ensureRunOnLast(() -> { }).toCompletableFuture().get(10, TimeUnit.SECONDS);
      byte[] serializedKey = Index.toIndexKey(getMarshaller().objectToBuffer(key));
      int valueFile = originalIndex.getInfo(key, segment, serializedKey).file;
      // Enough live entries to give both segment trees inner roots. Keep the old-value file mostly live.
      for (int i = 0; i < 1024; ++i) {
         store.write(marshalledEntry(internalCacheEntry("live-" + i, "keep", -1)));
      }
      store.delete(key);
      // Keep the tombstone's file below the threshold even with the pinned baseline's accounting.
      store.write(marshalledEntry(internalCacheEntry("tombstone-control", "p".repeat(256), -1)));
      originalIndex.ensureRunOnLast(() -> { }).toCompletableFuture().get(10, TimeUnit.SECONDS);
      Index.Segment[] indexedSegments = TestingUtil.extractField(originalIndex, "segments");
      for (Index.Segment indexedSegment : indexedSegments) {
         Object root = TestingUtil.extractField(indexedSegment.tree, "root");
         assertEquals("InnerNode", root.getClass().getSimpleName(), "Every segment must have an inner root");
      }
      EntryInfo original = originalIndex.getInfo(key, segment, serializedKey);
      assertNotNull(original);
      assertTrue(original.offset < 0);
      assertEquals(2, original.numRecords);
      int tombstoneFile = original.file;
      assertTrue(tombstoneFile != valueFile, "The tombstone must mask an older record in another file");
      store.stopAndWait();

      Queue<FileProvider> providers = new ArrayDeque<>();
      Index index = performWhileStarting(() -> {
         Index spy = Mocks.replaceFieldWithSpy(store.delegate(), "index");
         providers.add(Mocks.replaceFieldWithSpy(spy, "dataFileProvider"));
         return spy;
      });
      verify(index).load();
      verify(index, never()).reset();
      // An inner-root clean load should not fetch any data records just to restore scheduling information.
      verify(providers.remove(), never()).getFile(anyInt());

      Compactor compactor = TestingUtil.extractField(store.delegate(), "compactor");
      Compactor.Stats stats = compactor.getFileStats().get(tombstoneFile);
      assertNotNull(stats);
      assertEquals(0, stats.getFree(), "The necessary tombstone must not be persisted as reclaimable");
      assertFalse(stats.isScheduled());
      EntryInfo restored = index.getInfo(key, segment, serializedKey);
      assertNotNull(restored);
      assertEquals(2, restored.numRecords);
      assertTrue(restored.offset < 0);
      assertNull(store.loadEntry(key), "A clean restart must not resurrect the old value");
      assertEquals("keep", store.loadEntry("live-0").getValue());

      // Once the old records are removed, the tombstone must become reclaimable too.
      FileProvider fileProvider = TestingUtil.extractField(store.delegate(), "fileProvider");
      assertFalse(fileProvider.isLogFile(valueFile), "The old value file must be eligible for forced compaction");
      Compactor.Stats valueStats = compactor.getFileStats().get(valueFile);
      assertNotNull(valueStats);
      assertTrue(valueStats.isCompleted());
      assertFalse(valueStats.isScheduled());
      assertFalse(valueStats.markedForDeletion());
      compactor.forceCompactionForAllNonLogFiles().toCompletableFuture().get(10, TimeUnit.SECONDS);
      eventually(() -> {
         EntryInfo latest = index.getInfo(key, segment, serializedKey);
         if (latest == null) return true;
         Compactor.Stats latestStats = compactor.getFileStats().get(latest.file);
         return latest.numRecords == 1 && latestStats != null
               && latestStats.getFree() >= EntryHeader.HEADER_SIZE_11_0 + serializedKey.length;
      });
      assertNull(store.loadEntry(key));
   }
}
