package org.infinispan.server.configuration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.infinispan.test.TestingUtil.blockUntilViewReceived;
import static org.infinispan.test.TestingUtil.withCacheManager;
import static org.infinispan.test.TestingUtil.withCacheManagers;
import static org.infinispan.testing.Testing.tmpDirectory;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import org.infinispan.Cache;
import org.infinispan.commons.IllegalLifecycleStateException;
import org.infinispan.commons.jdkspecific.CallerId;
import org.infinispan.commons.util.IntSets;
import org.infinispan.commons.util.Util;
import org.infinispan.commons.util.concurrent.CompletionStages;
import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.configuration.global.GlobalConfigurationBuilder;
import org.infinispan.eviction.impl.PassivationManager;
import org.infinispan.factories.threads.CoreExecutorFactory;
import org.infinispan.manager.DefaultCacheManager;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.notifications.Listener;
import org.infinispan.persistence.support.WaitNonBlockingStore;
import org.infinispan.server.logging.events.ServerEventImpl;
import org.infinispan.server.logging.events.ServerEventLogger;
import org.infinispan.test.CacheManagerCallable;
import org.infinispan.test.MultiCacheManagerCallable;
import org.infinispan.test.TestException;
import org.infinispan.test.TestingUtil;
import org.infinispan.test.fwk.TestCacheManagerFactory;
import org.infinispan.testing.Eventually;
import org.infinispan.testing.Exceptions;
import org.infinispan.testing.TestResourceTracker;
import org.infinispan.testing.jupiter.JupiterThreadTrackerExtension;
import org.infinispan.util.logging.Log;
import org.infinispan.util.logging.LogFactory;
import org.infinispan.util.logging.annotation.impl.Logged;
import org.infinispan.util.logging.events.EventLog;
import org.infinispan.util.logging.events.EventLogCategory;
import org.infinispan.util.logging.events.EventLogLevel;
import org.infinispan.util.logging.events.EventLogManager;
import org.infinispan.util.logging.events.EventLogger;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.netty.channel.EventLoop;
import io.netty.channel.EventLoopGroup;

/**
 * ServerEventLoggerTest.
 *
 * @author Tristan Tarrant
 * @since 8.2
 */
public class ServerEventLoggerTest {
   private static final Log log = LogFactory.getLog(ServerEventLoggerTest.class);

   @RegisterExtension
   public static final JupiterThreadTrackerExtension tracker = new JupiterThreadTrackerExtension();


   @BeforeAll
   public static void prepare() {
      Util.recursiveFileRemove(tmpDirectory(TestResourceTracker.getCurrentTestName()));
   }

   @Test
   public void testLocalServerEventLogging() {
      withCacheManager(new CacheManagerCallable(TestCacheManagerFactory.createCacheManager(amendGlobalConfiguration(new GlobalConfigurationBuilder(), "1"), new ConfigurationBuilder())) {
         @Override
         public void call() throws InterruptedException {
            final CountDownLatch countDown = new CountDownLatch(4);
            TestLogListener listener = new TestLogListener(countDown);
            cm.getCache();
            EventLogger eventLogger = EventLogManager.getEventLogger(cm);
            assertInstanceOf(ServerEventLogger.class, eventLogger, eventLogger.getClass().getName());

            eventLogger.addListener(listener);
            eventLogger.info(EventLogCategory.CLUSTER, "message #1");
            eventLogger.info(EventLogCategory.TASKS, "message #2");
            eventLogger.warn(EventLogCategory.CLUSTER, "message #3");
            eventLogger.warn(EventLogCategory.TASKS, "message #4");
            eventLogger.removeListener(listener);

            if (!countDown.await(10, TimeUnit.SECONDS)) {
               throw new TestException("Not received events on listener");
            }

            List<EventLog> events = waitForEvents(2, eventLogger, EventLogCategory.CLUSTER, null);
            assertEquals(2, events.size());
            assertEquals("message #3", events.get(0).getMessage());
            assertEquals(EventLogLevel.WARN, events.get(0).getLevel());
            assertEquals("message #1", events.get(1).getMessage());
            assertEquals(EventLogLevel.INFO, events.get(1).getLevel());

            events = waitForEvents(2, eventLogger, null, EventLogLevel.INFO);
            assertEquals(2, events.size());
            assertEquals("message #2", events.get(0).getMessage());
            assertEquals(EventLogCategory.TASKS, events.get(0).getCategory());
            assertEquals("message #1", events.get(1).getMessage());
            assertEquals(EventLogCategory.CLUSTER, events.get(1).getCategory());
         }
      });
   }

   /**
    * Logging an event from an event loop returns at once, even when a listener completes later on another event loop.
    *
    * @throws Exception if the test is interrupted or a wait times out
    */
   @Test
   public void testLogDoesNotBlockEventLoop() throws Exception {
      GlobalConfigurationBuilder global = amendGlobalConfiguration(new GlobalConfigurationBuilder(), "1");
      // Two event loops, the minimum the server accepts.
      global.nonBlockingThreadPool().threadPoolFactory(CoreExecutorFactory.executorFactory(2, 2, 1000, 0, true));

      try (EmbeddedCacheManager cm = new DefaultCacheManager(global.build())) {
         EventLogger eventLogger = EventLogManager.getEventLogger(cm);
         // Starts the event log cache, so the next event is sent from the calling thread.
         eventLogger.info(EventLogCategory.CLUSTER, "warm up");
         waitForEvents(1, eventLogger, EventLogCategory.CLUSTER, null);

         PendingLogListener listener = new PendingLogListener();
         eventLogger.addListener(listener);
         EventLoopGroup group = TestingUtil.extractGlobalComponent(cm, EventLoopGroup.class);
         EventLoop loggingLoop = group.next();
         EventLoop otherLoop = group.next();
         assertThat(otherLoop).as("the group has two distinct event loops").isNotSameAs(loggingLoop);

         CompletableFuture<Thread> loggingThread = new CompletableFuture<>();
         CountDownLatch logReturned = new CountDownLatch(1);
         loggingLoop.execute(() -> {
            loggingThread.complete(Thread.currentThread());
            eventLogger.info(EventLogCategory.LIFECYCLE, "message");
            logReturned.countDown();
         });
         Thread thread = loggingThread.get(10, TimeUnit.SECONDS);
         try {
            assertThat(listener.invoker.get(10, TimeUnit.SECONDS))
                  .as("the listener runs on the logging event loop")
                  .isSameAs(thread);
            // The listener stage must still be pending when the notifier registers its continuation.
            // Otherwise the continuation runs inline and no task reaches an event loop.
            // The logging thread has returned or parked once that registration is done.
            Eventually.eventually(() -> logReturned.getCount() == 0 || thread.getState() == Thread.State.TIMED_WAITING);
            // A write to a connection completes on the loop that owns it, here the other loop.
            // Tasks are never submitted to the loop that submits them, so the continuation goes to the logging loop.
            otherLoop.execute(() -> listener.stage.complete(null));

            CountDownLatch nextTask = new CountDownLatch(1);
            loggingLoop.execute(nextTask::countDown);
            assertThat(nextTask.await(10, TimeUnit.SECONDS))
                  .as(() -> "the logging event loop runs later tasks, stuck at " + Arrays.toString(thread.getStackTrace()))
                  .isTrue();
         } finally {
            // Releases a stuck thread, otherwise the cache manager cannot stop.
            if (logReturned.getCount() != 0) thread.interrupt();
         }
      }
   }

   private static List<EventLog> waitForEvents(int expectedCount, EventLogger eventLogger, EventLogCategory category,
                                               EventLogLevel level) {
      Eventually.eventuallyEquals(expectedCount, () -> getLatestEvents(eventLogger, category, level).size());
      return getLatestEvents(eventLogger, category, level);
   }

   private static List<EventLog> getLatestEvents(EventLogger eventLogger, EventLogCategory category,
                                                 EventLogLevel level) {
      return getLatestEvents(10, eventLogger, category, level);
   }

   private static List<EventLog> getLatestEvents(int count, EventLogger eventLogger, EventLogCategory category,
                                                 EventLogLevel level) {
      return eventLogger.getEvents(Instant.now(), count, Optional.ofNullable(category), Optional.ofNullable(level));
   }

   @Test
   public void testClusteredServerEventLogging() {
      ConfigurationBuilder builder = new ConfigurationBuilder();
      builder.clustering().cacheMode(CacheMode.DIST_SYNC);
      withCacheManagers(new MultiCacheManagerCallable(
            TestCacheManagerFactory.createClusteredCacheManager(amendGlobalConfiguration(GlobalConfigurationBuilder.defaultClusteredBuilder(), "1"), builder),
            TestCacheManagerFactory.createClusteredCacheManager(amendGlobalConfiguration(GlobalConfigurationBuilder.defaultClusteredBuilder(), "2"), builder),
            TestCacheManagerFactory.createClusteredCacheManager(amendGlobalConfiguration(GlobalConfigurationBuilder.defaultClusteredBuilder(), "3"), builder)) {
         @Override
         public void call() throws InterruptedException {
            final CountDownLatch countDown = new CountDownLatch(4 * cms.length);
            TestLogListener listener = new TestLogListener(countDown);
            int msg = 1;
            blockUntilViewReceived(cms[0].getCache(), 3);
            // Fill all nodes with logs
            for (EmbeddedCacheManager cm : cms) {
               EventLogger eventLogger = EventLogManager.getEventLogger(cm);
               assertInstanceOf(ServerEventLogger.class, eventLogger, eventLogger.getClass().getName());

               eventLogger.addListener(listener);

               eventLogger.info(EventLogCategory.SECURITY, "message #" + msg++);
               eventLogger.warn(EventLogCategory.SECURITY, "message #" + msg++);
               eventLogger.info(EventLogCategory.TASKS, "message #" + msg++);
               eventLogger.warn(EventLogCategory.TASKS, "message #" + msg++);

               eventLogger.removeListener(listener);
            }

            if (!countDown.await(10, TimeUnit.SECONDS)) {
               throw new TestException("Not received events on listener");
            }

            // query all nodes
            for (EmbeddedCacheManager cm : cms) {
               log.debugf("Checking logs on %s", cm.getAddress());
               EventLogger eventLogger = EventLogManager.getEventLogger(cm);
               List<EventLog> events = waitForEvents(2 * cms.length, eventLogger, EventLogCategory.TASKS, null);
               for (EventLog event : events) {
                  assertEquals(EventLogCategory.TASKS, event.getCategory());
               }
               events = getLatestEvents(eventLogger, null, EventLogLevel.INFO);
               for (EventLog event : events) {
                  assertEquals(EventLogLevel.INFO, event.getLevel());
               }

               // There are rebalance events, must be an even number of events.
               events = getLatestEvents(-1, eventLogger, EventLogCategory.LIFECYCLE, null);
               final String cacheName = cms[0].getCache().getName();
               Predicate<EventLog> predicate = e -> e.getContext().isPresent()
                     && e.getContext().get().equals(cacheName);
               assertTrue(events.stream().anyMatch(predicate));
               assertEquals(0, events.stream().filter(predicate).count() & 1);
            }
         }
      });
   }

   @Test
   public void testLocalManagerNotStarted() {
      withCacheManager(TestCacheManagerFactory.createCacheManager(false), cm -> {
         Exceptions.expectException(IllegalLifecycleStateException.class, () -> EventLogManager.getEventLogger(cm));
      });
   }

   @Test
   public void testLocalServerEventLoggingPreloading() {
      GlobalConfigurationBuilder global = amendGlobalConfiguration(new GlobalConfigurationBuilder(), "1");

      withCacheManager(startCacheManagerWithGlobalState(global), cm -> {
         EventLogger eventLogger = EventLogManager.getEventLogger(cm);
         eventLogger.info(EventLogCategory.CLUSTER, "message #1");
      });
      withCacheManager(startCacheManagerWithGlobalState(global), cm -> {
         EventLogger eventLogger = EventLogManager.getEventLogger(cm);
         eventLogger.info(EventLogCategory.CLUSTER, "message #5");
      });
   }

   @Test
   public void testCacheContentCanBePassivated() {
      ConfigurationBuilder builder = new ConfigurationBuilder();
      GlobalConfigurationBuilder globalBuilder = amendGlobalConfiguration(GlobalConfigurationBuilder.defaultClusteredBuilder(), "1");
      withCacheManager(TestCacheManagerFactory.createClusteredCacheManager(globalBuilder, builder), cm -> {
         EventLogger eventLogger = EventLogManager.getEventLogger(cm);
         eventLogger.info(EventLogCategory.CLUSTER, "message #1");

         // Wait for the event to be inserted in the even log cache
         waitForEvents(1, eventLogger, EventLogCategory.CLUSTER, null);

         Cache<UUID, ServerEventImpl> cache = cm.getCache(ServerEventLogger.EVENT_LOG_CACHE);
         PassivationManager passivationManager = TestingUtil.extractComponent(cache, PassivationManager.class);
         CompletionStages.join(passivationManager.passivateAllAsync());
         WaitNonBlockingStore<UUID, ServerEventImpl> sfs = TestingUtil.getFirstStoreWait(cache);
         int numSegments = cache.getCacheConfiguration().clustering().hash().numSegments();
         assertEquals(1, sfs.sizeWait(IntSets.immutableRangeSet(numSegments)));
      });
   }

   public EmbeddedCacheManager startCacheManagerWithGlobalState(GlobalConfigurationBuilder global) {
      EmbeddedCacheManager cm = TestCacheManagerFactory.createCacheManager(global, new ConfigurationBuilder());
      cm.start();
      return cm;
   }

   private static GlobalConfigurationBuilder amendGlobalConfiguration(GlobalConfigurationBuilder global, String id) {
      String stateDirectory = tmpDirectory(TestResourceTracker.getCurrentTestName(), CallerId.getCallerMethodName(2), id);
      global.globalState().enable().persistentLocation(stateDirectory).sharedPersistentLocation(stateDirectory);
      global.serialization().addContextInitializer(new org.infinispan.server.logging.events.PersistenceContextInitializerImpl());
      return global;
   }

   @Listener
   public static class PendingLogListener {
      // Completed with the thread that invokes the listener.
      final CompletableFuture<Thread> invoker = new CompletableFuture<>();
      // Returned to the notifier and completed by the test.
      final CompletableFuture<Void> stage = new CompletableFuture<>();

      /**
       * Records the invoking thread and leaves the notification pending.
       *
       * @param ignore the logged event
       * @return a stage that completes when the test completes {@code stage}
       */
      @Logged
      public CompletionStage<Void> onDataLogged(EventLog ignore) {
         invoker.complete(Thread.currentThread());
         return stage;
      }
   }

   @Listener
   static class TestLogListener {
      private final CountDownLatch latch;

      TestLogListener(CountDownLatch latch) {
         this.latch = latch;
      }

      @Logged
      public void onDataLogged(EventLog ignore) {
         latch.countDown();
      }
   }
}
