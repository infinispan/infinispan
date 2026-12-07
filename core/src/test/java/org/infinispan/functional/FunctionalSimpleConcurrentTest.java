package org.infinispan.functional;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;

import org.infinispan.commons.time.ControlledTimeService;
import org.infinispan.commons.time.TimeService;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.container.impl.InternalDataContainer;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.notifications.Listener;
import org.infinispan.notifications.cachelistener.annotation.CacheEntryExpired;
import org.infinispan.notifications.cachelistener.event.CacheEntryExpiredEvent;
import org.infinispan.test.SingleCacheManagerTest;
import org.infinispan.test.TestingUtil;
import org.infinispan.test.fwk.CheckPoint;
import org.infinispan.test.fwk.TestCacheManagerFactory;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "functional", testName = "functional.FunctionalSimpleConcurrentTest")
public class FunctionalSimpleConcurrentTest extends SingleCacheManagerTest {
   private final ControlledTimeService timeService = new ControlledTimeService();

   @Override
   protected EmbeddedCacheManager createCacheManager() {
      ConfigurationBuilder builder = new ConfigurationBuilder().simpleCache(true);
      builder.expiration().disableReaper();
      EmbeddedCacheManager manager = TestCacheManagerFactory.createCacheManager(builder);
      TestingUtil.replaceComponent(manager, TimeService.class, timeService, true);
      return manager;
   }

   @DataProvider(name = "concurrentChanges")
   public Object[][] concurrentChanges() {
      return new Object[][]{{null, "new"}, {"old", "new"}, {"old", null}};
   }

   @Test(dataProvider = "concurrentChanges")
   public void testReadWriteUsesCurrentEntry(String initial, String replacement) throws Exception {
      String key = "key";
      if (initial != null) cache.put(key, initial);
      InternalDataContainer<Object, Object> original = TestingUtil.extractComponent(cache, InternalDataContainer.class);
      InternalDataContainer<Object, Object> controlled = mock(InternalDataContainer.class, delegatesTo(original));
      CheckPoint checkpoint = new CheckPoint();
      AtomicBoolean first = new AtomicBoolean(true);
      doAnswer(invocation -> {
         if (first.compareAndSet(true, false)) {
            checkpoint.trigger("before-compute");
            checkpoint.awaitStrict("resume", 10, SECONDS);
         }
         return original.compute(invocation.getArgument(0), invocation.getArgument(1));
      }).when(controlled).compute(any(), any());
      TestingUtil.replaceComponent(cache, InternalDataContainer.class, controlled, true);
      try {
         FunctionalMap.ReadWriteMap<Object, Object> map = FunctionalMap.create(cache.getAdvancedCache()).toReadWriteMap();
         Future<Object> result = fork(() -> map.eval(key, view -> view.find().orElse(null)).join());
         checkpoint.awaitStrict("before-compute", 10, SECONDS);
         // Remove first so replacement uses a different entry, rather than mutating the old one.
         cache.remove(key);
         if (replacement != null) cache.put(key, replacement);
         checkpoint.trigger("resume");
         assertThat(result.get(10, SECONDS)).isEqualTo(replacement);
         assertThat(cache.get(key)).isEqualTo(replacement);
      } finally {
         checkpoint.triggerForever("resume");
         TestingUtil.replaceComponent(cache, InternalDataContainer.class, original, true);
      }
   }

   @DataProvider(name = "concurrentExpiration")
   public Object[][] concurrentExpiration() {
      return new Object[][]{
            {true, false}, {true, true},
            {false, false}, {false, true}};
   }

   @Test(dataProvider = "concurrentExpiration")
   public void testConcurrentEntryExpires(boolean lifespan, boolean write) throws Exception {
      String key = "concurrent-expiration";
      cache.put(key, "initial");
      InternalDataContainer<Object, Object> original = TestingUtil.extractComponent(cache, InternalDataContainer.class);
      InternalDataContainer<Object, Object> controlled = mock(InternalDataContainer.class, delegatesTo(original));
      CheckPoint checkpoint = new CheckPoint();
      AtomicBoolean first = new AtomicBoolean(true);
      doAnswer(invocation -> {
         if (first.compareAndSet(true, false)) {
            checkpoint.trigger("before-compute");
            checkpoint.awaitStrict("resume", 10, SECONDS);
         }
         return original.compute(invocation.getArgument(0), invocation.getArgument(1));
      }).when(controlled).compute(any(), any());
      ExpirationListener listener = new ExpirationListener();
      cache.addListener(listener);
      TestingUtil.replaceComponent(cache, InternalDataContainer.class, controlled, true);
      try {
         FunctionalMap.ReadWriteMap<Object, Object> map = FunctionalMap.create(cache.getAdvancedCache()).toReadWriteMap();
         List<Object> created = new ArrayList<>();
         try (AutoCloseable ignored = map.listeners().onCreate(view -> created.add(view.get()))) {
            Future<Object> result = fork(() -> map.eval(key, view -> {
               Object previous = view.find().orElse(null);
               if (write) view.set("new");
               return previous;
            }).join());
            checkpoint.awaitStrict("before-compute", 10, SECONDS);
            cache.remove(key);
            cache.put(key, "expired", lifespan ? 1 : -1, SECONDS, lifespan ? -1 : 1, SECONDS);
            timeService.advance(2000);
            checkpoint.trigger("resume");
            assertThat(result.get(10, SECONDS)).isNull();
            // Inspect without triggering lazy expiration, so it cannot hide a missed removal or notification.
            assertThat(listener.values).containsExactly("expired");
            if (write) {
               assertThat(original.peek(key).getValue()).isEqualTo("new");
               assertThat(created).containsExactly("new");
            } else {
               assertThat(original.peek(key)).isNull();
               assertThat(created).isEmpty();
            }
         }
      } finally {
         checkpoint.triggerForever("resume");
         TestingUtil.replaceComponent(cache, InternalDataContainer.class, original, true);
         cache.removeListener(listener);
      }
   }

   @Listener
   public static class ExpirationListener {
      final List<Object> values = new ArrayList<>();

      @CacheEntryExpired
      public void expired(CacheEntryExpiredEvent<Object, Object> event) {
         values.add(event.getValue());
      }
   }

}
