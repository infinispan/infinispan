package org.infinispan.query.impl.massindex;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

import org.infinispan.commons.time.TimeService;
import org.testng.annotations.Test;

/**
 * Regression test for the reindexing duration logged when no entity is indexed:
 * the start time used to be recorded only when the first documents were added,
 * so an empty cache reported the raw {@link System#nanoTime()} value as a
 * duration in milliseconds.
 */
@Test(groups = "unit", testName = "query.impl.massindex.MassIndexerProgressMonitorTest")
public class MassIndexerProgressMonitorTest {

   // A nanoTime-like value with a large arbitrary origin, as returned by
   // System.nanoTime() on a machine that has been up for a while.
   private static final long NANO_ORIGIN = 5_532_025_639_000_000L;

   @Test
   public void testEmptyIndexingReportsActualDuration() {
      FakeTimeService timeService = new FakeTimeService(NANO_ORIGIN);
      MassIndexerProgressMonitor monitor = new MassIndexerProgressMonitor(timeService);

      monitor.indexingStarting();
      timeService.advance(250, TimeUnit.MILLISECONDS);
      monitor.indexingCompleted();

      assertEquals(250, timeService.lastDurationMillis);
   }

   @Test
   public void testDurationIsMeasuredFromIndexingStart() {
      FakeTimeService timeService = new FakeTimeService(NANO_ORIGIN);
      MassIndexerProgressMonitor monitor = new MassIndexerProgressMonitor(timeService);

      monitor.indexingStarting();
      timeService.advance(100, TimeUnit.MILLISECONDS);
      monitor.documentsAdded(10);
      timeService.advance(150, TimeUnit.MILLISECONDS);
      monitor.indexingCompleted();

      assertEquals(250, timeService.lastDurationMillis);
   }

   private static class FakeTimeService implements TimeService {

      private long now;
      private long lastDurationMillis = -1;

      FakeTimeService(long now) {
         this.now = now;
      }

      void advance(long duration, TimeUnit unit) {
         now += unit.toNanos(duration);
      }

      @Override
      public long wallClockTime() {
         return TimeUnit.NANOSECONDS.toMillis(now);
      }

      @Override
      public long time() {
         return now;
      }

      @Override
      public Instant instant() {
         return Instant.ofEpochMilli(wallClockTime());
      }

      @Override
      public long timeDuration(long startTimeNanos, TimeUnit outputTimeUnit) {
         lastDurationMillis = timeDuration(startTimeNanos, now, TimeUnit.MILLISECONDS);
         return outputTimeUnit.convert(lastDurationMillis, TimeUnit.MILLISECONDS);
      }

      @Override
      public long timeDuration(long startTimeNanos, long endTimeNanos, TimeUnit outputTimeUnit) {
         long remaining = endTimeNanos - startTimeNanos;
         return remaining <= 0 ? 0 : outputTimeUnit.convert(remaining, TimeUnit.NANOSECONDS);
      }

      @Override
      public boolean isTimeExpired(long endTimeNanos) {
         return now - endTimeNanos >= 0;
      }

      @Override
      public long remainingTime(long endTimeNanos, TimeUnit outputTimeUnit) {
         long remaining = endTimeNanos - now;
         return remaining <= 0 ? 0 : outputTimeUnit.convert(remaining, TimeUnit.NANOSECONDS);
      }

      @Override
      public long expectedEndTime(long duration, TimeUnit inputTimeUnit) {
         return duration <= 0 ? now : now + inputTimeUnit.toNanos(duration);
      }
   }
}
