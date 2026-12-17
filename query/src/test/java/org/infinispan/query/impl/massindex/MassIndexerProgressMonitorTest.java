package org.infinispan.query.impl.massindex;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.concurrent.TimeUnit;

import org.infinispan.commons.time.ControlledTimeService;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Regression test for the reindexing duration logged when no entity is indexed:
 * the start time used to be recorded only when the first documents were added,
 * so an empty cache reported the raw {@link System#nanoTime()} value as a
 * duration in milliseconds.
 */
@Tag("unit")
public class MassIndexerProgressMonitorTest {

   // A start time far from zero, like the arbitrary origin of
   // System.nanoTime() on a machine that has been up for a while.
   private static final long START_MILLIS = 5_532_025_639_000L;

   @Test
   public void testEmptyIndexingReportsActualDuration() {
      RecordingTimeService timeService = new RecordingTimeService(START_MILLIS);
      MassIndexerProgressMonitor monitor = new MassIndexerProgressMonitor(timeService);

      monitor.indexingStarting();
      timeService.advance(250, TimeUnit.MILLISECONDS);
      monitor.indexingCompleted();

      assertEquals(250, timeService.lastDurationMillis);
   }

   @Test
   public void testDurationIsMeasuredFromIndexingStart() {
      RecordingTimeService timeService = new RecordingTimeService(START_MILLIS);
      MassIndexerProgressMonitor monitor = new MassIndexerProgressMonitor(timeService);

      monitor.indexingStarting();
      timeService.advance(100, TimeUnit.MILLISECONDS);
      monitor.documentsAdded(10);
      timeService.advance(150, TimeUnit.MILLISECONDS);
      monitor.indexingCompleted();

      assertEquals(250, timeService.lastDurationMillis);
   }

   /**
    * The existing controllable time service, recording the duration handed to
    * the completion log so the tests assert the logged value itself.
    */
   private static class RecordingTimeService extends ControlledTimeService {

      private long lastDurationMillis = -1;

      RecordingTimeService(long currentMillis) {
         super(null, currentMillis);
      }

      @Override
      public long timeDuration(long startTimeNanos, TimeUnit outputTimeUnit) {
         long duration = super.timeDuration(startTimeNanos, outputTimeUnit);
         lastDurationMillis = TimeUnit.MILLISECONDS.convert(duration, outputTimeUnit);
         return duration;
      }
   }
}
