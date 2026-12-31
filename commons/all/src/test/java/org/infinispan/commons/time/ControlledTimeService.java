package org.infinispan.commons.time;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

import org.infinispan.commons.logging.Log;
import org.infinispan.commons.logging.LogFactory;

/**
 * TimeService that allows for wall clock time to be adjust manually.
 */
public class ControlledTimeService extends DefaultTimeService {
   private static final Log log = LogFactory.getLog(ControlledTimeService.class);

   private final Object id;
   private final long initialMillis;
   private TimeService actualTimeService;
   protected volatile long currentMillis;

   public ControlledTimeService() {
      this(null);
   }

   public ControlledTimeService(Object id) {
      this(id, 1_000_000L);
   }

   public ControlledTimeService(Object id, ControlledTimeService other) {
      this(id, other.currentMillis);
   }

   public ControlledTimeService(Object id, long currentMillis) {
      this.id = id;
      this.currentMillis = currentMillis;
      this.initialMillis = currentMillis;
   }

   @Override
   public long wallClockTime() {
      return currentMillis;
   }

   @Override
   public long time() {
      return TimeUnit.MILLISECONDS.toNanos(currentMillis);
   }

   @Override
   public Instant instant() {
      return Instant.ofEpochMilli(currentMillis);
   }

   public void advance(long delta, TimeUnit timeUnit) {
      advance(timeUnit.toMillis(delta));
   }

   public TimeService getActualTimeService() {
      return actualTimeService;
   }

   public void setActualTimeService(TimeService actualTimeService) {
      this.actualTimeService = actualTimeService;
   }

   public synchronized void advance(long deltaMillis) {
      if (deltaMillis <= 0) {
         throw new IllegalArgumentException("Argument must be greater than 0");
      }
      currentMillis += deltaMillis;
      log.tracef("Current time for %s is now %d", id, currentMillis);
   }

   /**
    * Moves the time back to the value it had when this instance was created.
    * <p>
    * Intended for test harnesses which share a single instance across test methods, so that time advanced by one test
    * does not leak into the next one.
    */
   public synchronized void reset() {
      currentMillis = initialMillis;
      log.tracef("Reset time for %s to %d", id, currentMillis);
   }
}
