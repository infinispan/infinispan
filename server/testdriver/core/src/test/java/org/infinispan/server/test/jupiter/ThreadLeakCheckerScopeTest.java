package org.infinispan.server.test.jupiter;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CountDownLatch;

import org.infinispan.testing.ThreadLeakChecker;
import org.junit.jupiter.api.Test;

public class ThreadLeakCheckerScopeTest {
   @Test
   public void retryScopeDoesNotPermanentlyHideThreads() throws Exception {
      ThreadLeakChecker.saveInitialThreads();
      CountDownLatch stop = new CountDownLatch(1);
      Thread reader = new Thread(() -> {
         try {
            stop.await();
         } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
         }
      }, "docker-java-stream-retry-scope-test");
      try {
         try (AutoCloseable first = ThreadLeakChecker.temporarilyIgnoreThreads(t -> t == reader)) {
            // Readers can appear after retry retention starts.
            reader.start();
            try (AutoCloseable second = ThreadLeakChecker.temporarilyIgnoreThreads(t -> t == reader)) {
               ThreadLeakChecker.saveInitialThreads();
               assertTrue(ThreadLeakChecker.findLeaks(t -> t == reader).isEmpty());
            }
            // Starting another retry must not turn a retained resource into a system thread.
            ThreadLeakChecker.saveInitialThreads();
            assertTrue(ThreadLeakChecker.findLeaks(t -> t == reader).isEmpty());
         }
         assertTrue(ThreadLeakChecker.findLeaks(t -> t == reader).contains(reader));
         // A check for another resource must neither report nor consume this thread's leak.
         ThreadLeakChecker.checkForLeaks("UnrelatedResource", t -> false);
         assertTrue(ThreadLeakChecker.findLeaks(t -> t == reader).contains(reader));
      } finally {
         stop.countDown();
         reader.join();
      }
   }
}
