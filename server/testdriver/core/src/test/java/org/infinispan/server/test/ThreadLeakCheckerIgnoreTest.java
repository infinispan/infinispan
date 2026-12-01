package org.infinispan.server.test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.infinispan.testing.ThreadLeakChecker;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The Oracle JDBC driver keeps daemon threads alive for the lifetime of the JVM, so they must not be reported as
 * leaks by whichever test happened to open the first connection (ISPN-18579).
 */
public class ThreadLeakCheckerIgnoreTest {

   @ParameterizedTest
   @ValueSource(strings = {
         "oracle.jdbc.driver.BlockSource.ThreadedCachingBlockSource.BlockReleaser",
         "OJDBC-WORKER-THREAD-1",
         // The pool is unbounded, so the suffix must not be assumed to be a single digit
         "OJDBC-WORKER-THREAD-42",
   })
   public void testOracleDriverThreadsAreIgnored(String threadName) {
      assertTrue(ThreadLeakChecker.isIgnored(new Thread(threadName)), threadName);
   }

   @Test
   public void testInfinispanThreadsAreNotIgnored() {
      assertFalse(ThreadLeakChecker.isIgnored(new Thread("ISPN-transport-thread-0")));
      assertFalse(ThreadLeakChecker.isIgnored(new Thread("jgroups-5,node0")));
      // Close to the Oracle entries, but not one of them
      assertFalse(ThreadLeakChecker.isIgnored(new Thread("OJDBC-WORKER-THREADS")));
      // The Oracle interrupt timer is excused from its creation stack, never from this generic name
      assertFalse(ThreadLeakChecker.isIgnored(new Thread("InterruptTimer")));
   }
}
