package org.infinispan.testing;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.InaccessibleObjectException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.infinispan.testing.junit.PolarionJUnitTest;
import org.infinispan.testing.junit.PolarionJUnitXMLWriter;
import org.jboss.logging.Logger;

/**
 * Check for leaked threads in the test suite.
 *
 * <p>Every second record new threads and the tests that might have started them.
 * After the last test, log the threads that are still running and the source tests.</p>
 *
 * <p>
 * Strategies for debugging test suite thread leaks:
 * </p>
 * <ul>
 *    <li>Use -Dinfinispan.test.parallel.threads=3 (or even less) to narrow down source tests</li>
 *    <li>Set a conditional breakpoint in {@link Thread#start()} with the name of the leaked thread</li>
 *    <li>If the thread has the pattern of a particular component, set a conditional breakpoint in that component</li>
 * </ul>
 *
 * @author Dan Berindei
 * @since 10.0
 */
public class ThreadLeakChecker {
   private static final Pattern IGNORED_THREADS_REGEX =
      Pattern.compile("(testng-" +
                      // RunningTestRegistry uses a scheduled executor
                      "|RunningTestsRegistry-Worker" +
                      // TestingUtil.orTimeout
                      "|test-timeout-thread" +
                      // JUnit FailOnTimeout rule
                      "|Time-limited test" +
                      // Distributed streams use ForkJoinPool.commonPool
                      "|ForkJoinPool.commonPool-" +
                      // JDK HTTP Client
                      "|HttpClient" +
                      // RxJava
                      "|RxCachedWorkerPoolEvictor" +
                      "|RxComputationThreadPool" +
                      "|RxSchedulerPurge" +
                      "|globalEventExecutor" +
                      // Narayana
                      "|Transaction Reaper" +
                      // H2
                      "|Generate Seed" +
                      // JDK HTTP client
                      "|Keep-Alive-Timer" +
                      // JVM debug agent thread (sometimes started dynamically by Byteman)
                      "|Attach Listener" +
                      // Hibernate search sometimes leaks consumer threads (ISPN-9890)
                      "|Hibernate Search sync consumer thread for index" +
                      // Reader thread sometimes stays alive for 20s after stop (JGRP-2328)
                      "|NioConnection.Reader" +
                      // java.lang.ProcessHandleImpl
                      "|process reaper" +
                      // Arquillian uses the static default XNIO worker
                      "|XNIO-1 " +
                      // org.apache.mina.transport.socket.nio.NioDatagramAcceptor.DEFAULT_RECYCLER
                      "|ExpiringMapExpirer" +
                      // jboss-modules
                      "|Reference Reaper" +
                      // jboss-remoting
                      "|remoting-jmx client" +
                      // wildfly-controller-client
                      "|management-client-thread" +
                      // IBM JRE specific
                      "|ClassCache Reaper" +
                      // Elytron
                      "|SecurityDomain ThreadGroup" +
                      // Testcontainers
                      "|ducttape" +
                      "|testcontainers" +
                      // The mysql driver uses a daemon thread to check for connection leaks
                      "|mysql-cj-abandoned-connection-cleanup" +
                      // CompletableFuture scheduler executor
                      "|CompletableFutureDelayScheduler" +
                      // virtual threads - thread pools
                      "|ForkJoinPool" +
                      "|Write-Updater" +
                      "|Write-Poller" +
                      "|VirtualThread-unparker" +
                      "|VirtualThread-unblocker" +
                      "|Read-Updater" +
                      "|Read-Poller" +
                      "|MasterPoller" +
                      // Arjuna can start a Listener for recovery that is stopped in a shutdown hook
                      "|Listener:[0-9]" +
                      "|JVMCI-native CompilerThread[0-9]" +
                      "|JMX client heartbeat [0-9]" +
                      "|RMI RenewClean" +
                      "|RMI GC Daemon" +
                      "|RMI Scheduler" +
                      "|JNA Cleaner" +
                      // JGroups TimeScheduler3 daemon timer
                      "|Timer-" +
                      // JVM internal reference cleaner
                      "|Cleaner-" +
                      // Tomcat NIO connector threads
                      "|http-nio-" +
                      "|localuser-challenge-cleanup" +
                      // Oracle JDBC driver. These daemon threads are created by the driver on first use and are
                      // global to the JVM, not owned by the test that happened to open the first connection. The
                      // driver only stops them from the DriverAction it registers with the DriverManager, and the
                      // testsuite cannot invoke it: deregistering a driver is irreversible (the worker pool is
                      // never recreated), while surefire reuses the JVM to rerun failing tests. See ISPN-18579.
                      // Their interrupt timer is handled in isOracleInterruptTimer(), its name alone is too generic.
                      // oracle.jdbc.driver.BlockSource$ThreadedCachingBlockSource releases cached buffers
                      "|oracle\\.jdbc\\.driver\\.BlockSource\\.ThreadedCachingBlockSource\\.BlockReleaser" +
                      // oracle.jdbc.driver.OracleDriver#threadPool, a cached pool shared by all connections
                      "|OJDBC-WORKER-THREAD-[0-9]" +
                      ").*");
   private static final Pattern ARQUILLIAN_CONSOLE_CONSUMER_REGEX = Pattern.compile("org\\.jboss(\\.as)?\\.arquillian\\.container[^$]+\\$ConsoleConsumer");
   private static final String ORACLE_INTERRUPT_TIMER = "InterruptTimer";
   private static final String ORACLE_TIMEOUT_INTERRUPT_HANDLER = "oracle.net.nt.TimeoutInterruptHandler";
   private static final String CLASS_INITIALIZER = "<clinit>";
   private static final boolean ENABLED =
      "true".equalsIgnoreCase(System.getProperty("infinispan.test.checkThreadLeaks", "true"));

   private static final Logger log = Logger.getLogger(ThreadLeakChecker.class);
   private static final Map<Thread, LeakInfo> runningThreads = new ConcurrentHashMap<>();
   private static final Set<Predicate<Thread>> temporaryIgnores = ConcurrentHashMap.newKeySet();
   private static final Lock lock = new ReentrantLock();

   private static final LeakException IGNORED = new LeakException("IGNORED");
   private static final LeakException UNKNOWN = new LeakException("UNKNOWN");
   private static final ThreadInfoLocal threadInfo = new ThreadInfoLocal();

   private static class ThreadInfoLocal extends InheritableThreadLocal<LeakException> {
      @Override
      protected LeakException childValue(LeakException parentValue) {
         Thread thread = Thread.currentThread();
         if (isVirtualThread(thread)) {
            // Just use parentValue for virtual threads
            return parentValue;
         }
         return new LeakException(Thread.currentThread().getName(), parentValue);
      }
   }

   private static boolean isVirtualThread(Thread thread) {
      try {
         Method isVirtualMethod = Thread.class.getMethod("isVirtual");
         return (boolean) isVirtualMethod.invoke(thread);
      } catch (Exception e) {
         return false;
      }
   }

   /**
    * A test class has started, and we should consider it as a potential owner for new threads.
    */
   public static void testStarted(String testName) {
      threadInfo.set(new LeakException(testName));
   }

   /**
    * Save the system threads in order to ignore them
    */
   public static void saveInitialThreads() {
      lock.lock();
      try {
         Set<Thread> currentThreads = getThreadsSnapshot();
         for (Thread thread : currentThreads) {
            // A retained retry resource is not a system thread in the next execution.
            if (temporaryIgnores.stream().noneMatch(filter -> filter.test(thread))) {
               LeakInfo leakInfo = new LeakInfo(thread, IGNORED);
               runningThreads.putIfAbsent(thread, leakInfo);
            }
         }
      } finally {
         lock.unlock();
      }

      // Initialize the thread-local, in case some tests don't call testStarted()
      threadInfo.set(UNKNOWN);
   }

   /**
    * A test class has finished, and we should not consider it a potential owner for new threads any more.
    */
   public static void testFinished(String testName) {
      threadInfo.set(new LeakException("after-" + testName));
   }

   private static void updateThreadOwnership(String testName) {
      // Update the thread ownership information
      Set<Thread> currentThreads = getThreadsSnapshot();
      runningThreads.keySet().retainAll(currentThreads);

      Field threadLocalsField;
      Method getEntryMethod;
      Field valueField;
      try {
         threadLocalsField = Thread.class.getDeclaredField("inheritableThreadLocals");
         threadLocalsField.setAccessible(true);
         getEntryMethod = Class.forName("java.lang.ThreadLocal$ThreadLocalMap").getDeclaredMethod("getEntry", ThreadLocal.class);
         getEntryMethod.setAccessible(true);
         valueField = Class.forName("java.lang.ThreadLocal$ThreadLocalMap$Entry").getDeclaredField("value");
         valueField.setAccessible(true);
      } catch (NoSuchFieldException | NoSuchMethodException | ClassNotFoundException | InaccessibleObjectException e) {
         log.error("Error obtaining thread local accessors, ignoring thread leaks", e);
         return;
      }

      for (Thread thread : currentThreads) {
         if (runningThreads.containsKey(thread))
            continue;

         try {
            Object threadLocalsMap = threadLocalsField.get(thread);
            Object entry = threadLocalsMap != null ? getEntryMethod.invoke(threadLocalsMap, threadInfo) : null;
            LeakException stacktrace = entry != null ? (LeakException) valueField.get(entry) : new LeakException(testName);
            runningThreads.putIfAbsent(thread, new LeakInfo(thread, stacktrace));
         } catch (IllegalAccessException | InvocationTargetException e) {
            log.error("Error extracting backtrace of leaked thread " + thread.getName());
         }
      }
   }

   /**
    * Check for leaked threads.
    *
    * Assumes that no tests are running.
    */
   public static void checkForLeaks(String lastTestName) {
      checkForLeaks(lastTestName, thread -> true);
   }

   /**
    * Check only threads selected by the resource owner. Other live test sessions are unaffected.
    *
    * @param lastTestName report name
    * @param filter threads whose lifecycle has ended
    */
   public static void checkForLeaks(String lastTestName, Predicate<Thread> filter) {
      if (!ENABLED)
         return;

      lock.lock();
      try {
         performCheck(lastTestName, filter);
      } finally {
         lock.unlock();
      }
   }

   private static void performCheck(String lastTestName, Predicate<Thread> filter) {
      String ownerTest = "UNKNOWN[" + lastTestName + "]";
      updateThreadOwnership(ownerTest);
      List<LeakInfo> leaks = computeLeaks(filter);

      if (!leaks.isEmpty()) {
         // Give the threads some more time to finish, in case the stop method didn't wait
         try {
            Thread.sleep(1500);
         } catch (InterruptedException e) {
            // Ignore
            Thread.currentThread().interrupt();
         }
         // Update the thread ownership information
         updateThreadOwnership(ownerTest);
         leaks = computeLeaks(filter);
      }

      if (!leaks.isEmpty()) {
         try {
            File reportsDir = new File("target/surefire-reports");
            if (!reportsDir.exists() && !reportsDir.mkdirs()) {
               throw new IOException("Cannot create report directory " + reportsDir.getAbsolutePath());
            }
            PolarionJUnitXMLWriter writer = new PolarionJUnitXMLWriter(
               new File(reportsDir, "TEST-ThreadLeakChecker" + lastTestName + ".xml"));
            String property = System.getProperty("infinispan.modulesuffix");
            String moduleName = property != null ? property.substring(1) : "";
            writer.start(moduleName, leaks.size(), 0, leaks.size(), 0, false);

            for (LeakInfo leakInfo : leaks) {
               String testName = "ThreadLeakChecker";
               Throwable cause = leakInfo.stacktrace;
               while (cause != null) {
                  testName = cause.getMessage();
                  cause = cause.getCause();
               }
               LeakException exception = new LeakException("Leaked thread: " + leakInfo.thread.getName(),
                                                           leakInfo.stacktrace);
               exception.setStackTrace(leakInfo.thread.getStackTrace());
               TestSuiteProgress.fakeTestFailure(testName + ".ThreadLeakChecker", exception);
               writer.writeTestCase(new PolarionJUnitTest("ThreadLeakChecker", testName, exception));
               leakInfo.markReported();
            }

            writer.close();
         } catch (Exception e) {
            throw new RuntimeException("Error reporting thread leaks", e);
         }
      }
   }

   private static List<LeakInfo> computeLeaks(Predicate<Thread> filter) {
      List<LeakInfo> leaks = new ArrayList<>();
      for (LeakInfo leakInfo : runningThreads.values()) {
         if (filter.test(leakInfo.thread) && leakInfo.shouldReport() && leakInfo.thread.isAlive()
               && !isIgnored(leakInfo.thread) && !isOracleInterruptTimer(leakInfo)) {
            leaks.add(leakInfo);
         }
      }
      return leaks;
   }

   /**
    * Inspect potentially leaked threads without writing reports or marking them as reported.
    *
    * @param filter threads to inspect
    * @return a snapshot of live, non-exempt threads selected by the filter
    */
   public static Set<Thread> findLeaks(Predicate<Thread> filter) {
      lock.lock();
      try {
         updateThreadOwnership("UNKNOWN");
         return computeLeaks(filter).stream().map(info -> info.thread).collect(Collectors.toSet());
      } finally {
         lock.unlock();
      }
   }

   /**
    * Whether a thread that is still running is known not to be a leak, because it belongs to the JVM or to a
    * library that keeps it alive for the lifetime of the process, or has a temporary exemption.
    */
   public static boolean isIgnored(Thread thread) {
      if (temporaryIgnores.stream().anyMatch(filter -> filter.test(thread)))
         return true;
      // System threads (running before the first test) have no potential owners
      String threadName = thread.getName();
      if (IGNORED_THREADS_REGEX.matcher(threadName).matches())
         return true;

      if (thread.getName().startsWith("Thread-")) {
         // Special check for ByteMan, because nobody calls TransformListener.terminate()
         if (thread.getClass().getName().equals("org.jboss.byteman.agent.TransformListener"))
            return true;

         // Special check for Arquillian, because it uses an unnamed thread to read from the container console
         StackTraceElement[] s = thread.getStackTrace();
         for (StackTraceElement ste : s) {
            if (ARQUILLIAN_CONSOLE_CONSUMER_REGEX.matcher(ste.getClassName()).matches()) {
               return true;
            }
         }
   }
         return false;
   }

   /**
    * Whether the thread is the {@link java.util.Timer} that {@code oracle.net.nt.TimeoutInterruptHandler} starts on
    * first use and then keeps for the lifetime of the JVM.
    * <p>
    * {@code InterruptTimer} is far too generic a name to excuse a leak on its own, so the timer is recognised from
    * the stack that created it, which {@link LeakInfo} already recorded when the thread started. Only the handler's
    * own class initializer counts, which is where ISPN-18579 observed the timer being started; a thread that merely
    * has the driver somewhere in its creation stack is still reported.
    * </p>
    */
   private static boolean isOracleInterruptTimer(LeakInfo leakInfo) {
      if (!ORACLE_INTERRUPT_TIMER.equals(leakInfo.thread.getName()))
         return false;

      for (StackTraceElement frame : leakInfo.stacktrace.getStackTrace()) {
         if (ORACLE_TIMEOUT_INTERRUPT_HANDLER.equals(frame.getClassName())
               && CLASS_INITIALIZER.equals(frame.getMethodName()))
            return true;
      }
      return false;
   }

   private static String prettyPrintStacktrace(StackTraceElement[] stackTraceElements) {
      StringBuilder sb = new StringBuilder();
      for (StackTraceElement ste : stackTraceElements) {
         sb.append("\tat ").append(ste).append('\n');
      }
      return sb.toString();
   }

   private static Set<Thread> getThreadsSnapshot() {
      ThreadGroup group = Thread.currentThread().getThreadGroup();
      while (group.getParent() != null) {
         group = group.getParent();
      }

      int capacity = group.activeCount() * 2;
      while (true) {
         Thread[] threadsArray = new Thread[capacity];
         int count = group.enumerate(threadsArray, true);
         if (count < capacity)
            return Arrays.stream(threadsArray, 0, count).collect(Collectors.toSet());

         capacity = count * 2;
      }
   }

   /**
    * Ignore threads matching a predicate.
    */
   public static void ignoreThreadsMatching(Predicate<Thread> filter) {
      // Update the thread ownership information
      Set<Thread> currentThreads = getThreadsSnapshot();
      for (Thread thread : currentThreads) {
         if (filter.test(thread)) {
            ignoreThread(thread);
         }
      }
   }

   /**
    * Ignore a running thread.
    */
   public static void ignoreThread(Thread thread) {
      runningThreads.computeIfAbsent(thread, k -> new LeakInfo(thread, IGNORED));
   }

   /**
    * Ignore threads containing a regex.
    */
   public static void ignoreThreadsContaining(String threadNameRegex) {
      Pattern pattern = Pattern.compile(".*" + threadNameRegex + ".*");
      ignoreThreadsMatching(thread -> pattern.matcher(thread.getName()).matches());
   }

   /**
    * Temporarily exclude live resource threads without changing their recorded ownership.
    * Close the returned scope before checking that the resource has released its threads.
    *
    * @param filter identifies threads owned by the live resource
    * @return an independent, idempotent scope for this exclusion
    */
   public static AutoCloseable temporarilyIgnoreThreads(Predicate<Thread> filter) {
      Predicate<Thread> scope = thread -> filter.test(thread);
      temporaryIgnores.add(scope);
      return () -> temporaryIgnores.remove(scope);
   }

   private static class LeakInfo {
      final Thread thread;
      final LeakException stacktrace;
      boolean reported;

      LeakInfo(Thread thread, LeakException stacktrace) {
         this.thread = thread;
         this.stacktrace = stacktrace;
      }

      void markReported() {
         reported = true;
      }

      boolean shouldReport() {
         return stacktrace != IGNORED && !reported;
      }

      @Override
      public String toString() {
         String owners;
         if (stacktrace == IGNORED) {
            owners = "ignored";
         } else {
            owners = "created by " + stacktrace.getMessage();
         }
         return "{" + thread.getName() + ": " + owners + "}";
      }
   }

   private static class LeakException extends Exception {
      private static final long serialVersionUID = 2192447894828825555L;

      LeakException(String testName) {
         super(testName, null, false, false);
      }

      LeakException(String message, LeakException parent) {
         super(message + " << " + parent.getMessage(), parent, false, true);
      }
   }
}
