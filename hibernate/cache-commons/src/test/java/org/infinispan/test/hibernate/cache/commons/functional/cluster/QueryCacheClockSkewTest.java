package org.infinispan.test.hibernate.cache.commons.functional.cluster;

import static org.infinispan.testing.Eventually.eventuallyEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.Statement;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.hibernate.SessionFactory;
import org.hibernate.boot.registry.StandardServiceRegistryBuilder;
import org.hibernate.cache.spi.TimestampsRegion;
import org.hibernate.engine.spi.SessionFactoryImplementor;
import org.infinispan.AdvancedCache;
import org.infinispan.commons.time.ControlledTimeService;
import org.infinispan.context.Flag;
import org.infinispan.hibernate.cache.commons.InfinispanBaseRegion;
import org.infinispan.test.hibernate.cache.commons.functional.entities.Name;
import org.infinispan.test.hibernate.cache.commons.functional.entities.Person;
import org.infinispan.test.hibernate.cache.commons.util.TestRegionFactory;
import org.infinispan.test.hibernate.cache.commons.util.TxUtil;
import org.junit.Test;

public class QueryCacheClockSkewTest extends DualNodeTest {

   private static final long TIMEOUT = 60000;

   private final ControlledTimeService timeService = new ControlledTimeService();
   private final ControlledTimeService readerClock = new ControlledTimeService();

   @Override
   public List<Object[]> getParameters() {
      // The timestamps region is replicated in every mode; these cover JTA and resource-local transactions.
      return Arrays.asList(TRANSACTIONAL, READ_WRITE_REPLICATED, READ_WRITE_DISTRIBUTED);
   }

   @Override
   public String[] getMappings() {
      return new String[0];
   }

   @Override
   protected Class<?>[] getAnnotatedClasses() {
      return new Class<?>[]{Person.class};
   }

   @Override
   protected void addSettings(Map settings) {
      super.addSettings(settings);
      settings.put(TestRegionFactory.TIME_SERVICE, timeService);
   }

   @Override
   protected void cleanupTest() throws Exception {
      withTxSession(sessionFactory(), s -> s.createMutationQuery("delete from Person").executeUpdate());
      super.cleanupTest();
   }

   @Override
   protected void cleanupTransactionManagement() {
      // Keep the transaction managers: both session factories live for all the test methods.
      DualNodeJtaTransactionManagerImpl.cleanupTransactions();
   }

   @Test
   public void completionFiveMillisAheadShouldAllowHitsAfterCatchUp() throws Exception {
      SessionFactoryImplementor writer = sessionFactory();
      SessionFactoryImplementor reader = secondNodeEnvironment().getSessionFactory();
      Name name = new Name("John", "Black");
      warmQuery(writer, reader, name, 0);
      timeService.advance(5);
      withTxSession(writer, s -> s.find(Person.class, name).setAge(27));
      awaitReplicated(reader, timeService.wallClockTime());

      readerClock.advance(6);
      assertEquals(27, scalarAge(reader, true));
      reader.getStatistics().clear();
      assertEquals(27, scalarAge(reader, true));
      assertEquals(1, reader.getStatistics().getQueryCacheHitCount());
   }

   @Test
   public void readerAheadMustNotReuseResultAfterClocksConverge() throws Exception {
      SessionFactoryImplementor writer = sessionFactory();
      SessionFactoryImplementor reader = secondNodeEnvironment().getSessionFactory();
      Name name = new Name("Mary", "Green");
      warmQuery(writer, reader, name, 5);

      // The commit happens after the query but its timestamp is 3 ms earlier.
      timeService.advance(2);
      withTxSession(writer, s -> s.find(Person.class, name).setAge(27));
      awaitReplicated(reader, timeService.wallClockTime());

      readerClock.advance(2);
      timeService.advance(5);
      assertEquals(27, scalarAge(reader, true));
   }

   @Test
   public void delayedPairMustNotUndoNewerInvalidation() throws Exception {
      SessionFactoryImplementor writer = sessionFactory();
      SessionFactoryImplementor reader = secondNodeEnvironment().getSessionFactory();
      warmQuery(writer, reader, new Name("Paul", "Brown"), 0);
      long query = readerClock.wallClockTime();
      readerClock.advance(15);
      timeService.advance(15);

      // Two senders, each in order. The older transaction finished before the cached query.
      // The newer transaction changed its result. Both clocks agree throughout.
      updateAndReplay(writer, reader, query + 9 + TIMEOUT, query + 10, query - 10 + TIMEOUT, query - 5);
      assertEquals(27, scalarAge(reader, true));
   }

   @Test
   public void delayedCompletionMustNotReviveCachedResults() throws Exception {
      SessionFactoryImplementor writer = sessionFactory();
      SessionFactoryImplementor reader = secondNodeEnvironment().getSessionFactory();
      warmQuery(writer, reader, new Name("Jane", "White"), 0);
      readerClock.advance(10);
      timeService.advance(15);
      long now = readerClock.wallClockTime();
      updateAndReplay(writer, reader, now - 100 + TIMEOUT, now + 5, now - 20);
      readerClock.advance(5);
      // Keep the result hot beyond the pre-invalidation timeout and max-idle.
      for (int i = 0; i < 12; ++i) {
         readerClock.advance(10000);
         timeService.advance(10000);
         assertEquals(27, scalarAge(reader, true));
      }
   }

   @Test
   public void concurrentUpdatesWithEqualPreInvalidationsMustNotReviveCachedResults() throws Exception {
      assertOverlappingUpdates(0);
   }

   @Test
   public void updateStartingAfterHalfTimeoutMustRespectPendingPreInvalidation() throws Exception {
      assertOverlappingUpdates(TIMEOUT / 2 + 1000);
   }

   private void assertOverlappingUpdates(long delay) throws Exception {
      SessionFactoryImplementor writer = sessionFactory();
      SessionFactoryImplementor reader = secondNodeEnvironment().getSessionFactory();
      warmQuery(writer, reader, new Name("Kim", "Black"), 0);
      InfinispanBaseRegion region = (InfinispanBaseRegion) writer.getCache().getTimestampsCache().getRegion();
      // Wait for each listener invocation, even when both writes have the same value.
      AdvancedCache<Object, Object> timestamps = region.getCache().withFlags(Flag.FORCE_SYNCHRONOUS);
      Object key = space(reader);
      long start = readerClock.wallClockTime();
      timestamps.put(key, start + TIMEOUT);
      if (delay > 0) {
         readerClock.advance(delay);
         timeService.advance(delay);
      }
      timestamps.put(key, start + delay + TIMEOUT);

      // B completes first. A is still pending when the reader caches the old database value.
      readerClock.advance(1);
      timestamps.put(key, readerClock.wallClockTime());
      readerClock.advance(1);
      assertEquals(26, scalarAge(reader, true));

      // A commits with its clock four milliseconds behind the reader.
      readerClock.advance(2);
      updateDatabase(writer, reader);
      timestamps.put(key, timeService.wallClockTime());
      assertEquals(27, scalarAge(reader, true));
   }

   private void updateAndReplay(SessionFactoryImplementor writer, SessionFactoryImplementor reader, long... timestamps)
         throws Exception {
      // This drives the real replication path without relying on transport reordering.
      updateDatabase(writer, reader);
      TimestampsRegion region = writer.getCache().getTimestampsCache().getRegion();
      for (long timestamp : timestamps) {
         region.putIntoCache(space(reader), timestamp, null);
         awaitReplicated(reader, timestamp);
      }
   }

   private void updateDatabase(SessionFactoryImplementor writer, SessionFactoryImplementor reader) throws Exception {
      // Control delivery independently of the database commit. JDBC bypasses ORM invalidations.
      withTxSession(writer, s -> s.doWork(connection -> {
         try (Statement statement = connection.createStatement()) {
            assertEquals(1, statement.executeUpdate("update Person set age = 27"));
         }
      }));
      assertEquals(27, scalarAge(reader, false));
   }

   @Override
   protected void configureSecondNode(StandardServiceRegistryBuilder builder) {
      super.configureSecondNode(builder);
      builder.applySetting(TestRegionFactory.TIME_SERVICE, readerClock);
   }

   private void warmQuery(SessionFactoryImplementor writer, SessionFactoryImplementor reader, Name name, long readerLead) throws Exception {
      // The session factories can be reused across test methods.
      long start = Math.max(timeService.wallClockTime(), readerClock.wallClockTime()) + TIMEOUT + 1;
      timeService.advance(start - timeService.wallClockTime());
      readerClock.advance(start - readerClock.wallClockTime());
      withTxSession(writer, s -> s.persist(new Person(name.getFirstName(), name.getLastName(), 26)));
      awaitReplicated(reader, start);
      timeService.advance(TIMEOUT + 1 - readerLead);
      readerClock.advance(TIMEOUT + 1);
      assertEquals(26, scalarAge(reader, true));
      reader.getStatistics().clear();
      assertEquals(26, scalarAge(reader, true));
      assertEquals(1, reader.getStatistics().getQueryCacheHitCount());
   }

   private int scalarAge(SessionFactory factory, boolean cacheable) throws Exception {
      return TxUtil.withTxSessionApply(useJta, factory, s ->
            s.createQuery("select p.age from Person p", Integer.class).setCacheable(cacheable).getSingleResult());
   }

   private Object space(SessionFactoryImplementor reader) {
      TimestampsRegion region = reader.getCache().getTimestampsCache().getRegion();
      Set<?> spaces = ((InfinispanBaseRegion) region).getCache().keySet();
      assertEquals(1, spaces.size());
      return spaces.iterator().next();
   }

   private void awaitReplicated(SessionFactoryImplementor reader, long timestamp) {
      TimestampsRegion region = reader.getCache().getTimestampsCache().getRegion();
      AdvancedCache<Object, Object> cache = ((InfinispanBaseRegion) region).getCache();
      eventuallyEquals(1, cache::size, 10000, 10, TimeUnit.MILLISECONDS);
      Object key = space(reader);
      eventuallyEquals(timestamp, () -> cache.get(key), 10000, 10, TimeUnit.MILLISECONDS);
   }
}
