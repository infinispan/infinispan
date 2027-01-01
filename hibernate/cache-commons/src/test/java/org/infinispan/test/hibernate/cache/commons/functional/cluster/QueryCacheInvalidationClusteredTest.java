package org.infinispan.test.hibernate.cache.commons.functional.cluster;

import static org.infinispan.testing.Eventually.eventuallyEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.hibernate.SessionFactory;
import org.hibernate.cache.spi.TimestampsRegion;
import org.hibernate.engine.spi.SessionFactoryImplementor;
import org.hibernate.stat.Statistics;
import org.infinispan.commons.time.ControlledTimeService;
import org.infinispan.hibernate.cache.commons.InfinispanBaseRegion;
import org.infinispan.test.hibernate.cache.commons.functional.entities.Name;
import org.infinispan.test.hibernate.cache.commons.functional.entities.Person;
import org.infinispan.test.hibernate.cache.commons.util.TestRegionFactory;
import org.infinispan.test.hibernate.cache.commons.util.TxUtil;
import org.junit.Test;

/**
 * Reproducer for <a href="https://github.com/infinispan/infinispan/issues/18788">#18788</a>.
 * <p>
 * An entity change makes Hibernate write two update timestamps for the affected table: first
 * {@code now + timeout} ({@code TimestampsCache#preInvalidate}), then {@code now} once the transaction completes
 * ({@code TimestampsCache#invalidate}). The second one reaches the other nodes as a remote modification of the
 * replicated timestamps cache. If it doesn't replace the first one there, every query result that node caches is
 * stale for the whole timeout, so each execution misses the query cache and runs the query again.
 */
public class QueryCacheInvalidationClusteredTest extends DualNodeTest {

   private static final long TIMEOUT = 60000;

   private final ControlledTimeService timeService = new ControlledTimeService();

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
   public void testRemoteNodeCachesQueryAfterUpdate() throws Exception {
      SessionFactoryImplementor localFactory = sessionFactory();
      SessionFactoryImplementor remoteFactory = secondNodeEnvironment().getSessionFactory();
      Name name = new Name("John", "Black");

      withTxSession(localFactory, s -> s.persist(new Person(name.getFirstName(), name.getLastName(), 26)));
      // Let the insert's pre-invalidation window pass, so that both nodes start from a committed timestamp.
      timeService.advance(TIMEOUT + 1);
      assertMissThenHits(localFactory, 26);
      assertMissThenHits(remoteFactory, 26);

      long updateTimestamp = timeService.wallClockTime();
      withTxSession(localFactory, s -> s.find(Person.class, name).setAge(27));
      // The timestamps cache replicates asynchronously: wait until the remote node sees the invalidation.
      awaitLastUpdate(remoteFactory, updateTimestamp);
      timeService.advance(1);

      assertMissThenHits(remoteFactory, 27);
      assertMissThenHits(localFactory, 27);
   }

   @Test
   public void testBothNodesCacheQueryAfterAlternatingUpdates() throws Exception {
      SessionFactoryImplementor localFactory = sessionFactory();
      SessionFactoryImplementor remoteFactory = secondNodeEnvironment().getSessionFactory();
      Name name = new Name("Jane", "White");

      withTxSession(localFactory, s -> s.persist(new Person(name.getFirstName(), name.getLastName(), 30)));
      timeService.advance(TIMEOUT + 1);

      // Each node in turn updates the entity; the other node has to pick up the invalidation from the remote event.
      int age = 30;
      for (int i = 0; i < 4; i++) {
         SessionFactoryImplementor updater = i % 2 == 0 ? localFactory : remoteFactory;
         SessionFactoryImplementor other = updater == localFactory ? remoteFactory : localFactory;
         int newAge = ++age;
         long updateTimestamp = timeService.wallClockTime();
         withTxSession(updater, s -> s.find(Person.class, name).setAge(newAge));
         awaitLastUpdate(other, updateTimestamp);
         timeService.advance(1);

         assertMissThenHits(other, newAge);
         assertMissThenHits(updater, newAge);
         timeService.advance(1);
      }
   }

   private void assertMissThenHits(SessionFactory factory, int expectedAge) throws Exception {
      Statistics statistics = factory.getStatistics();
      statistics.clear();
      assertEquals(expectedAge, queryAge(factory));
      assertEquals(1, statistics.getQueryCacheMissCount(), "first query after the update should miss");
      assertEquals(1, statistics.getQueryCachePutCount(), "first query after the update should cache its result");

      for (int i = 0; i < 3; i++) {
         statistics.clear();
         assertEquals(expectedAge, queryAge(factory));
         assertEquals(0, statistics.getQueryCacheMissCount(), "query should not miss once its result is cached");
         assertEquals(1, statistics.getQueryCacheHitCount(), "query should hit the cached result");
      }
   }

   private int queryAge(SessionFactory factory) throws Exception {
      return TxUtil.withTxSessionApply(useJta, factory, s -> {
         List<Person> people = s.createQuery("from Person", Person.class).setCacheable(true).list();
         assertEquals(1, people.size());
         return people.get(0).getAge();
      });
   }

   private void awaitLastUpdate(SessionFactoryImplementor factory, long expected) {
      TimestampsRegion region = factory.getCache().getTimestampsCache().getRegion();
      // The only table these tests modify is Person's, so the region holds a single space.
      Set<?> spaces = ((InfinispanBaseRegion) region).getCache().keySet();
      assertEquals(1, spaces.size(), "unexpected spaces " + spaces);
      Object space = spaces.iterator().next();
      eventuallyEquals(expected, () -> region.getFromCache(space, null), 10000, 10, TimeUnit.MILLISECONDS);
   }
}
