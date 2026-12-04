package org.infinispan.query.aggregation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.infinispan.configuration.cache.IndexStorage.LOCAL_HEAP;

import java.util.List;

import org.infinispan.api.annotations.indexing.Basic;
import org.infinispan.api.annotations.indexing.Indexed;
import org.infinispan.api.annotations.indexing.Keyword;
import org.infinispan.api.annotations.indexing.Vector;
import org.infinispan.commons.api.query.Query;
import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.protostream.GeneratedSchema;
import org.infinispan.protostream.annotations.Proto;
import org.infinispan.protostream.annotations.ProtoSchema;
import org.infinispan.test.MultipleCacheManagersTest;
import org.testng.annotations.Test;

@Test(groups = "functional", testName = "query.aggregation.DistributedAverageFilteringTest")
public class DistributedAverageFilteringTest extends MultipleCacheManagersTest {

   @Proto
   @Indexed
   public record FilteredScore(
         @Keyword(projectable = true, aggregable = true, sortable = true) String category,
         @Vector(dimension = 3) float[] vector,
         @Keyword(projectable = true, aggregable = true) String tag,
         @Basic(projectable = true, aggregable = true) Long score) {
   }

   @ProtoSchema(includeClasses = FilteredScore.class, schemaPackageName = "filtering", service = false)
   public interface FilteredScoreSchema extends GeneratedSchema {
      FilteredScoreSchema INSTANCE = new FilteredScoreSchemaImpl();
   }

   @Override
   protected void createCacheManagers() {
      ConfigurationBuilder indexed = getDefaultClusteredCacheConfig(CacheMode.DIST_SYNC);
      indexed.indexing().enable()
            .storage(LOCAL_HEAP)
            .addIndexedEntity(FilteredScore.class);

      createClusteredCaches(2, FilteredScoreSchema.INSTANCE, indexed);
   }

   public void testDistributedGroupedAverageWithFiltering() {
      cache(0).put("item1", new FilteredScore("groupA", new float[]{1.0f, 1.0f, 1.0f}, "cat", 10L));
      cache(0).put("item2", new FilteredScore("groupA", new float[]{1.0f, 1.0f, 1.0f}, "dog", 100L));

      Query<Object[]> query = cache(0).query(
            "select f.category, avg(f.score) from org.infinispan.query.aggregation.DistributedAverageFilteringTest$FilteredScore f " +
            "where f.vector <-> [1.0, 1.0, 1.0]~2 filtering f.tag = 'cat' group by f.category");
      List<Object[]> list = query.list();

      assertThat(list).hasSize(1);
      assertThat(list.get(0)[0]).isEqualTo("groupA");
      assertThat(((Number) list.get(0)[1]).doubleValue()).isEqualTo(10.0d);
   }

   public void testDistributedGroupedAverageIsWeightedByMatchingRecords() {
      cache(0).put(keyOwnedBy(0, 0),
            new FilteredScore("groupB", new float[]{1.0f, 1.0f, 1.0f}, "dog", 10L));
      cache(0).put(keyOwnedBy(1, 1),
            new FilteredScore("groupB", new float[]{1.0f, 1.0f, 1.0f}, "dog", 20L));
      cache(0).put(keyOwnedBy(1, 2),
            new FilteredScore("groupB", new float[]{1.0f, 1.0f, 1.0f}, "dog", 100L));

      Query<Object[]> query = cache(0).query(
            "select f.category, avg(f.score) from org.infinispan.query.aggregation.DistributedAverageFilteringTest$FilteredScore f " +
            "where f.category = 'groupB' group by f.category");
      List<Object[]> list = query.list();

      assertThat(list).containsExactly(new Object[]{"groupB", 130.0d / 3.0d});
   }

   private String keyOwnedBy(int node, int sequence) {
      var primaryOwner = cache(node).getAdvancedCache().getRpcManager().getAddress();
      for (int candidate = sequence * 1_000; ; candidate++) {
         String key = "key-" + candidate;
         var distribution = cache(0).getAdvancedCache().getDistributionManager().getCacheTopology().getDistribution(key);
         if (distribution.primary().equals(primaryOwner)) {
            return key;
         }
      }
   }
}
