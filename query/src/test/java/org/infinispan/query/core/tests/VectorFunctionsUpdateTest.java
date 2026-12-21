package org.infinispan.query.core.tests;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;
import static org.infinispan.configuration.cache.IndexStorage.LOCAL_HEAP;

import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;

import org.infinispan.Cache;
import org.infinispan.commons.api.query.Query;
import org.infinispan.commons.dataconversion.MediaType;
import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.protostream.sampledomain.TestDomainSCI;
import org.infinispan.protostream.sampledomain.VectorDoc;
import org.infinispan.test.MultipleCacheManagersTest;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * The vector built-in functions through complete Ickle UPDATE statements on a 3 node distributed cluster, so
 * that most of the entries are updated on a node other than the one running the statement. The statements run
 * on an indexed cache storing protobuf (values are read from the encoded message), and on caches storing Java
 * objects (values are read through reflection), both indexed and not indexed.
 * <p>
 * An UPDATE statement on a <em>non-indexed cache storing protobuf</em> currently updates no entry at all, even
 * with a plain {@code SET dim = 7}, regardless of the vector functions, so that combination is not covered here.
 */
@Test(groups = "functional", testName = "query.core.tests.VectorFunctionsUpdateTest")
public class VectorFunctionsUpdateTest extends MultipleCacheManagersTest {

   private static final int NODES = 3;
   private static final int DOCS = 12;

   private static final String PROTOBUF_INDEXED = "vector-protobuf-indexed";
   private static final String OBJECT_INDEXED = "vector-object-indexed";
   private static final String OBJECT_PLAIN = "vector-object-plain";
   private static final String[] CACHES = {PROTOBUF_INDEXED, OBJECT_INDEXED, OBJECT_PLAIN};

   // embedded queries address the entity by its class name, whatever the storage of the cache
   private static final String ENTITY = VectorDoc.class.getName();

   @Override
   protected void createCacheManagers() {
      createClusteredCaches(NODES, TestDomainSCI.INSTANCE, cacheConfig(false, false));
      defineConfigurationOnAllManagers(PROTOBUF_INDEXED, cacheConfig(true, true));
      defineConfigurationOnAllManagers(OBJECT_INDEXED, cacheConfig(false, true));
      defineConfigurationOnAllManagers(OBJECT_PLAIN, cacheConfig(false, false));
      waitForClusterToForm(CACHES);
   }

   private ConfigurationBuilder cacheConfig(boolean protobuf, boolean indexed) {
      ConfigurationBuilder builder = getDefaultClusteredCacheConfig(CacheMode.DIST_SYNC, false);
      // a single owner per key: the entries are spread among all the nodes, and are not backed up locally
      builder.clustering().hash().numOwners(1);
      if (protobuf) {
         builder.encoding().mediaType(MediaType.APPLICATION_PROTOSTREAM_TYPE);
      }
      if (indexed) {
         builder.indexing().enable().storage(LOCAL_HEAP).addIndexedEntity(VectorDoc.class);
      }
      return builder;
   }

   @BeforeMethod
   public void populate() {
      for (String name : CACHES) {
         cache(0, name).clear();
         Cache<String, VectorDoc> cache = cache(0, name);
         // vector i is (3, 4) * (i + 1): dimension 2, norm 5 * (i + 1)
         IntStream.range(0, DOCS).forEach(i -> cache.put("d" + i, doc("a", 3f * (i + 1), 4f * (i + 1))));
      }
   }

   private static VectorDoc doc(String name, float... embedding) {
      VectorDoc doc = new VectorDoc();
      doc.setName(name);
      doc.setEmbedding(embedding);
      return doc;
   }

   @Test
   public void testVectorDimAndNorm() {
      for (String name : CACHES) {
         assertEntriesAreSpread(name);
         Query<VectorDoc> update = cache(0, name).query("UPDATE FROM " + ENTITY
               + " SET dim = vectorDim(embedding), SET norm = vectorNorm(embedding) WHERE name = 'a'");
         assertThat(update.executeStatement()).describedAs(name).isEqualTo(DOCS);

         for (int i = 0; i < DOCS; i++) {
            for (int node = 0; node < NODES; node++) {
               VectorDoc result = this.<String, VectorDoc>cache(node, name).get("d" + i);
               assertThat(result.getDim()).describedAs("%s d%d on node %d", name, i, node).isEqualTo(2);
               assertThat(result.getNorm()).describedAs("%s d%d on node %d", name, i, node)
                     .isEqualTo(5.0 * (i + 1), within(1e-4));
            }
         }
      }
   }

   @Test
   public void testVectorDotWithFloatArrayParameter() {
      assertDotWithParameter(new float[]{1f, 2f});
   }

   @Test
   public void testVectorDotWithDoubleArrayParameter() {
      assertDotWithParameter(new double[]{1.0, 2.0});
   }

   @Test
   public void testVectorDotWithCollectionParameter() {
      assertDotWithParameter(List.of(1f, 2f));
   }

   // the vector is the argument of the query, so it is marshalled to the nodes owning the entries
   private void assertDotWithParameter(Object other) {
      for (String name : CACHES) {
         Query<VectorDoc> update = cache(0, name).query("UPDATE FROM " + ENTITY
               + " SET norm = vectorDot(embedding, :other) WHERE name = 'a'");
         update.setParameter("other", other);
         assertThat(update.executeStatement()).describedAs(name).isEqualTo(DOCS);

         for (int i = 0; i < DOCS; i++) {
            for (int node = 0; node < NODES; node++) {
               // (3, 4) * (i + 1) . (1, 2)
               assertThat(this.<String, VectorDoc>cache(node, name).get("d" + i).getNorm())
                     .describedAs("%s d%d on node %d", name, i, node)
                     .isEqualTo(11.0 * (i + 1), within(1e-4));
            }
         }
      }
   }

   @Test
   public void testVectorDimensionMismatchParameter() {
      for (String name : CACHES) {
         Query<VectorDoc> update = cache(0, name).query("UPDATE FROM " + ENTITY
               + " SET norm = vectorDot(embedding, :other) WHERE name = 'a'");
         update.setParameter("other", new float[]{1f, 2f, 3f});
         assertThatThrownBy(update::executeStatement)
               .describedAs(name)
               .hasStackTraceContaining("ISPN028560");
      }
   }

   // --- WHERE clause, using the examples from issue #18631 ---
   // The vector functions can be used in the SET expressions and in SELECT projections, like every built-in
   // function. A function call in the WHERE clause itself is not supported by the Ickle parser for any function,
   // so the WHERE clause here filters on plain properties, in the same statement or in a follow-up statement.

   private static float[] filled(int dim, float value) {
      float[] v = new float[dim];
      Arrays.fill(v, value);
      return v;
   }

   /**
    * UPDATE FROM Document SET norm = vectorNorm(embedding) WHERE embedding IS NOT NULL
    * <p>
    * Besides the entries matching the WHERE clause, each cache holds entries that must be skipped, so the test
    * fails if the clause is ignored: they are not counted by the statement and keep their initial norm.
    */
   @Test
   public void testWhereEmbeddingIsNotNull() {
      double untouched = -1;
      for (String name : CACHES) {
         Cache<String, VectorDoc> cache = cache(0, name);
         cache.clear();
         cache.put("d1", doc("a", 3f, 4f));
         cache.put("d2", doc("b", 1f, 0f));
         cache.put("d3", doc("c", 0f, 2f));

         // the embedding is not an indexed field, so on the indexed protobuf cache the filter is on the name, and
         // the entries to skip have no name (a protobuf repeated field is never null, it is empty instead)
         boolean protobuf = PROTOBUF_INDEXED.equals(name);
         String where = protobuf ? "name IS NOT NULL" : "embedding IS NOT NULL";
         VectorDoc skipped1 = protobuf ? doc(null, 6f, 8f) : doc("x", (float[]) null);
         VectorDoc skipped2 = protobuf ? doc(null, 5f, 12f) : doc("y", (float[]) null);
         skipped1.setNorm(untouched);
         skipped2.setNorm(untouched);
         cache.put("n1", skipped1);
         cache.put("n2", skipped2);

         Query<VectorDoc> update = cache.query("UPDATE FROM " + ENTITY
               + " SET norm = vectorNorm(embedding) WHERE " + where);
         assertThat(update.executeStatement()).describedAs(name).isEqualTo(3);

         assertNorm(name, "d1", 5.0);
         assertNorm(name, "d2", 1.0);
         assertNorm(name, "d3", 2.0);
         assertNorm(name, "n1", untouched);
         assertNorm(name, "n2", untouched);
      }
   }

   /**
    * UPDATE FROM Document SET invalid = true WHERE vectorDim(embedding) != 1536, in two steps: the dimension is
    * stored first, then used in the WHERE clause.
    */
   @Test
   public void testValidateDimension() {
      for (String name : CACHES) {
         Cache<String, VectorDoc> cache = cache(0, name);
         cache.clear();
         cache.put("d1", doc("a", 3f, 4f));
         cache.put("d2", doc("b", filled(1536, 0.5f)));
         cache.put("d3", doc("c", 1f, 2f, 3f));

         Query<VectorDoc> store = cache.query("UPDATE FROM " + ENTITY + " SET dim = vectorDim(embedding)");
         assertThat(store.executeStatement()).describedAs(name).isEqualTo(3);

         Query<VectorDoc> flag = cache.query("UPDATE FROM " + ENTITY + " SET invalid = true WHERE dim != 1536");
         assertThat(flag.executeStatement()).describedAs(name).isEqualTo(2);

         for (int node = 0; node < NODES; node++) {
            assertThat(this.<String, VectorDoc>cache(node, name).get("d1").isInvalid()).isTrue();
            assertThat(this.<String, VectorDoc>cache(node, name).get("d2").isInvalid()).isFalse();
            assertThat(this.<String, VectorDoc>cache(node, name).get("d2").getDim()).isEqualTo(1536);
            assertThat(this.<String, VectorDoc>cache(node, name).get("d3").isInvalid()).isTrue();
         }
      }
   }

   /**
    * UPDATE FROM Document SET spamScore = vectorDot(embedding, :centroid) WHERE vectorDot(embedding, :centroid) > 0.92,
    * in two steps: the score is stored first, then used in the WHERE clause.
    */
   @Test
   public void testSimilarityThreshold() {
      for (String name : CACHES) {
         Cache<String, VectorDoc> cache = cache(0, name);
         cache.clear();
         cache.put("d1", doc("a", 0.6f, 0.8f));  // parallel to the centroid, dot = 1.0
         cache.put("d2", doc("b", 0.8f, -0.6f)); // orthogonal to the centroid, dot = 0.0

         Query<VectorDoc> score = cache.query("UPDATE FROM " + ENTITY + " SET norm = vectorDot(embedding, :centroid)");
         score.setParameter("centroid", new float[]{0.6f, 0.8f});
         assertThat(score.executeStatement()).describedAs(name).isEqualTo(2);

         Query<VectorDoc> flag = cache.query("UPDATE FROM " + ENTITY + " SET invalid = true WHERE norm > 0.92");
         assertThat(flag.executeStatement()).describedAs(name).isEqualTo(1);

         for (int node = 0; node < NODES; node++) {
            assertThat(this.<String, VectorDoc>cache(node, name).get("d1").isInvalid()).isTrue();
            assertThat(this.<String, VectorDoc>cache(node, name).get("d2").isInvalid()).isFalse();
         }
      }
   }

   @Test
   public void testVectorFunctionsInSelectProjection() {
      for (String name : CACHES) {
         Cache<String, VectorDoc> cache = cache(0, name);
         cache.put("d99", doc("b", 1f, 2f, 2f));

         Query<Object[]> select = cache.query("SELECT vectorDim(embedding), vectorNorm(embedding) FROM " + ENTITY
               + " WHERE name = 'b'");
         assertThat(select.list()).describedAs(name).hasSize(1);
         Object[] row = select.list().get(0);
         assertThat(row[0]).isEqualTo(3);
         assertThat((Double) row[1]).isEqualTo(3.0, within(1e-9));
      }
   }

   private void assertNorm(String name, String key, double expected) {
      for (int node = 0; node < NODES; node++) {
         assertThat(this.<String, VectorDoc>cache(node, name).get(key).getNorm())
               .describedAs("%s %s on node %d", name, key, node).isEqualTo(expected, within(1e-9));
      }
   }

   /**
    * Checks that the entries are not all owned by the node running the statement, otherwise the test would not
    * exercise the functions on remote nodes.
    */
   private void assertEntriesAreSpread(String name) {
      Cache<String, VectorDoc> cache = cache(0, name);
      long remote = IntStream.range(0, DOCS)
            .filter(i -> !cache.getAdvancedCache().getDistributionManager().getCacheTopology()
                  .getDistribution("d" + i).isPrimary())
            .count();
      assertThat(remote).describedAs("entries not owned by node 0 in " + name).isPositive();
   }
}
