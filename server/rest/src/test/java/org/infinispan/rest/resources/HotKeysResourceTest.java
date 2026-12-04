package org.infinispan.rest.resources;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;
import static org.infinispan.client.rest.configuration.Protocol.HTTP_11;
import static org.infinispan.commons.dataconversion.MediaType.TEXT_PLAIN_TYPE;
import static org.infinispan.configuration.cache.CacheMode.DIST_SYNC;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletionStage;

import org.infinispan.AdvancedCache;
import org.infinispan.Cache;
import org.infinispan.client.rest.RestResponse;
import org.infinispan.commons.dataconversion.MediaType;
import org.infinispan.commons.dataconversion.internal.Json;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.distribution.ch.KeyPartitioner;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.rest.ResponseHeader;
import org.infinispan.rest.TestClass;
import org.infinispan.rest.assertion.ResponseAssertion;
import org.infinispan.stats.HotKeyTracker;
import org.infinispan.test.TestingUtil;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Tests the REST v3 hot key endpoints: {@code /v3/caches/{cacheName}/_hotkeys},
 * {@code /v3/caches/{cacheName}/_hotkeys-reset} and {@code /v3/container/_hotkeys}.
 * <p>
 * Every cache operation runs through the embedded API of the first node, which also serves the REST requests. Hot key
 * tracking records only the operations that originate on a node, so the first node sees all of them. Embedded
 * operations are used instead of REST requests because a REST PUT also reads the entry, which would record a read.
 * </p>
 *
 * @since 16.4
 */
@Test(groups = "functional", testName = "rest.HotKeysResourceTest")
public class HotKeysResourceTest extends AbstractRestResourceTest {

   private static final String HOT_KEYS_CACHE = "hot-keys";
   private static final String UNTRACKED_CACHE = "untracked";
   private static final String TOP_ONE_CACHE = "hot-keys-top-one";
   private static final String BINARY_CACHE = "hot-keys-binary";
   private static final String PROTOSTREAM_CACHE = "hot-keys-protostream";

   @Override
   public Object[] factory() {
      return new Object[]{
            new HotKeysResourceTest().withSecurity(false).protocol(HTTP_11),
      };
   }

   @Override
   protected void defineCaches(EmbeddedCacheManager cm) {
      ConfigurationBuilder builder = new ConfigurationBuilder();
      builder.clustering().cacheMode(DIST_SYNC);
      // Plain text storage, so the embedded API can store String keys in a server-mode cache manager.
      builder.encoding().mediaType(TEXT_PLAIN_TYPE);
      builder.statistics().enable().hotKeys().enabled(true);
      cm.defineConfiguration(HOT_KEYS_CACHE, builder.build());

      // Same cache with statistics but without hot key tracking.
      builder.statistics().hotKeys().enabled(false);
      cm.defineConfiguration(UNTRACKED_CACHE, builder.build());

      // Each node lists only its hottest key, so a key can be counted on a node without being listed there.
      builder.statistics().hotKeys().enabled(true).topK(1);
      cm.defineConfiguration(TOP_ONE_CACHE, builder.build());

      // No encoding: a server-mode cache manager stores keys as application/unknown, which converts to no text format.
      ConfigurationBuilder binary = new ConfigurationBuilder();
      binary.clustering().cacheMode(DIST_SYNC);
      binary.statistics().enable().hotKeys().enabled(true);
      cm.defineConfiguration(BINARY_CACHE, binary.build());

      // ProtoStream storage converts to JSON, so keys are listed as JSON values.
      binary.encoding().mediaType(MediaType.APPLICATION_PROTOSTREAM_TYPE);
      cm.defineConfiguration(PROTOSTREAM_CACHE, binary.build());
   }

   /**
    * Starts every test with empty trackers on every node, since the tests share the caches.
    */
   @BeforeMethod
   public void resetHotKeyTrackers() {
      for (int i = 0; i < NUM_SERVERS; i++) {
         TestingUtil.extractComponent(cache(i, HOT_KEYS_CACHE), HotKeyTracker.class).reset();
         TestingUtil.extractComponent(cache(i, TOP_ONE_CACHE), HotKeyTracker.class).reset();
         TestingUtil.extractComponent(cache(i, BINARY_CACHE), HotKeyTracker.class).reset();
         TestingUtil.extractComponent(cache(i, PROTOSTREAM_CACHE), HotKeyTracker.class).reset();
      }
   }

   public void testLocalScopeReturnsCacheTotals() {
      Cache<String, String> cache = cache(0, HOT_KEYS_CACHE);
      cache.put("k1", "v1");
      cache.put("k2", "v2");
      cache.get("k1");
      cache.get("k1");
      cache.get("k2");

      Json body = hotKeys(HOT_KEYS_CACHE, "scope=local");

      assertThat(body.at("cache").asString()).as("cache name").isEqualTo(HOT_KEYS_CACHE);
      assertThat(body.at("read_ops").asLong()).as("reads recorded on the first node").isEqualTo(3);
      assertThat(body.at("write_ops").asLong()).as("writes recorded on the first node").isEqualTo(2);
      assertThat(body.at("total_ops").asLong()).as("reads plus writes").isEqualTo(5);
   }

   public void testCacheWithoutTrackingReturnsNotFound() {
      try (RestResponse response = join(client.raw().get(String.format("/rest/v3/caches/%s/_hotkeys", UNTRACKED_CACHE)))) {
         ResponseAssertion.assertThat(response).isNotFound();
      }
   }

   public void testSegmentsWithTrafficAreListedHottestFirst() {
      Cache<String, String> cache = cache(0, HOT_KEYS_CACHE);
      String hot = "hot";
      String warm = keyInAnotherSegment(cache, hot);

      // hot: 3 reads and 1 write; warm: 1 read and 1 write.
      cache.put(hot, "v");
      cache.get(hot);
      cache.get(hot);
      cache.get(hot);
      cache.put(warm, "v");
      cache.get(warm);

      Json segments = hotKeys(HOT_KEYS_CACHE, "scope=local").at("segments");

      assertThat(segments.asJsonList()).as("only the segments with traffic, in %s", segments).hasSize(2);
      assertSegment(segments, 0, segmentOf(cache, hot), 3, 1);
      assertSegment(segments, 1, segmentOf(cache, warm), 1, 1);
   }

   public void testTopKeysAreListedUnderTheirSegment() {
      Cache<String, String> cache = cache(0, HOT_KEYS_CACHE);
      String hot = "hot";
      String sibling = keyInSameSegment(cache, hot);
      String warm = keyInAnotherSegment(cache, hot);

      // hot: 3 reads and 1 write; sibling, in the same segment: 1 read and 2 writes; warm: 1 read and 1 write.
      cache.put(hot, "v");
      cache.get(hot);
      cache.get(hot);
      cache.get(hot);
      cache.put(sibling, "v");
      cache.put(sibling, "v");
      cache.get(sibling);
      cache.put(warm, "v");
      cache.get(warm);

      Json segments = hotKeys(HOT_KEYS_CACHE, "scope=local").at("segments");

      // The segment of hot and sibling has 7 accesses, so it comes first.
      Json shared = segments.at(0);
      assertThat(shared.at("segment").asInteger()).as("hottest segment in %s", segments).isEqualTo(segmentOf(cache, hot));
      Json sharedReads = shared.at("top_keys").at("reads");
      assertThat(sharedReads.asJsonList()).as("read keys of the shared segment in %s", segments).hasSize(2);
      assertTopKey(sharedReads, 0, hot, 3);
      assertTopKey(sharedReads, 1, sibling, 1);
      Json sharedWrites = shared.at("top_keys").at("writes");
      assertThat(sharedWrites.asJsonList()).as("written keys of the shared segment in %s", segments).hasSize(2);
      assertTopKey(sharedWrites, 0, sibling, 2);
      assertTopKey(sharedWrites, 1, hot, 1);

      Json other = segments.at(1);
      assertThat(other.at("segment").asInteger()).as("second segment in %s", segments).isEqualTo(segmentOf(cache, warm));
      Json otherReads = other.at("top_keys").at("reads");
      assertThat(otherReads.asJsonList()).as("read keys of the other segment in %s", segments).hasSize(1);
      assertTopKey(otherReads, 0, warm, 1);
      Json otherWrites = other.at("top_keys").at("writes");
      assertThat(otherWrites.asJsonList()).as("written keys of the other segment in %s", segments).hasSize(1);
      assertTopKey(otherWrites, 0, warm, 1);
   }

   public void testTypeFiltersTheKeyListsOnly() {
      Cache<String, String> cache = cache(0, HOT_KEYS_CACHE);
      cache.put("hot", "v");
      cache.get("hot");

      Json readsOnly = hotKeys(HOT_KEYS_CACHE, "scope=local&type=reads").at("segments").at(0);
      assertThat(readsOnly.at("top_keys").has("reads")).as("reads listed with type=reads in %s", readsOnly).isTrue();
      assertThat(readsOnly.at("top_keys").has("writes")).as("writes listed with type=reads in %s", readsOnly).isFalse();
      assertThat(readsOnly.at("write_ops").asLong()).as("write count with type=reads in %s", readsOnly).isEqualTo(1);

      Json writesOnly = hotKeys(HOT_KEYS_CACHE, "scope=local&type=writes").at("segments").at(0);
      assertThat(writesOnly.at("top_keys").has("writes")).as("writes listed with type=writes in %s", writesOnly).isTrue();
      assertThat(writesOnly.at("top_keys").has("reads")).as("reads listed with type=writes in %s", writesOnly).isFalse();
      assertThat(writesOnly.at("read_ops").asLong()).as("read count with type=writes in %s", writesOnly).isEqualTo(1);
   }

   public void testTopKLimitsTheKeysOfTheWholeCache() {
      Cache<String, String> cache = cache(0, HOT_KEYS_CACHE);
      // Three keys, each written once and read a different number of times: 3, 2 and 1.
      String first = "hot";
      String second = keyInAnotherSegment(cache, first);
      String third = keyInAnotherSegment(cache, first, second);
      int reads = 3;
      for (String key : List.of(first, second, third)) {
         cache.put(key, "v");
         for (int i = 0; i < reads; i++) {
            cache.get(key);
         }
         reads--;
      }

      Json segments = hotKeys(HOT_KEYS_CACHE, "scope=local&top-k=1").at("segments");

      assertThat(segments.asJsonList()).as("segments with traffic are all listed in %s", segments).hasSize(3);
      List<Json> topReads = new ArrayList<>();
      List<Json> topWrites = new ArrayList<>();
      for (Json segment : segments.asJsonList()) {
         topReads.addAll(segment.at("top_keys").at("reads").asJsonList());
         topWrites.addAll(segment.at("top_keys").at("writes").asJsonList());
      }
      assertThat(topReads).as("read keys across all segments in %s", segments).hasSize(1);
      assertThat(topReads.get(0).at("key").asString()).as("the most read key in %s", segments).isEqualTo(first);
      // The three keys tie on writes, so only the number of listed keys is fixed.
      assertThat(topWrites).as("written keys across all segments in %s", segments).hasSize(1);
   }

   public void testAllTrafficOnOneSegmentScoresFullImbalance() {
      Cache<String, String> cache = cache(0, HOT_KEYS_CACHE);
      cache.put("hot", "v");
      cache.get("hot");

      Json body = hotKeys(HOT_KEYS_CACHE, "scope=local");

      assertThat(body.at("imbalance_score").asDouble()).as("imbalance with one segment out of all taking every access")
            .isCloseTo(1.0, within(1e-9));
   }

   public void testSegmentsReportTheirPrimaryOwner() {
      Cache<String, String> cache = cache(0, HOT_KEYS_CACHE);
      String onFirst = keyPrimaryOn(0, "first-");
      String onSecond = keyPrimaryOn(1, "second-");
      cache.put(onFirst, "v");
      cache.put(onSecond, "v");

      Json segments = hotKeys(HOT_KEYS_CACHE, "scope=local").at("segments");

      assertThat(segmentEntry(segments, segmentOf(cache, onFirst)).at("owner").asString())
            .as("owner of the segment of %s in %s", onFirst, segments)
            .isEqualTo(manager(0).getCacheManagerInfo().getNodeName());
      assertThat(segmentEntry(segments, segmentOf(cache, onSecond)).at("owner").asString())
            .as("owner of the segment of %s in %s", onSecond, segments)
            .isEqualTo(manager(1).getCacheManagerInfo().getNodeName());
   }

   public void testClusterScopeSumsEveryNode() {
      Cache<String, String> first = cache(0, HOT_KEYS_CACHE);
      Cache<String, String> second = cache(1, HOT_KEYS_CACHE);
      String hot = "hot";
      String warm = keyInAnotherSegment(first, hot);

      // hot: written and read twice on the first node, read once on the second. warm: written on the second only.
      first.put(hot, "v");
      first.get(hot);
      first.get(hot);
      second.get(hot);
      second.put(warm, "v");

      Json body = hotKeys(HOT_KEYS_CACHE, "scope=cluster");

      assertThat(body.at("read_ops").asLong()).as("reads of both nodes in %s", body).isEqualTo(3);
      assertThat(body.at("write_ops").asLong()).as("writes of both nodes in %s", body).isEqualTo(2);

      Json segments = body.at("segments");
      Json hotSegment = segmentEntry(segments, segmentOf(first, hot));
      assertThat(hotSegment.at("read_ops").asLong()).as("reads of the segment of %s in %s", hot, segments).isEqualTo(3);
      assertTopKey(hotSegment.at("top_keys").at("reads"), 0, hot, 3);

      Json warmSegment = segmentEntry(segments, segmentOf(first, warm));
      assertThat(warmSegment.at("write_ops").asLong()).as("writes of the segment of %s in %s", warm, segments).isEqualTo(1);
      assertTopKey(warmSegment.at("top_keys").at("writes"), 0, warm, 1);
   }

   public void testClusterScopeCountsKeysBelowANodesTopK() {
      Cache<String, String> first = cache(0, TOP_ONE_CACHE);
      Cache<String, String> second = cache(1, TOP_ONE_CACHE);
      String spread = "spread";
      String local = keyInAnotherSegment(first, spread);
      first.put(spread, "v");
      second.put(local, "v");

      // The first node lists spread, read 5 times.
      readTimes(first, spread, 5);
      // The second node reads local 3 times first, so its single slot holds local and spread, read 2 times, is not listed.
      readTimes(second, local, 3);
      readTimes(second, spread, 2);

      Json reads = segmentEntry(hotKeys(TOP_ONE_CACHE, "scope=cluster&type=reads").at("segments"), segmentOf(first, spread))
            .at("top_keys").at("reads");

      // Summing only the listed counts gives 5; the second node's reads of spread must be counted too.
      assertTopKey(reads, 0, spread, 7);
   }

   public void testResetClearsOnlyThisNodesTracker() {
      Cache<String, String> first = cache(0, HOT_KEYS_CACHE);
      Cache<String, String> second = cache(1, HOT_KEYS_CACHE);
      first.put("hot", "v");
      first.get("hot");
      second.get("hot");
      // The caches are shared by every test and only the trackers are reset before each one, so the cache statistics
      // hold the retrievals of earlier tests too.
      long retrievals = first.getAdvancedCache().getStats().getRetrievals();

      try (RestResponse response = join(client.raw().post(String.format("/rest/v3/caches/%s/_hotkeys-reset", HOT_KEYS_CACHE)))) {
         assertThat(response.status()).as("reset status").isEqualTo(204);
      }

      Json local = hotKeys(HOT_KEYS_CACHE, "scope=local");
      assertThat(local.at("total_ops").asLong()).as("accesses left on the first node in %s", local).isZero();
      assertThat(local.at("segments").asJsonList()).as("segments left on the first node in %s", local).isEmpty();

      // The request reached the first node only, so the second node keeps its read.
      Json cluster = hotKeys(HOT_KEYS_CACHE, "scope=cluster");
      assertThat(cluster.at("read_ops").asLong()).as("reads left in the cluster in %s", cluster).isEqualTo(1);

      // Only the hot key tracker is reset, not the cache statistics.
      assertThat(first.getAdvancedCache().getStats().getRetrievals()).as("retrievals of the first node").isEqualTo(retrievals);
   }

   public void testResetWithoutTrackingReturnsNotFound() {
      try (RestResponse response = join(client.raw().post(String.format("/rest/v3/caches/%s/_hotkeys-reset", UNTRACKED_CACHE)))) {
         ResponseAssertion.assertThat(response).isNotFound();
      }
   }

   public void testContainerLocalScopeListsThisNodesTrackedCaches() {
      Cache<String, String> tracked = cache(0, HOT_KEYS_CACHE);
      Cache<String, String> topOne = cache(0, TOP_ONE_CACHE);
      tracked.put("hot", "v");
      tracked.get("hot");
      topOne.put("hot", "v");
      topOne.get("hot");
      topOne.get("hot");
      cache(0, UNTRACKED_CACHE).put("hot", "v");

      Json body = containerHotKeys("scope=local");

      Json nodes = body.at("nodes");
      assertThat(nodes.asJsonList()).as("nodes in %s", body).hasSize(1);
      Json node = nodes.at(0);
      assertThat(node.at("name").asString()).as("node name in %s", body).isEqualTo(manager(0).getCacheManagerInfo().getNodeName());
      assertThat(node.at("read_ops").asLong()).as("reads of every tracked cache in %s", body).isEqualTo(3);
      assertThat(node.at("write_ops").asLong()).as("writes of every tracked cache in %s", body).isEqualTo(2);
      assertThat(node.at("total_ops").asLong()).as("reads plus writes in %s", body).isEqualTo(5);

      Json caches = node.at("caches");
      assertThat(caches.has(UNTRACKED_CACHE)).as("cache without tracking listed in %s", body).isFalse();
      assertThat(caches.at(HOT_KEYS_CACHE).at("read_ops").asLong()).as("reads of %s in %s", HOT_KEYS_CACHE, body).isEqualTo(1);
      assertThat(caches.at(HOT_KEYS_CACHE).at("write_ops").asLong()).as("writes of %s in %s", HOT_KEYS_CACHE, body).isEqualTo(1);
      assertThat(caches.at(TOP_ONE_CACHE).at("read_ops").asLong()).as("reads of %s in %s", TOP_ONE_CACHE, body).isEqualTo(2);
      assertThat(caches.at(TOP_ONE_CACHE).at("write_ops").asLong()).as("writes of %s in %s", TOP_ONE_CACHE, body).isEqualTo(1);
      assertThat(caches.at(TOP_ONE_CACHE).at("total_ops").asLong()).as("total of %s in %s", TOP_ONE_CACHE, body).isEqualTo(3);
   }

   public void testContainerDefaultsToClusterScope() {
      Cache<String, String> first = cache(0, HOT_KEYS_CACHE);
      // Three accesses on the first node, one on the second.
      first.put("hot", "v");
      first.get("hot");
      first.get("hot");
      cache(1, HOT_KEYS_CACHE).get("hot");

      Json body = containerHotKeys("");

      Json cluster = body.at("cluster");
      assertThat(cluster.at("read_ops").asLong()).as("reads of every node in %s", body).isEqualTo(3);
      assertThat(cluster.at("write_ops").asLong()).as("writes of every node in %s", body).isEqualTo(1);
      assertThat(cluster.at("total_ops").asLong()).as("reads plus writes in %s", body).isEqualTo(4);
      // Node totals 3 and 1: mean 2, population standard deviation 1, so 0.5 over the maximum of sqrt(2 - 1).
      assertThat(cluster.at("imbalance_score").asDouble()).as("imbalance across nodes in %s", body).isCloseTo(0.5, within(1e-9));

      assertThat(body.at("nodes").asJsonList()).as("nodes in %s", body).hasSize(NUM_SERVERS);
      Json firstNode = nodeEntry(body, manager(0).getCacheManagerInfo().getNodeName());
      assertThat(firstNode.at("caches").at(HOT_KEYS_CACHE).at("total_ops").asLong()).as("accesses of the first node in %s", body).isEqualTo(3);
      Json secondNode = nodeEntry(body, manager(1).getCacheManagerInfo().getNodeName());
      assertThat(secondNode.at("caches").at(HOT_KEYS_CACHE).at("read_ops").asLong()).as("reads of the second node in %s", body).isEqualTo(1);
   }

   public void testKeysWithoutTextFormatAreRenderedAsHex() {
      Cache<byte[], byte[]> embedded = cache(0, BINARY_CACHE);
      // Write raw bytes, as a remote client does. The plain embedded API would marshal the byte[] before storing it.
      AdvancedCache<byte[], byte[]> cache = embedded.getAdvancedCache()
            .withMediaType(MediaType.APPLICATION_OCTET_STREAM, MediaType.APPLICATION_OCTET_STREAM);
      byte[] key = {1, 2, (byte) 0xff};
      cache.put(key, new byte[]{0});
      cache.get(key);

      Json segments = hotKeys(BINARY_CACHE, "scope=local&type=reads").at("segments");

      assertThat(segments.asJsonList()).as("segments with traffic in %s", segments).hasSize(1);
      assertTopKey(segments.at(0).at("top_keys").at("reads"), 0, "0x0102ff", 1);
   }

   public void testClusterScopeMergesBinaryKeysAcrossNodes() {
      // Raw bytes on both nodes, as remote clients send them. Each node receives its own copy of the key.
      AdvancedCache<byte[], byte[]> first = this.<byte[], byte[]>cache(0, BINARY_CACHE).getAdvancedCache()
            .withMediaType(MediaType.APPLICATION_OCTET_STREAM, MediaType.APPLICATION_OCTET_STREAM);
      AdvancedCache<byte[], byte[]> second = this.<byte[], byte[]>cache(1, BINARY_CACHE).getAdvancedCache()
            .withMediaType(MediaType.APPLICATION_OCTET_STREAM, MediaType.APPLICATION_OCTET_STREAM);
      first.put(new byte[]{1, 2, (byte) 0xff}, new byte[]{0});
      first.get(new byte[]{1, 2, (byte) 0xff});
      second.get(new byte[]{1, 2, (byte) 0xff});

      Json segments = hotKeys(BINARY_CACHE, "scope=cluster&type=reads").at("segments");

      assertThat(segments.asJsonList()).as("segments with traffic in %s", segments).hasSize(1);
      Json reads = segments.at(0).at("top_keys").at("reads");
      // The reads of both nodes add up on a single entry, instead of listing the key once per node.
      assertThat(reads.asJsonList()).as("keys listed in %s", reads).hasSize(1);
      assertTopKey(reads, 0, "0x0102ff", 2);
   }

   public void testJsonKeysAreListedAsJsonValues() {
      Cache<TestClass, String> cache = cache(0, PROTOSTREAM_CACHE);
      TestClass key = new TestClass();
      key.setName("hot");
      cache.put(key, "v");
      cache.get(key);

      Json segments = hotKeys(PROTOSTREAM_CACHE, "scope=local&type=reads").at("segments");

      assertThat(segments.asJsonList()).as("segments with traffic in %s", segments).hasSize(1);
      Json listed = segments.at(0).at("top_keys").at("reads").at(0).at("key");
      // The key is embedded as a JSON object, not as a string holding a JSON document.
      assertThat(listed.isObject()).as("key listed as a JSON object in %s", segments).isTrue();
      assertThat(listed.at("name").asString()).as("field of the key in %s", segments).isEqualTo("hot");
   }

   public void testKeyThatFailsToConvertIsListedAsHex() {
      Cache<TestClass, String> cache = cache(0, PROTOSTREAM_CACHE);
      TestClass valid = new TestClass();
      valid.setName("hot");
      cache.put(valid, "v");
      cache.get(valid);
      // Bytes that are not a protobuf message, stored as they are: converting them to JSON fails.
      AdvancedCache<byte[], byte[]> raw = cache.getAdvancedCache()
            .withMediaType(MediaType.APPLICATION_PROTOSTREAM, MediaType.APPLICATION_PROTOSTREAM);
      byte[] invalid = {(byte) 0xff, (byte) 0xff, (byte) 0xff};
      raw.put(invalid, new byte[0]);
      raw.get(invalid);

      Json body = hotKeys(PROTOSTREAM_CACHE, "scope=local&type=reads");

      List<Json> keys = new ArrayList<>();
      for (Json segment : body.at("segments").asJsonList()) {
         for (Json entry : segment.at("top_keys").at("reads").asJsonList()) {
            keys.add(entry.at("key"));
         }
      }
      assertThat(keys).as("read keys in %s", body).hasSize(2);
      // Only the key that fails falls back; the other is still converted.
      assertThat(keys).as("read keys in %s", body).contains(Json.make("0xffffff"));
      assertThat(keys).as("read keys in %s", body).anySatisfy(key -> {
         assertThat(key.isObject()).isTrue();
         assertThat(key.at("name").asString()).isEqualTo("hot");
      });
   }

   public void testResponseNamesTheMediaTypeOfTheKeys() {
      assertThat(keyContentType(HOT_KEYS_CACHE)).as("keys of a text cache").isEqualTo(MediaType.TEXT_PLAIN.toString());
      assertThat(keyContentType(BINARY_CACHE)).as("keys of a cache without text format")
            .isEqualTo(MediaType.APPLICATION_OCTET_STREAM.withEncoding("hex").toString());
   }

   public void testCacheClientReadsHotKeys() {
      Cache<String, String> first = cache(0, HOT_KEYS_CACHE);
      first.put("hot", "v");
      first.get("hot");
      first.get("hot");
      cache(1, HOT_KEYS_CACHE).get("hot");

      // The defaults: this node only, both key lists, the configured top-k.
      Json local = body(client.cache(HOT_KEYS_CACHE).hotKeys());
      assertThat(local.at("read_ops").asLong()).as("reads of the first node in %s", local).isEqualTo(2);
      assertThat(local.at("segments").at(0).at("top_keys").has("writes")).as("writes listed by default in %s", local).isTrue();

      Json cluster = body(client.cache(HOT_KEYS_CACHE).hotKeys("reads", 1, true));
      assertThat(cluster.at("read_ops").asLong()).as("reads of both nodes in %s", cluster).isEqualTo(3);
      Json topKeys = cluster.at("segments").at(0).at("top_keys");
      assertThat(topKeys.has("writes")).as("writes listed with type reads in %s", cluster).isFalse();
      assertTopKey(topKeys.at("reads"), 0, "hot", 3);
   }

   public void testCacheClientResetsHotKeys() {
      cache(0, HOT_KEYS_CACHE).put("hot", "v");

      try (RestResponse response = join(client.cache(HOT_KEYS_CACHE).hotKeysReset())) {
         assertThat(response.status()).as("reset status").isEqualTo(204);
      }

      Json local = hotKeys(HOT_KEYS_CACHE, "scope=local");
      assertThat(local.at("total_ops").asLong()).as("accesses left on the first node in %s", local).isZero();
   }

   public void testContainerClientReadsHotKeys() {
      cache(0, HOT_KEYS_CACHE).put("hot", "v");
      cache(1, HOT_KEYS_CACHE).get("hot");

      Json local = body(client.container().hotKeys(false));
      assertThat(local.at("nodes").asJsonList()).as("nodes in the local overview %s", local).hasSize(1);

      Json cluster = body(client.container().hotKeys(true));
      assertThat(cluster.at("nodes").asJsonList()).as("nodes in the cluster overview %s", cluster).hasSize(NUM_SERVERS);
      assertThat(cluster.at("cluster").at("total_ops").asLong()).as("accesses of both nodes in %s", cluster).isEqualTo(2);
   }

   public void testInvalidTopKIsRejected() {
      assertBadRequestNaming("top-k=-1", "top-k");
      assertBadRequestNaming("top-k=abc", "top-k");
   }

   public void testUnknownTypeIsRejected() {
      assertBadRequestNaming("type=sideways", "type");
   }

   /**
    * Reads a key several times through the embedded API.
    *
    * @param cache the cache to read from, on the node that must record the reads
    * @param key   the key to read
    * @param times the number of reads
    */
   private static void readTimes(Cache<String, String> cache, String key, int times) {
      for (int i = 0; i < times; i++) {
         cache.get(key);
      }
   }

   /**
    * Asserts that a hot keys request is rejected with a message that names the offending parameter.
    *
    * @param query     the query string, without the leading {@code ?}
    * @param parameter the parameter the error message must name
    */
   private void assertBadRequestNaming(String query, String parameter) {
      try (RestResponse response = join(client.raw().get(String.format("/rest/v3/caches/%s/_hotkeys?%s", HOT_KEYS_CACHE, query)))) {
         ResponseAssertion.assertThat(response).isBadRequest();
         assertThat(response.body()).as("error message for %s", query).contains(parameter);
      }
   }

   /**
    * Asserts the fields of one entry of a {@code reads} or {@code writes} key list.
    *
    * @param keys          the whole list, printed when an assertion fails
    * @param index         the position of the entry in the list
    * @param expectedKey   the key, as plain text, that the entry must have
    * @param expectedCount the count the entry must report
    */
   private static void assertTopKey(Json keys, int index, String expectedKey, long expectedCount) {
      Json entry = keys.at(index);
      assertThat(entry.at("key").asString()).as("key at position %d of %s", index, keys).isEqualTo(expectedKey);
      assertThat(entry.at("ops").asLong()).as("count of %s in %s", expectedKey, keys).isEqualTo(expectedCount);
   }

   /**
    * Asserts the fields of one entry of the {@code segments} array.
    *
    * @param segments       the whole array, printed when an assertion fails
    * @param index          the position of the entry in the array
    * @param expectedNumber the segment number the entry must have
    * @param expectedReads  the reads the entry must report
    * @param expectedWrites the writes the entry must report
    */
   private static void assertSegment(Json segments, int index, int expectedNumber, long expectedReads, long expectedWrites) {
      Json segment = segments.at(index);
      assertThat(segment.at("segment").asInteger()).as("segment number at position %d of %s", index, segments).isEqualTo(expectedNumber);
      assertThat(segment.at("read_ops").asLong()).as("reads of segment %d in %s", expectedNumber, segments).isEqualTo(expectedReads);
      assertThat(segment.at("write_ops").asLong()).as("writes of segment %d in %s", expectedNumber, segments).isEqualTo(expectedWrites);
      assertThat(segment.at("total_ops").asLong()).as("total of segment %d in %s", expectedNumber, segments).isEqualTo(expectedReads + expectedWrites);
   }

   /**
    * Computes the segment a key belongs to, from its storage form as the tracker records it.
    *
    * @param cache the cache the key is stored in
    * @param key   the key as the embedded API receives it
    * @return the segment of the key
    */
   private static int segmentOf(Cache<String, String> cache, String key) {
      Object storageKey = cache.getAdvancedCache().getKeyDataConversion().toStorage(key);
      return TestingUtil.extractComponent(cache, KeyPartitioner.class).getSegment(storageKey);
   }

   /**
    * Finds a key whose segment differs from the segments of other keys.
    *
    * @param cache  the cache the keys are stored in
    * @param others the keys whose segments must be avoided
    * @return a key in a segment that none of {@code others} belongs to
    */
   private static String keyInAnotherSegment(Cache<String, String> cache, String... others) {
      Set<Integer> taken = new HashSet<>();
      for (String other : others) {
         taken.add(segmentOf(cache, other));
      }
      for (int i = 0; ; i++) {
         String candidate = "key-" + i;
         if (!taken.contains(segmentOf(cache, candidate)))
            return candidate;
      }
   }

   /**
    * Finds another key in the same segment as a given key.
    *
    * @param cache the cache the keys are stored in
    * @param other the key whose segment must be shared
    * @return a different key in the same segment
    */
   private static String keyInSameSegment(Cache<String, String> cache, String other) {
      int otherSegment = segmentOf(cache, other);
      for (int i = 0; ; i++) {
         String candidate = "sibling-" + i;
         if (segmentOf(cache, candidate) == otherSegment)
            return candidate;
      }
   }

   /**
    * Finds a key whose primary owner is a given node.
    *
    * @param node   the index of the node that must be the primary owner
    * @param prefix the prefix of the generated keys, so that keys found for different nodes never collide
    * @return a key whose primary owner is {@code node}
    */
   private String keyPrimaryOn(int node, String prefix) {
      Cache<String, String> cache = cache(node, HOT_KEYS_CACHE);
      for (int i = 0; ; i++) {
         String candidate = prefix + i;
         Object storageKey = cache.getAdvancedCache().getKeyDataConversion().toStorage(candidate);
         if (cache.getAdvancedCache().getDistributionManager().getCacheTopology().getDistribution(storageKey).isPrimary())
            return candidate;
      }
   }

   /**
    * Finds the entry of a segment in the {@code segments} array.
    *
    * @param segments the whole array
    * @param segment  the segment number to find
    * @return the entry of that segment
    */
   private static Json segmentEntry(Json segments, int segment) {
      return segments.asJsonList().stream()
            .filter(entry -> entry.at("segment").asInteger() == segment)
            .findFirst()
            .orElseThrow(() -> new AssertionError(String.format("Segment %d not listed in %s", segment, segments)));
   }

   /**
    * Gets the hot keys of a cache from the first node and parses the response.
    *
    * @param cacheName the cache to query
    * @param query     the query string, without the leading {@code ?}
    * @return the parsed JSON body of a successful response
    */
   private Json hotKeys(String cacheName, String query) {
      try (RestResponse response = join(client.raw().get(String.format("/rest/v3/caches/%s/_hotkeys?%s", cacheName, query)))) {
         ResponseAssertion.assertThat(response).isOk();
         return Json.read(response.body());
      }
   }

   /**
    * Gets the hot keys of a cache and returns the media type the response declares for its keys.
    *
    * @param cacheName the cache to query
    * @return the value of the key content type header
    */
   private String keyContentType(String cacheName) {
      try (RestResponse response = join(client.raw().get(String.format("/rest/v3/caches/%s/_hotkeys", cacheName)))) {
         ResponseAssertion.assertThat(response).isOk();
         return response.header(ResponseHeader.KEY_CONTENT_TYPE_HEADER.getValue());
      }
   }

   /**
    * Finds the entry of a node in the {@code nodes} array of the container overview.
    *
    * @param body the whole response
    * @param name the node name to find
    * @return the entry of that node
    */
   private static Json nodeEntry(Json body, String name) {
      return body.at("nodes").asJsonList().stream()
            .filter(entry -> entry.at("name").asString().equals(name))
            .findFirst()
            .orElseThrow(() -> new AssertionError(String.format("Node %s not listed in %s", name, body)));
   }

   /**
    * Waits for a successful response and parses its body.
    *
    * @param request the request sent through the REST client
    * @return the parsed JSON body
    */
   private Json body(CompletionStage<RestResponse> request) {
      try (RestResponse response = join(request)) {
         ResponseAssertion.assertThat(response).isOk();
         return Json.read(response.body());
      }
   }

   /**
    * Gets the container hot key overview from the first node and parses the response.
    *
    * @param query the query string, without the leading {@code ?}
    * @return the parsed JSON body of a successful response
    */
   private Json containerHotKeys(String query) {
      try (RestResponse response = join(client.raw().get(String.format("/rest/v3/container/_hotkeys?%s", query)))) {
         ResponseAssertion.assertThat(response).isOk();
         return Json.read(response.body());
      }
   }
}
