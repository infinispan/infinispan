package org.infinispan.rest.hotkeys;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.infinispan.AdvancedCache;
import org.infinispan.commons.dataconversion.internal.Json;
import org.infinispan.commons.dataconversion.internal.JsonSerialization;
import org.infinispan.distribution.DistributionManager;
import org.infinispan.distribution.LocalizedCacheTopology;
import org.infinispan.distribution.ch.KeyPartitioner;
import org.infinispan.security.actions.SecurityActions;

/**
 * The hot key data of one cache, as returned by {@code GET /v3/caches/{cacheName}/_hotkeys}.
 * <p>
 * Every value is a count since the tracker was last reset, never a rate. Callers that want operations per second
 * compute them from two readings.
 * </p>
 *
 * @since 16.4
 */
final class HotKeysStats implements JsonSerialization {

   // Hottest segment first.
   // Ties on hotness are ordered by segment.
   private static final Comparator<SegmentOps> HOTTEST_FIRST =
         Comparator.comparingLong(SegmentOps::total).reversed()
               .thenComparing(SegmentOps::segment);

   private final String cacheName;
   private final long reads;
   private final long writes;
   private final double imbalanceScore;
   private final List<SegmentOps> segments;

   private HotKeysStats(String cacheName, long reads, long writes, double imbalanceScore, List<SegmentOps> segments) {
      this.cacheName = cacheName;
      this.reads = reads;
      this.writes = writes;
      this.imbalanceScore = imbalanceScore;
      this.segments = segments;
   }

   /**
    * Builds the response for a cache from the hot key data of one node or of several nodes summed.
    * <p>
    * Each segment lists the top keys that belong to it, hottest first. A top key whose segment has no recorded access
    * is not listed; that happens only for keys recorded with an invalid segment.
    * </p>
    *
    * @param cache    the cache the data belongs to, on the node that answers the request
    * @param data     the data to present
    * @param renderer turns the stored keys into the text of the response
    * @param type     which key lists to include; counts are always included
    * @param topK     the most keys to list per type across the whole cache
    * @return the response, listing the segments that had at least one access, hottest first, with the imbalance across
    *         all segments
    */
   public static HotKeysStats of(AdvancedCache<?, ?> cache, NodeHotKeys data, HotKeyRenderer renderer, HotKeysType type, int topK) {
      int numSegments = SecurityActions.getCacheConfiguration(cache).clustering().hash().numSegments();
      KeyPartitioner partitioner = SecurityActions.getCacheComponentRegistry(cache)
            .getComponent(KeyPartitioner.class);
      DistributionManager dm = SecurityActions.getDistributionManager(cache);
      LocalizedCacheTopology topology = dm == null ? null : dm.getCacheTopology();

      Map<Integer, List<TopKey>> readsBySegment = type.includeReads()
            ? bySegment(ranked(data.topReadCounts(), topK), partitioner, renderer)
            : null;
      Map<Integer, List<TopKey>> writesBySegment = type.includeWrites()
            ? bySegment(ranked(data.topWriteCounts(), topK), partitioner, renderer)
            : null;

      long[] segmentTotals = new long[numSegments];
      List<SegmentOps> segments = new ArrayList<>();
      for (int segment = 0; segment < numSegments; segment++) {
         SegmentOps ops = new SegmentOps(segment, primaryOwner(topology, segment), data.segmentReads()[segment],
               data.segmentWrites()[segment], keysOf(readsBySegment, segment), keysOf(writesBySegment, segment));
         segmentTotals[segment] = ops.total();
         if (ops.total() > 0)
            segments.add(ops);
      }
      segments.sort(HOTTEST_FIRST);
      return new HotKeysStats(cache.getName(), data.reads(), data.writes(), ImbalanceScore.of(segmentTotals), segments);
   }

   /**
    * Ranks keys by count and keeps the hottest ones.
    *
    * @param counts the keys in storage form with their counts
    * @param topK   the most keys to keep
    * @return at most {@code topK} keys, hottest first
    */
   private static List<Map.Entry<Object, Long>> ranked(Map<Object, Long> counts, int topK) {
      return counts.entrySet().stream()
            .sorted(Map.Entry.<Object, Long>comparingByValue().reversed())
            .limit(topK)
            .toList();
   }

   /**
    * Returns the keys of one segment.
    *
    * @param segmented the keys grouped by segment, or {@code null} when the list is excluded from the response
    * @param segment   the segment
    * @return the keys of the segment, an empty list when it has none, or {@code null} when the list is excluded
    */
   private static List<TopKey> keysOf(Map<Integer, List<TopKey>> segmented, int segment) {
      // There's a difference between not including part of the count, and a segment with 0 hits.
      return segmented == null ? null : segmented.getOrDefault(segment, List.of());
   }

   /**
    * Names the primary owner of a segment.
    *
    * @param topology the current topology of the cache, or {@code null} for local caches
    * @param segment  the segment
    * @return the node name of the primary owner, or {@code null} for local caches, which have no owners
    */
   private static String primaryOwner(LocalizedCacheTopology topology, int segment) {
      if (topology == null)
         return null;

      // A member's address prints as its logical name, the node name every node reports for itself.
      return String.valueOf(topology.getSegmentDistribution(segment).primary());
   }

   /**
    * Groups ranked keys by the segment they belong to.
    *
    * @param keys        the keys in storage form with their counts, hottest first
    * @param partitioner the key partitioner of the cache
    * @param renderer    turns the stored keys into the text of the response
    * @return the rendered keys of each segment, keeping the order of {@code keys}
    */
   private static Map<Integer, List<TopKey>> bySegment(List<Map.Entry<Object, Long>> keys,
                                                       KeyPartitioner partitioner, HotKeyRenderer renderer) {
      Map<Integer, List<TopKey>> segmented = new HashMap<>();
      for (Map.Entry<Object, Long> entry : keys) {
         segmented.computeIfAbsent(partitioner.getSegment(entry.getKey()), ignore -> new ArrayList<>())
               .add(new TopKey(renderer.render(entry.getKey()), entry.getValue()));
      }
      return segmented;
   }

   @Override
   public Json toJson() {
      return Json.object()
            .set("cache", cacheName)
            .set("total_ops", reads + writes)
            .set("read_ops", reads)
            .set("write_ops", writes)
            .set("imbalance_score", imbalanceScore)
            .set("segments", segments);
   }

   /**
    * The accesses that one segment of the cache received.
    *
    * @param segment the segment number
    * @param owner   the node name of the segment's primary owner, or {@code null} for local caches
    * @param reads   the reads recorded for the segment
    * @param writes  the writes recorded for the segment
    */
   private record SegmentOps(
         int segment,
         String owner,
         long reads,
         long writes,
         List<TopKey> topReads,
         List<TopKey> topWrites
         ) implements JsonSerialization {

      /**
       * Returns the accesses of the segment.
       *
       * @return reads plus writes
       */
      public long total() {
         return reads + writes;
      }

      @Override
      public Json toJson() {
         Json topKeys = Json.object();
         if (topReads != null)
            topKeys.set("reads", topReads);
         if (topWrites != null)
            topKeys.set("writes", topWrites);

         Json json = Json.object()
               .set("segment", segment)
               .set("total_ops", total())
               .set("read_ops", reads)
               .set("write_ops", writes);

         if (owner != null)
            json.set("owner", owner);

         json.set("top_keys", topKeys);
         return json;
      }
   }

   /**
    * One ranked key of a segment.
    *
    * @param key the key, rendered as text
    * @param ops the tracker's estimate of the key's accesses; it ranks keys and is not on the same scale as the totals
    */
   private record TopKey(Json key, long ops) implements JsonSerialization {

      @Override
      public Json toJson() {
         return Json.object()
               .set("key", key)
               .set("ops", ops);
      }
   }
}
