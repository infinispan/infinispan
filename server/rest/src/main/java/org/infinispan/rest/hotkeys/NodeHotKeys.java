package org.infinispan.rest.hotkeys;

import static org.infinispan.commons.marshall.ProtoStreamTypeIds.HOT_KEYS_NODE_DATA;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.infinispan.AdvancedCache;
import org.infinispan.commons.stat.HeavyKeeper;
import org.infinispan.marshall.protostream.impl.MarshallableMap;
import org.infinispan.protostream.annotations.ProtoFactory;
import org.infinispan.protostream.annotations.ProtoField;
import org.infinispan.protostream.annotations.ProtoTypeId;
import org.infinispan.security.actions.SecurityActions;
import org.infinispan.stats.HotKeyTracker;

/**
 * The raw hot key data of one cache, as recorded by one node or summed over several nodes.
 * <p>
 * Keys are kept in the form the cache stores them, so that the data of several nodes can be summed key by key and
 * rendered once, on the node that answers the request. Every value is a count since the tracker was last reset.
 * </p>
 *
 * @since 16.4
 */
@ProtoTypeId(HOT_KEYS_NODE_DATA)
public final class NodeHotKeys {

   private final long reads;
   private final long writes;
   private final long[] segmentReads;
   private final long[] segmentWrites;
   private final Map<Object, Long> topReads;
   private final Map<Object, Long> topWrites;

   private NodeHotKeys(long reads, long writes, long[] segmentReads, long[] segmentWrites, Map<Object, Long> topReads,
                      Map<Object, Long> topWrites) {
      this.reads = reads;
      this.writes = writes;
      this.segmentReads = segmentReads;
      this.segmentWrites = segmentWrites;
      this.topReads = topReads;
      this.topWrites = topWrites;
   }

   @ProtoFactory
   static NodeHotKeys factory(long reads, long writes, long[] segmentReads, long[] segmentWrites,
                              MarshallableMap<Object, Long> topReads, MarshallableMap<Object, Long> topWrites) {
      return new NodeHotKeys(reads, writes, segmentReads, segmentWrites,
            MarshallableMap.unwrap(topReads), MarshallableMap.unwrap(topWrites));
   }

   /**
    * Reads the hot key data that this node recorded for a cache.
    *
    * @param cache         the cache whose data to read
    * @param includeReads  whether to read the most read keys
    * @param includeWrites whether to read the most written keys
    * @return the data of this node, listing at most the configured top-k keys per type; an excluded key list is
    *         {@code null}
    */
   static NodeHotKeys collect(AdvancedCache<?, ?> cache, boolean includeReads, boolean includeWrites) {
      HotKeyTracker tracker = DefaultHotKeys.tracker(cache);
      int topK = SecurityActions.getCacheConfiguration(cache).statistics().hotKeys().topK();
      return of(cache, tracker,
            includeReads ? counts(tracker.getTopReads(topK)) : null,
            includeWrites ? counts(tracker.getTopWrites(topK)) : null);
   }

   /**
    * Sums the data of several nodes: totals, segment counts and the counts of every listed key.
    * <p>
    * Each key is summed over the nodes whose data holds it. Data read with {@link #collect} holds only each node's own
    * top keys, so a key below some node's top-k is undercounted there; data read with {@link #count} holds every
    * candidate on every node, so its sum is the key's count across the cluster.
    * </p>
    *
    * @param nodes the data of each node, all for the same cache, collected with the same key lists, and with at least
    *              one element
    * @return the summed data
    */
   static NodeHotKeys merge(Collection<NodeHotKeys> nodes) {
      NodeHotKeys any = nodes.iterator().next();
      long reads = 0;
      long writes = 0;
      long[] segmentReads = new long[any.segmentReads.length];
      long[] segmentWrites = new long[any.segmentWrites.length];
      Map<Object, Long> topReads = any.topReads == null ? null : new HashMap<>();
      Map<Object, Long> topWrites = any.topWrites == null ? null : new HashMap<>();
      for (NodeHotKeys node : nodes) {
         reads += node.reads;
         writes += node.writes;
         for (int segment = 0; segment < segmentReads.length; segment++) {
            segmentReads[segment] += node.segmentReads[segment];
            segmentWrites[segment] += node.segmentWrites[segment];
         }

         if (topReads != null)
            node.topReads.forEach((k, c) -> topReads.merge(k, c, Long::sum));

         if (topWrites != null)
            node.topWrites.forEach((k, c) -> topWrites.merge(k, c, Long::sum));
      }
      return new NodeHotKeys(reads, writes, segmentReads, segmentWrites, topReads, topWrites);
   }

   /**
    * Reads the hot key data that this node recorded for a cache, counting the given keys instead of listing the
    * node's own top keys.
    * <p>
    * Every given key is counted, whether this node ranks it among its top keys, so that summing the data of every node
    * gives each key its count across the cluster.
    * </p>
    *
    * @param cache     the cache whose data to read
    * @param readKeys  the keys whose reads to count, in storage form, or {@code null} to exclude reads
    * @param writeKeys the keys whose writes to count, in storage form, or {@code null} to exclude writes
    * @return the data of this node with one entry per given key; an excluded key list is {@code null}
    */
   static NodeHotKeys count(AdvancedCache<?, ?> cache, List<Object> readKeys, List<Object> writeKeys) {
      HotKeyTracker tracker = DefaultHotKeys.tracker(cache);
      return of(cache, tracker,
            readKeys == null ? null : counts(readKeys, tracker.readCounts(readKeys)),
            writeKeys == null ? null : counts(writeKeys, tracker.writeCounts(writeKeys)));
   }

   /**
    * Reads the totals and segment counts of a tracker and pairs them with key counts already read.
    *
    * @param cache     the cache the tracker belongs to
    * @param tracker   the tracker to read
    * @param topReads  the read keys with their counts, or {@code null} when excluded
    * @param topWrites the written keys with their counts, or {@code null} when excluded
    * @return the data of this node
    */
   private static NodeHotKeys of(AdvancedCache<?, ?> cache, HotKeyTracker tracker, Map<Object, Long> topReads, Map<Object, Long> topWrites) {
      int numSegments = SecurityActions.getCacheConfiguration(cache).clustering().hash().numSegments();
      long[] segmentReads = new long[numSegments];
      long[] segmentWrites = new long[numSegments];
      for (int segment = 0; segment < numSegments; segment++) {
         segmentReads[segment] = tracker.segmentReads(segment);
         segmentWrites[segment] = tracker.segmentWrites(segment);
      }
      return new NodeHotKeys(tracker.totalReads(), tracker.totalWrites(), segmentReads, segmentWrites, topReads, topWrites);
   }

   private static Map<Object, Long> counts(Iterable<HeavyKeeper.KeyFrequency<Object>> keys) {
      Map<Object, Long> counts = new HashMap<>();
      for (HeavyKeeper.KeyFrequency<Object> frequency : keys) {
         counts.put(frequency.key(), frequency.count());
      }
      return counts;
   }

   private static Map<Object, Long> counts(List<Object> keys, long[] counts) {
      Map<Object, Long> byKey = new HashMap<>();
      // Counts and keys follow the same order.
      for (int i = 0; i < counts.length; i++) {
         byKey.put(keys.get(i), counts[i]);
      }
      return byKey;
   }

   /**
    * Returns the reads recorded since the last reset.
    *
    * @return the total read count
    */
   @ProtoField(value = 1, defaultValue = "0")
   long reads() {
      return reads;
   }

   /**
    * Returns the writes recorded since the last reset.
    *
    * @return the total write count
    */
   @ProtoField(value = 2, defaultValue = "0")
   long writes() {
      return writes;
   }

   /**
    * Returns the reads recorded for every segment, indexed by segment.
    *
    * @return one read count per segment of the cache
    */
   @ProtoField(3)
   long[] segmentReads() {
      return segmentReads;
   }

   /**
    * Returns the writes recorded for every segment, indexed by segment.
    *
    * @return one write count per segment of the cache
    */
   @ProtoField(4)
   long[] segmentWrites() {
      return segmentWrites;
   }

   @ProtoField(5)
   MarshallableMap<Object, Long> topReads() {
      return MarshallableMap.create(topReads);
   }

   @ProtoField(6)
   MarshallableMap<Object, Long> topWrites() {
      return MarshallableMap.create(topWrites);
   }

   /**
    * Returns the most read keys and their estimated counts.
    *
    * @return the keys in storage form with their counts, or {@code null} when the reads were not collected
    */
   Map<Object, Long> topReadCounts() {
      return topReads;
   }

   /**
    * Returns the most written keys and their estimated counts.
    *
    * @return the keys in storage form with their counts, or {@code null} when the writes were not collected
    */
   Map<Object, Long> topWriteCounts() {
      return topWrites;
   }
}
