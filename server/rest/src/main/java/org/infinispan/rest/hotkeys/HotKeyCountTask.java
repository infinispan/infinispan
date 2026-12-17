package org.infinispan.rest.hotkeys;

import static org.infinispan.commons.marshall.ProtoStreamTypeIds.HOT_KEYS_COUNT_TASK;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import org.infinispan.Cache;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.marshall.protostream.impl.MarshallableCollection;
import org.infinispan.protostream.annotations.ProtoFactory;
import org.infinispan.protostream.annotations.ProtoField;
import org.infinispan.protostream.annotations.ProtoTypeId;
import org.infinispan.security.actions.SecurityActions;
import org.infinispan.util.function.SerializableFunction;

/**
 * Asks a node for its hot key data of a cache, counting a given set of candidate keys.
 * <p>
 * This is the second round of the cluster-wide merge. The candidates are the union of every node's top keys, and each
 * node counts all of them, including those below its own top-k.
 * </p>
 *
 * @since 16.4
 */
@ProtoTypeId(HOT_KEYS_COUNT_TASK)
public final class HotKeyCountTask implements SerializableFunction<EmbeddedCacheManager, NodeHotKeys> {

   private final String cacheName;
   private final List<Object> readKeys;
   private final List<Object> writeKeys;

   HotKeyCountTask(String cacheName, NodeHotKeys candidates) {
      this(cacheName, keysOf(candidates.topReadCounts()), keysOf(candidates.topWriteCounts()));
   }

   private HotKeyCountTask(String cacheName, List<Object> readKeys, List<Object> writeKeys) {
      this.cacheName = cacheName;
      this.readKeys = readKeys;
      this.writeKeys = writeKeys;
   }

   @ProtoFactory
   static HotKeyCountTask protoFactory(String cacheName, MarshallableCollection<Object> readKeys,
                                       MarshallableCollection<Object> writeKeys) {
      return new HotKeyCountTask(cacheName, toList(MarshallableCollection.unwrap(readKeys)),
            toList(MarshallableCollection.unwrap(writeKeys)));
   }

   @ProtoField(1)
   String cacheName() {
      return cacheName;
   }

   @ProtoField(2)
   MarshallableCollection<Object> readKeys() {
      return MarshallableCollection.create(readKeys);
   }

   @ProtoField(3)
   MarshallableCollection<Object> writeKeys() {
      return MarshallableCollection.create(writeKeys);
   }

   @Override
   public NodeHotKeys apply(EmbeddedCacheManager ecm) {
      Cache<?, ?> cache = SecurityActions.getCache(ecm, cacheName);
      return NodeHotKeys.count(cache.getAdvancedCache(), readKeys, writeKeys);
   }

   private static List<Object> keysOf(Map<Object, Long> counts) {
      return counts == null ? null : new ArrayList<>(counts.keySet());
   }

   private static List<Object> toList(Collection<Object> keys) {
      return keys == null ? null : new ArrayList<>(keys);
   }
}
