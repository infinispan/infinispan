package org.infinispan.rest.hotkeys;

import static org.infinispan.commons.marshall.ProtoStreamTypeIds.HOT_KEYS_CONTAINER_NODE_DATA;

import java.util.Map;
import java.util.TreeMap;

import org.infinispan.AdvancedCache;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.protostream.annotations.ProtoFactory;
import org.infinispan.protostream.annotations.ProtoField;
import org.infinispan.protostream.annotations.ProtoTypeId;
import org.infinispan.security.actions.SecurityActions;

/**
 * The hot key totals of every tracked cache on one node.
 *
 * @since 16.4
 */
@ProtoTypeId(HOT_KEYS_CONTAINER_NODE_DATA)
public final class NodeContainerHotKeys {

   private final String name;
   private final Map<String, NodeHotKeys> caches;

   @ProtoFactory
   NodeContainerHotKeys(String name, Map<String, NodeHotKeys> caches) {
      this.name = name;
      this.caches = caches == null ? new TreeMap<>() : new TreeMap<>(caches);
   }

   /**
    * Reads the totals of every running cache that tracks hot keys on this node.
    * <p>
    * Caches that are defined but not running are skipped, so the overview never starts a cache. Caches without hot
    * key tracking are not listed.
    * </p>
    *
    * @param ecm the cache manager of this node
    * @return the totals of this node, by cache name
    */
   static NodeContainerHotKeys collect(EmbeddedCacheManager ecm) {
      Map<String, NodeHotKeys> caches = new TreeMap<>();
      for (String cacheName : ecm.getCacheNames()) {
         if (!ecm.isRunning(cacheName))
            continue;

         AdvancedCache<?, ?> cache = SecurityActions.getCache(ecm, cacheName)
               .getAdvancedCache();
         if (!DefaultHotKeys.tracker(cache).isEnabled())
            continue;

         // The same per-cache read as the cache endpoint, without key lists.
         // The overview doesn't include the actual keys.
         caches.put(cacheName, NodeHotKeys.collect(cache, false, false));
      }
      return new NodeContainerHotKeys(ecm.getCacheManagerInfo().getNodeName(), caches);
   }

   /**
    * Returns the node name.
    *
    * @return the name the node reports for itself
    */
   @ProtoField(1)
   String name() {
      return name;
   }

   /**
    * Returns the data of each tracked cache.
    *
    * @return the data by cache name, in name order; each holds totals and segment counts but no key lists
    */
   @ProtoField(2)
   Map<String, NodeHotKeys> caches() {
      return caches;
   }
}
