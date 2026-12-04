package org.infinispan.rest.hotkeys;

import java.util.Comparator;
import java.util.List;
import java.util.Map;

import org.infinispan.commons.dataconversion.internal.Json;
import org.infinispan.commons.dataconversion.internal.JsonSerialization;

/**
 * The hot key overview of the container, as returned by {@code GET /v3/container/_hotkeys}.
 * <p>
 * Every value is a count since each tracker was last reset, never a rate.
 * </p>
 *
 * @since 16.4
 */
public final class ContainerHotKeyStats implements JsonSerialization {

   private final List<NodeContainerHotKeys> nodes;

   private ContainerHotKeyStats(List<NodeContainerHotKeys> nodes) {
      this.nodes = nodes;
   }

   /**
    * Creates the overview of the given nodes.
    *
    * @param nodes the data of each node in the scope of the request
    * @return the overview, listing the nodes by name
    */
   public static ContainerHotKeyStats of(List<NodeContainerHotKeys> nodes) {
      return new ContainerHotKeyStats(nodes.stream().sorted(Comparator.comparing(NodeContainerHotKeys::name)).toList());
   }

   @Override
   public Json toJson() {
      long reads = 0;
      long writes = 0;
      long[] nodeTotals = new long[nodes.size()];
      Json nodesJson = Json.array();
      for (int i = 0; i < nodes.size(); i++) {
         Json node = node(nodes.get(i));
         reads += node.at("read_ops").asLong();
         writes += node.at("write_ops").asLong();
         nodeTotals[i] = node.at("total_ops").asLong();
         nodesJson.add(node);
      }
      return Json.object()
            .set("cluster", ops(reads, writes).set("imbalance_score", ImbalanceScore.of(nodeTotals)))
            .set("nodes", nodesJson);
   }

   private static Json node(NodeContainerHotKeys node) {
      long reads = 0;
      long writes = 0;
      long[] cacheTotals = new long[node.caches().size()];
      Json caches = Json.object();
      int i = 0;
      for (Map.Entry<String, NodeHotKeys> entry : node.caches().entrySet()) {
         NodeHotKeys cache = entry.getValue();
         reads += cache.reads();
         writes += cache.writes();
         cacheTotals[i++] = cache.reads() + cache.writes();
         caches.set(entry.getKey(), ops(cache.reads(), cache.writes()));
      }
      return ops(reads, writes)
            .set("name", node.name())
            .set("imbalance_score", ImbalanceScore.of(cacheTotals))
            .set("caches", caches);
   }

   private static Json ops(long reads, long writes) {
      return Json.object()
            .set("total_ops", reads + writes)
            .set("read_ops", reads)
            .set("write_ops", writes);
   }
}
