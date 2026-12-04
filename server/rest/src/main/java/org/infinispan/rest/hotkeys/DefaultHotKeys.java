package org.infinispan.rest.hotkeys;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;

import org.infinispan.AdvancedCache;
import org.infinispan.Cache;
import org.infinispan.commons.dataconversion.internal.JsonSerialization;
import org.infinispan.commons.util.concurrent.CompletableFutures;
import org.infinispan.distribution.DistributionManager;
import org.infinispan.encoding.DataConversion;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.remoting.transport.Address;
import org.infinispan.rest.framework.RestRequest;
import org.infinispan.rest.logging.Log;
import org.infinispan.security.actions.SecurityActions;
import org.infinispan.stats.HotKeyTracker;
import org.infinispan.util.function.SerializableFunction;

/**
 * The {@link HotKeys} of a container: reads the trackers of this node or of every member and presents the result.
 *
 * @since 16.4
 */
final class DefaultHotKeys implements HotKeys {

   private final EmbeddedCacheManager ecm;
   private final Executor executor;

   DefaultHotKeys(EmbeddedCacheManager ecm, Executor executor) {
      this.ecm = ecm;
      this.executor = executor;
   }

   @Override
   public CompletionStage<JsonSerialization> cache(AdvancedCache<?, ?> cache, DataConversion keyConversion, RestRequest request) {
      requireTracking(cache);
      HotKeysType type = HotKeysType.fromParameter(request.getParameter("type"));
      int topK = topK(request, SecurityActions.getCacheConfiguration(cache).statistics().hotKeys().topK());
      HotKeysScope scope = HotKeysScope.fromParameter(request.getParameter("scope"), HotKeysScope.LOCAL);
      HotKeyRenderer renderer = new HotKeyRenderer(cache.getName(), keyConversion);

      CompletionStage<NodeHotKeys> data = switch (scope) {
         case LOCAL -> CompletableFuture.supplyAsync(() -> NodeHotKeys.collect(cache, type.includeReads(), type.includeWrites()), executor);
         case CLUSTER -> cluster(cache, type.includeReads(), type.includeWrites());
      };
      return data.thenApplyAsync(d -> HotKeysStats.of(cache, d, renderer, type, topK), executor);
   }

   @Override
   public CompletionStage<Void> reset(AdvancedCache<?, ?> cache) {
      HotKeyTracker tracker = requireTracking(cache);
      return CompletableFuture.runAsync(tracker::reset, executor);
   }

   @Override
   public CompletionStage<JsonSerialization> container(RestRequest request) {
      HotKeysScope scope = HotKeysScope.fromParameter(request.getParameter("scope"), HotKeysScope.CLUSTER);
      // A container without transport has only this node, whatever the scope is.
      List<Address> members = ecm.getMembers();
      CompletionStage<List<NodeContainerHotKeys>> nodes = scope == HotKeysScope.LOCAL || members == null
            ? CompletableFuture.supplyAsync(() -> List.of(NodeContainerHotKeys.collect(ecm)), executor)
            : requestMembers(members, NodeContainerHotKeys::collect);
      return nodes.thenApply(ContainerHotKeyStats::of);
   }

   private CompletionStage<NodeHotKeys> cluster(AdvancedCache<?, ?> cache, boolean includeReads, boolean includeWrites) {
      DistributionManager dm = SecurityActions.getDistributionManager(cache);
      if (dm == null)
         return CompletableFuture.supplyAsync(() -> NodeHotKeys.collect(cache, includeReads, includeWrites), executor);

      // The lambda captures only the cache name and booleans, no need for custom marshallers.
      String cacheName = cache.getName();
      List<Address> members = dm.getCacheTopology().getMembers();
      return requestMembers(members, ecm -> {
         Cache<?, ?> c = SecurityActions.getCache(ecm, cacheName);
         return NodeHotKeys.collect(c.getAdvancedCache(), includeReads, includeWrites);
      })
            .thenCompose(l -> requestMembers(members, new HotKeyCountTask(cacheName, NodeHotKeys.merge(l))))
            .thenApply(NodeHotKeys::merge);
   }

   /**
    * Runs a function on the given members and collects their answers.
    *
    * @param members the members to ask
    * @param sf      the function each member runs with its cache manager
    * @return a stage completed with one answer per member, in no particular order
    */
   private <T> CompletionStage<List<T>> requestMembers(List<Address> members, SerializableFunction<EmbeddedCacheManager, T> sf) {
      Map<Address, T> responses = new ConcurrentHashMap<>();
      return SecurityActions.getClusterExecutor(ecm)
            .filterTargets(members)
            .submitConsumer(sf, (address, res, t) -> {
               if (t != null)
                  throw CompletableFutures.asCompletionException(t);
               responses.put(address, res);
            })
            .thenApply(ignore -> List.copyOf(responses.values()));
   }

   static HotKeyTracker tracker(AdvancedCache<?, ?> cache) {
      return SecurityActions.getCacheComponentRegistry(cache)
            .getComponent(HotKeyTracker.class);
   }

   /**
    * Finds the tracker of a cache.
    *
    * @param cache the cache
    * @return the tracker, which records accesses
    * @throws java.util.NoSuchElementException if the cache does not track hot keys
    */
   private static HotKeyTracker requireTracking(AdvancedCache<?, ?> cache) {
      HotKeyTracker tracker = tracker(cache);
      if (!tracker.isEnabled())
         throw Log.REST.hotKeysNotEnabled(cache.getName());
      return tracker;
   }

   /**
    * Reads the {@code top-k} query parameter of a hot keys request.
    *
    * @param request        the REST request
    * @param configuredTopK the top-k of the cache's hot key configuration
    * @return the configured top-k when the parameter is absent, otherwise the requested value capped at the configured
    *         top-k, since the tracker never holds more keys
    * @throws IllegalArgumentException if the value is not a number or is negative
    */
   private static int topK(RestRequest request, int configuredTopK) {
      String value = request.getParameter("top-k");
      if (value == null)
         return configuredTopK;

      int requested;
      try {
         requested = Integer.parseInt(value);
      } catch (NumberFormatException ignore) {
         throw Log.REST.illegalArgument("top-k", value);
      }

      if (requested < 0)
         throw Log.REST.illegalArgument("top-k", value);
      return Math.min(requested, configuredTopK);
   }
}
