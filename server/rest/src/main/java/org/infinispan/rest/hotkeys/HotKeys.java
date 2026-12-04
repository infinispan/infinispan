package org.infinispan.rest.hotkeys;

import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;

import org.infinispan.AdvancedCache;
import org.infinispan.commons.dataconversion.internal.JsonSerialization;
import org.infinispan.encoding.DataConversion;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.rest.framework.RestRequest;

/**
 * Reads and resets the hot key data of the caches of a container, as the REST hot key endpoints present it.
 * <p>
 * Every value is a count since the tracker was last reset, never a rate. The cluster views combine the data of every
 * member. A key whose accesses are spread over several members is reported with the accesses from all of them.
 * </p>
 *
 * @since 16.4
 * @author José Bolina
 */
public interface HotKeys {

   /**
    * Creates the hot key access of a container.
    *
    * @param ecm      the cache manager of this node
    * @param executor runs the work that reads the trackers, off the calling thread
    * @return the hot key access
    */
   static HotKeys create(EmbeddedCacheManager ecm, Executor executor) {
      return new DefaultHotKeys(ecm, executor);
   }

   /**
    * Reads the hot keys of a cache.
    * <p>
    * The request parameters choose the data: {@code scope} is {@code local} (default) or {@code cluster}, {@code type}
    * is {@code reads}, {@code writes} or {@code all} (default), and {@code top-k} is the most keys to list per type, at
    * most and by default the configured top-k. The caller authorizes access to the keys before calling.
    * </p>
    *
    * @param cache         the cache, already authorized for the caller
    * @param keyConversion converts the stored keys to the media type of the response
    * @param request       the request whose parameters choose the data
    * @return a stage completed with the hot keys, segment counts and imbalance score of the cache
    * @throws java.util.NoSuchElementException if the cache does not track hot keys
    * @throws IllegalArgumentException          if a parameter has an invalid value
    */
   CompletionStage<JsonSerialization> cache(AdvancedCache<?, ?> cache, DataConversion keyConversion, RestRequest request);

   /**
    * Resets the hot key tracking of a cache on this node, leaving the other statistics and the other nodes as they are.
    *
    * @param cache the cache to reset
    * @return a stage completed once the data is reset
    * @throws java.util.NoSuchElementException if the cache does not track hot keys
    */
   CompletionStage<Void> reset(AdvancedCache<?, ?> cache);

   /**
    * Reads the access counts of every cache that tracks hot keys, per node.
    * <p>
    * The {@code scope} request parameter is {@code cluster} (default) for every member or {@code local} for this node.
    * </p>
    *
    * @param request the request whose parameters choose the data
    * @return a stage completed with the counts per node and per cache, with imbalance scores
    * @throws IllegalArgumentException if the scope is invalid
    */
   CompletionStage<JsonSerialization> container(RestRequest request);
}
