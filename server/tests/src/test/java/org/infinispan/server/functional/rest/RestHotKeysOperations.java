package org.infinispan.server.functional.rest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.infinispan.client.rest.RestResponse.NO_CONTENT;
import static org.infinispan.client.rest.RestResponse.OK;
import static org.infinispan.commons.dataconversion.MediaType.TEXT_PLAIN_TYPE;
import static org.infinispan.server.test.core.Common.assertStatus;

import java.util.concurrent.CompletionStage;

import org.infinispan.client.rest.RestCacheClient;
import org.infinispan.client.rest.RestClient;
import org.infinispan.client.rest.RestResponse;
import org.infinispan.commons.dataconversion.internal.Json;
import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.server.functional.ClusteredIT;
import org.infinispan.server.test.api.TestClientDriver;
import org.infinispan.server.test.jupiter.InfinispanServer;
import org.junit.jupiter.api.Test;

/**
 * Tests the hot key methods of the REST client against a cluster of servers.
 * <p>
 * Every request that reads or resets the data of a single node goes through a client bound to that node, since the
 * default client spreads its requests over every server.
 * </p>
 *
 * @since 16.4
 */
public class RestHotKeysOperations {

   @InfinispanServer(ClusteredIT.class)
   public static TestClientDriver SERVERS;

   @Test
   public void testCacheHotKeys() {
      RestCacheClient cache = createTrackedCache().cache(SERVERS.getMethodName());
      assertStatus(NO_CONTENT, cache.put("hot", "v"));
      for (int i = 0; i < 3; i++) {
         assertStatus(OK, cache.get("hot"));
      }

      // Cluster scope, so the answer does not depend on which server received each request.
      Json body = body(cache.hotKeys("reads", 1, true));

      assertThat(body.at("read_ops").asLong()).as("reads of every server in %s", body).isGreaterThanOrEqualTo(3);
      Json topKeys = body.at("segments").at(0).at("top_keys");
      assertThat(topKeys.has("writes")).as("writes listed with type reads in %s", body).isFalse();
      assertThat(topKeys.at("reads").at(0).at("key").asString()).as("most read key in %s", body).isEqualTo("hot");
   }

   @Test
   public void testCacheHotKeysReset() {
      createTrackedCache();
      RestCacheClient first = SERVERS.rest().get(0).cache(SERVERS.getMethodName());
      assertStatus(NO_CONTENT, first.put("hot", "v"));
      assertThat(body(first.hotKeys()).at("total_ops").asLong()).as("accesses of the first server before the reset").isPositive();

      assertStatus(NO_CONTENT, first.hotKeysReset());

      assertThat(body(first.hotKeys()).at("total_ops").asLong()).as("accesses of the first server after the reset").isZero();
   }

   @Test
   public void testContainerHotKeys() {
      createTrackedCache();
      String cacheName = SERVERS.getMethodName();
      RestClient first = SERVERS.rest().get(0);
      assertStatus(NO_CONTENT, first.cache(cacheName).put("hot", "v"));
      assertStatus(OK, SERVERS.rest().get(1).cache(cacheName).get("hot"));

      Json local = body(first.container().hotKeys(false));
      assertThat(local.at("nodes").asJsonList()).as("nodes in the local overview %s", local).hasSize(1);
      assertThat(local.at("nodes").at(0).at("caches").has(cacheName)).as("cache listed in %s", local).isTrue();

      Json cluster = body(first.container().hotKeys(true));
      assertThat(cluster.at("nodes").asJsonList()).as("nodes in the cluster overview %s", cluster).hasSize(2);
      for (Json node : cluster.at("nodes").asJsonList()) {
         assertThat(node.at("caches").at(cacheName).at("total_ops").asLong()).as("accesses of %s in %s", cacheName, cluster).isPositive();
      }
   }

   /**
    * Creates the cache of the calling test with hot key tracking enabled.
    *
    * @return a client spread over every server
    */
   private static RestClient createTrackedCache() {
      ConfigurationBuilder builder = new ConfigurationBuilder();
      builder.clustering().cacheMode(CacheMode.DIST_SYNC);
      // Plain text keys, so the response lists them as written.
      builder.encoding().mediaType(TEXT_PLAIN_TYPE);
      builder.statistics().enable().hotKeys().enabled(true);
      return SERVERS.rest().withServerConfiguration(builder).create();
   }

   /**
    * Waits for a successful response and parses its body.
    *
    * @param request the request sent through the REST client
    * @return the parsed JSON body
    */
   private static Json body(CompletionStage<RestResponse> request) {
      return Json.read(assertStatus(OK, request));
   }
}
