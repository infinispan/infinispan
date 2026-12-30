package org.infinispan.rest.resources;

import static org.infinispan.client.rest.configuration.Protocol.HTTP_11;
import static org.infinispan.client.rest.configuration.Protocol.HTTP_20;
import static org.infinispan.commons.dataconversion.MediaType.APPLICATION_JSON;
import static org.infinispan.commons.dataconversion.MediaType.APPLICATION_OBJECT_TYPE;
import static org.infinispan.commons.dataconversion.MediaType.APPLICATION_XML_TYPE;
import static org.infinispan.commons.dataconversion.MediaType.TEXT_PLAIN_TYPE;
import static org.infinispan.commons.internal.InternalCacheNames.PROTOBUF_METADATA_CACHE_NAME;
import static org.infinispan.commons.internal.InternalCacheNames.SCRIPT_CACHE_NAME;
import static org.infinispan.configuration.cache.CacheMode.DIST_SYNC;
import static org.infinispan.configuration.cache.CacheMode.LOCAL;
import static org.infinispan.partitionhandling.PartitionHandling.DENY_READ_WRITES;
import static org.infinispan.rest.assertion.ResponseAssertion.assertThat;
import static org.infinispan.testing.Testing.tmpDirectory;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.assertj.core.api.Assertions;
import org.infinispan.client.rest.RestEntity;
import org.infinispan.client.rest.RestHeaders;
import org.infinispan.client.rest.RestResponse;
import org.infinispan.commons.CacheConfigurationException;
import org.infinispan.commons.configuration.io.ConfigurationWriter;
import org.infinispan.commons.dataconversion.MediaType;
import org.infinispan.commons.dataconversion.internal.Json;
import org.infinispan.commons.io.StringBuilderWriter;
import org.infinispan.commons.time.ControlledTimeService;
import org.infinispan.commons.time.TimeService;
import org.infinispan.commons.util.Util;
import org.infinispan.configuration.cache.Configuration;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.configuration.cache.StorageType;
import org.infinispan.configuration.global.GlobalConfiguration;
import org.infinispan.configuration.global.GlobalConfigurationBuilder;
import org.infinispan.configuration.parsing.ConfigurationBuilderHolder;
import org.infinispan.configuration.parsing.ParserRegistry;
import org.infinispan.eviction.EvictionStrategy;
import org.infinispan.globalstate.ConfigurationStorage;
import org.infinispan.health.HealthStatus;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.notifications.cachemanagerlistener.CacheManagerNotifier;
import org.infinispan.notifications.impl.AbstractListenerImpl;
import org.infinispan.rest.assertion.ResponseAssertion;
import org.infinispan.security.Security;
import org.infinispan.test.TestingUtil;
import org.infinispan.topology.LocalTopologyManager;
import org.infinispan.util.KeyValuePair;
import org.infinispan.util.logging.events.EventLoggerNotifier;
import org.testng.annotations.Test;

@Test(groups = "functional", testName = "rest.ContainerResourceTest")
public class ContainerResourceTest extends AbstractRestResourceTest {
   private final String PERSISTENT_LOCATION = tmpDirectory(this.getClass().getName());
   private static final String CACHE_1 = "cache1";
   private static final String CACHE_2 = "cache2";
   private static final String CACHE_3= "cache3";
   private static final String DEFAULT_CACHE = "defaultcache";
   private static final String INVALID_CACHE = "invalid";
   public static final String TEMPLATE_CONFIG = "template";

   private Configuration cache2Config;
   private Configuration templateConfig;
   private ControlledTimeService timeService;

   @Override
   public Object[] factory() {
      return new Object[]{
            new ContainerResourceTest().withSecurity(true).protocol(HTTP_11).browser(false),
            new ContainerResourceTest().withSecurity(true).protocol(HTTP_11).browser(true),
            new ContainerResourceTest().withSecurity(false).protocol(HTTP_11).browser(false),
            new ContainerResourceTest().withSecurity(false).protocol(HTTP_11).browser(true),
            new ContainerResourceTest().withSecurity(true).protocol(HTTP_20).browser(false),
            new ContainerResourceTest().withSecurity(true).protocol(HTTP_20).browser(true),
            new ContainerResourceTest().withSecurity(false).protocol(HTTP_20).browser(false),
            new ContainerResourceTest().withSecurity(false).protocol(HTTP_20).browser(true),
      };
   }

   private static final String COUNT_CONTAINER = "count-pool";
   private static final String SIZE_CONTAINER = "size-pool";

   @Override
   protected GlobalConfigurationBuilder getGlobalConfigForNode(int id) {
      GlobalConfigurationBuilder config = super.getGlobalConfigForNode(id);
      config.globalState().enable()
            .configurationStorage(ConfigurationStorage.OVERLAY)
            .persistentLocation(Paths.get(PERSISTENT_LOCATION, Integer.toString(id)).toString())
            .metrics().accurateSize(true);
      config.containerMemoryConfiguration(COUNT_CONTAINER).maxCount(100);
      config.containerMemoryConfiguration(SIZE_CONTAINER).maxSize("1MB");
      return config;
   }

   @Override
   protected void createCacheManagers() throws Exception {
      Util.recursiveFileRemove(PERSISTENT_LOCATION);
      super.createCacheManagers();
      timeService = new ControlledTimeService();
      cacheManagers.forEach(cm -> TestingUtil.replaceComponent(cm, TimeService.class, timeService, true));
   }

   @Override
   protected void defineCaches(EmbeddedCacheManager cm) {
      Configuration cache1Config = getCache1Config();
      cache2Config = getCache2Config();
      ConfigurationBuilder templateConfigBuilder = new ConfigurationBuilder();
      templateConfigBuilder.template(true).clustering().cacheMode(LOCAL).encoding().key().mediaType(TEXT_PLAIN_TYPE);
      templateConfig = templateConfigBuilder.build();
      cm.defineConfiguration(CACHE_1, cache1Config);
      cm.defineConfiguration(CACHE_2, cache2Config);
      cm.defineConfiguration(CACHE_3, getCache3Config());
      cm.defineConfiguration(TEMPLATE_CONFIG, templateConfig);
   }

   private Configuration getCache1Config() {
      ConfigurationBuilder builder = new ConfigurationBuilder();
      builder.statistics().enable().clustering().cacheMode(DIST_SYNC).partitionHandling().whenSplit(DENY_READ_WRITES).aliases("alias");
      return builder.build();
   }

   private Configuration getCache2Config() {
      ConfigurationBuilder builder = new ConfigurationBuilder();
      builder.statistics().enable().clustering().cacheMode(LOCAL).encoding().key().mediaType(TEXT_PLAIN_TYPE);
      builder.memory().maxCount(1000).storage(StorageType.HEAP).whenFull(EvictionStrategy.REMOVE);
      return builder.build();
   }

   private Configuration getCache3Config() {
      ConfigurationBuilder builder = new ConfigurationBuilder();
      if (security) {
         builder.security().authorization().enable().roles("ADMIN", "USER");
      }
      return builder.build();
   }

   @Test
   public void testHealth() {
      RestResponse response = join(getHealth());
      ResponseAssertion.assertThat(response).isOk();
      Json jsonNode = Json.read(response.body());
      Json clusterHealth = jsonNode.at("cluster_health");
      assertEquals(HealthStatus.HEALTHY.toString(), clusterHealth.at("health_status").asString());
      assertEquals(2, clusterHealth.at("number_of_nodes").asInteger());
      assertEquals(2, clusterHealth.at("node_names").asJsonList().size());

      Json cacheHealth = jsonNode.at("cache_health");
      List<String> cacheNames = extractCacheNames(cacheHealth);
      assertTrue(cacheNames.contains(CACHE_1));
      assertTrue(cacheNames.contains(CACHE_2));

      response = join(getHealthStatus());
      ResponseAssertion.assertThat(response).isOk();
      ResponseAssertion.assertThat(response).hasNoContent();
   }

   @Test
   public void testUnhealthy() {
      // Create a cache that will report a failed health status
      Security.doAs(ADMIN, () -> {
         cacheManagers.forEach(cm -> cm.defineConfiguration(INVALID_CACHE,
               getDefaultCacheBuilder().encoding().mediaType(APPLICATION_OBJECT_TYPE)
                     .indexing().enabled(true).addIndexedEntities("invalid").build()));
         try {
            cacheManagers.get(0).getCache(INVALID_CACHE);
         } catch (CacheConfigurationException ignored) {
         }
      });
      RestResponse response = join(getHealth());
      ResponseAssertion.assertThat(response).isOk();

      Json jsonNode = Json.read(response.body());
      Json clusterHealth = jsonNode.at("cluster_health");
      assertEquals(HealthStatus.FAILED.toString(), clusterHealth.at("health_status").asString());
   }

   @Test
   public void testCacheConfigs() {
      String accept = "text/plain; q=0.9, application/json; q=0.6";

      RestResponse response = join(getCacheConfigurations(accept));

      ResponseAssertion.assertThat(response).isOk();

      String json = response.body();
      Json jsonNode = Json.read(json);
      Map<String, String> cachesAndConfig = cacheAndConfig(jsonNode);

      assertEquals(cachesAndConfig.get(TEMPLATE_CONFIG), cacheConfigToJson(TEMPLATE_CONFIG, templateConfig));
      assertEquals(cachesAndConfig.get(CACHE_2), cacheConfigToJson(CACHE_2, cache2Config));
   }

   @Test
   public void testCacheConfigsTemplates() {
      String accept = "text/plain; q=0.9, application/json; q=0.6";

      RestResponse response = join(getTemplates(accept));

      ResponseAssertion.assertThat(response).isOk();

      String json = response.body();
      Json jsonNode = Json.read(json);
      Map<String, String> cachesAndConfig = cacheAndConfig(jsonNode);

      assertEquals(cachesAndConfig.get(TEMPLATE_CONFIG), cacheConfigToJson(TEMPLATE_CONFIG, templateConfig));
      assertFalse(cachesAndConfig.containsKey(CACHE_1));
      assertFalse(cachesAndConfig.containsKey(CACHE_2));
   }

   private List<String> find(Json array, String name) {
      return array.asJsonList().stream().map(j -> j.at(name).getValue().toString()).collect(Collectors.toList());
   }

   @Test
   public void testGetGlobalConfig() {
      RestResponse response = join(getGlobalConfiguration());

      ResponseAssertion.assertThat(response).isOk();

      String json = response.body();
      EmbeddedCacheManager embeddedCacheManager = cacheManagers.get(0);
      GlobalConfiguration globalConfiguration = embeddedCacheManager.withSubject(ADMIN).getCacheManagerConfiguration();
      StringBuilderWriter sw = new StringBuilderWriter();
      try (ConfigurationWriter w = ConfigurationWriter.to(sw).withType(APPLICATION_JSON).build()) {
         new ParserRegistry().serialize(w, globalConfiguration, Collections.emptyMap());
      }
      assertEquals(sw.toString(), json);
   }

   @Test
   public void testGetGlobalConfigXML() {
      RestResponse response = join(getGlobalConfigurationWithMediaType(APPLICATION_XML_TYPE));

      ResponseAssertion.assertThat(response).isOk();

      String xml = response.body();
      ParserRegistry parserRegistry = new ParserRegistry();
      ConfigurationBuilderHolder builderHolder = parserRegistry.parse(xml);

      GlobalConfigurationBuilder globalConfigurationBuilder = builderHolder.getGlobalConfigurationBuilder();
      assertNotNull(globalConfigurationBuilder.build());
   }

   @Test
   public void testInfo() {
      RestResponse response = join(getInfo());

      ResponseAssertion.assertThat(response).isOk();

      String json = response.body();
      Json cmInfo = Json.read(json);

      assertFalse(cmInfo.at("version").asString().isEmpty());
      assertEquals(2, cmInfo.at("cluster_members").asList().size());
      assertEquals(2, cmInfo.at("cluster_members_physical_addresses").asList().size());
      assertEquals("LON-1", cmInfo.at("local_site").asString());
      assertTrue(cmInfo.at("relay_node").asBoolean());
      assertEquals(1, cmInfo.at("relay_nodes_address").asList().size());
      assertEquals(1, cmInfo.at("sites_view").asList().size());
      assertEquals("LON-1", cmInfo.at("sites_view").asList().get(0));
      assertTrue(cmInfo.at("rebalancing_enabled").asBoolean());
      assertFalse(cmInfo.at("tracing_enabled").asBoolean());
   }

   @Test
   public void testStats() {
      RestResponse response = join(getStats());

      ResponseAssertion.assertThat(response).isOk();

      String json = response.body();
      Json cmStats = Json.read(json);

      assertTrue(cmStats.at("statistics_enabled").asBoolean());
   }

   /**
    * Closing a lifecycle event stream unregisters its listener from the cache manager and the event log.
    *
    * @throws Exception if the test is interrupted or the connection fails
    */
   @Test
   public void testClosedListenerIsRemoved() throws Exception {
      int cacheManagerListeners = countListeners(CacheManagerNotifier.class);
      int eventLogListeners = countListeners(EventLoggerNotifier.class);

      SSEListener sseListener = new SSEListener();
      try (Closeable ignored = adminClient.raw().listen(getLifecycleListenerEndpoint(),
            Map.of(RestHeaders.ACCEPT, MediaType.APPLICATION_JSON_TYPE), sseListener)) {
         assertTrue(sseListener.await(10, TimeUnit.SECONDS));
         eventuallyEquals(eventLogListeners + 1, () -> countListeners(EventLoggerNotifier.class));
      }

      // The cache manager listener goes first, which shows the server saw the disconnection.
      eventuallyEquals(cacheManagerListeners, () -> countListeners(CacheManagerNotifier.class));
      eventuallyEquals(eventLogListeners, () -> countListeners(EventLoggerNotifier.class));
   }

   /**
    * Counts the listeners registered with a notifier on all cache managers.
    *
    * @param notifier the global notifier component
    * @return the total number of listeners
    */
   private int countListeners(Class<?> notifier) {
      // No public API lists the event log listeners, so this reads the notifier.
      return cacheManagers.stream()
            .mapToInt(cm -> ((AbstractListenerImpl<?, ?>) TestingUtil.extractGlobalComponent(cm, notifier)).getListeners().size())
            .sum();
   }

   @Test
   public void testConfigListener() throws InterruptedException, IOException {
      SSEListener sseListener = new SSEListener();
      try (Closeable ignored = adminClient.raw().listen(getConfigListenerEndpoint(), Map.of(RestHeaders.ACCEPT, MediaType.APPLICATION_JSON_TYPE), sseListener)) {
         assertTrue(sseListener.await(10, TimeUnit.SECONDS));

         // Assert that all the existing caches and templates have a corresponding event
         List<String> elements = List.of(TEMPLATE_CONFIG, CACHE_1, CACHE_2, CACHE_3, DEFAULT_CACHE,
               PROTOBUF_METADATA_CACHE_NAME, SCRIPT_CACHE_NAME);
         List<KeyValuePair<String, String>> events = sseListener.poll(elements.size());
         Assertions.assertThat(events).extracting(KeyValuePair::getKey)
               .containsAnyOf("create-cache", "create-template");
         elements.forEach(element -> {
            Iterator<KeyValuePair<String, String>> iterator = events.iterator();
            boolean found = false;
            while (iterator.hasNext() && !found) {
               KeyValuePair<String, String> next = iterator.next();
               if (next.getValue().contains(element)) {
                  found = true;
               }
            }
            assertTrue(found);
         });

         // Assert that new cache creations create an event
         createCache("{\"local-cache\":{\"encoding\":{\"media-type\":\"text/plain\"}}}", "listen1");
         sseListener.expectEvent("create-cache", "text/plain");
         createCache("{\"local-cache\":{\"encoding\":{\"media-type\":\"application/octet-stream\"}}}", "listen2");
         sseListener.expectEvent("create-cache", "application/octet-stream");

         // Assert that deletions create an event
         assertThat(client.cache("listen1").delete()).isOk();
         sseListener.expectEvent("remove-cache", "listen1");

         // Create a schema
         assertThat(client.schemas().put("address.proto", """
               message Address {
                   string street = 1;
               }
               """)).isOk();
         sseListener.expectEvent("create-schema", "{\"schema\":{\"name\":\"address.proto\",\"errors\":\"\",\"proto\":\"message Address {\\n    string street = 1;\\n}\\n\"}}");
         assertThat(client.schemas().put("address.proto", """
               message Address {
                   string street = 1;
                   string city = 2;
               }
               """)).isOk();
         sseListener.expectEvent("update-schema", "{\"schema\":{\"name\":\"address.proto\",\"errors\":\"\",\"proto\":\"message Address {\\n    string street = 1;\\n    string city = 2;\\n}\\n\"}}");
         assertThat(client.schemas().delete("address.proto")).isOk();
         sseListener.expectEvent("remove-schema", "address.proto");

         // Create a counter
         String counterJson = "{\"strong-counter\":{\"initial-value\":10,\"storage\":\"VOLATILE\"}}";
         assertThat(client.counter("test-counter").create(RestEntity.create(APPLICATION_JSON, counterJson))).isOk();
         sseListener.expectEvent("create-counter", "strong-counter");

         // Delete the counter
         assertThat(client.counter("test-counter").delete()).isOk();
         sseListener.expectEvent("remove-counter", "test-counter");
      }
   }

   private void createCache(String json, String name) {
      RestEntity jsonEntity = RestEntity.create(APPLICATION_JSON, json);
      CompletionStage<RestResponse> response = client.cache(name).createWithConfiguration(jsonEntity);
      assertThat(response).isOk();
   }

   @Test
   public void testRebalancingActions() {
      assertRebalancingStatus(true);

      try (RestResponse response = join(disableRebalancing())) {
         ResponseAssertion.assertThat(response).isOk();
         assertRebalancingStatus(false);
      }

      try (RestResponse response = join(enableRebalancing())) {
         ResponseAssertion.assertThat(response).isOk();
         assertRebalancingStatus(true);
      }
   }

   private void assertRebalancingStatus(boolean enabled) {
      for (EmbeddedCacheManager cm : cacheManagers) {
         eventuallyEquals(enabled, () -> {
            try {
               return TestingUtil.extractGlobalComponent(cm, LocalTopologyManager.class).isRebalancingEnabled();
            } catch (Exception e) {
               fail("Unexpected exception " + e);
               return !enabled;
            }
         });
      }
   }

   private Map<String, String> cacheAndConfig(Json list) {
      Map<String, String> result = new HashMap<>();
      list.asJsonList().forEach(node -> result.put(node.at("name").asString(), node.at("configuration").toString()));
      return result;
   }

   private List<String> extractCacheNames(Json cacheStatuses) {
      return cacheStatuses.asJsonList().stream().map(j -> j.at("cache_name").asString()).collect(Collectors.toList());
   }

   // ===== Protected helper methods for V3 test inheritance =====

   protected CompletionStage<RestResponse> getHealth() {
      return client.container().health();
   }

   protected CompletionStage<RestResponse> getHealthStatus() {
      return client.container().health(true);
   }

   protected CompletionStage<RestResponse> getCacheConfigurations(String accept) {
      return client.container().cacheConfigurations(accept);
   }

   protected CompletionStage<RestResponse> getTemplates(String accept) {
      return client.container().templates(accept);
   }

   protected CompletionStage<RestResponse> getGlobalConfiguration() {
      return adminClient.container().globalConfiguration();
   }

   protected CompletionStage<RestResponse> getGlobalConfigurationWithMediaType(String mediaType) {
      return adminClient.container().globalConfiguration(mediaType);
   }

   protected CompletionStage<RestResponse> getInfo() {
      return client.container().info();
   }

   protected CompletionStage<RestResponse> getStats() {
      return adminClient.container().stats();
   }

   protected CompletionStage<RestResponse> enableRebalancing() {
      return adminClient.container().enableRebalancing();
   }

   protected CompletionStage<RestResponse> disableRebalancing() {
      return adminClient.container().disableRebalancing();
   }

   protected String getConfigListenerEndpoint() {
      return "/rest/v2/container/config?action=listen&includeCurrentState=true";
   }

   protected String getLifecycleListenerEndpoint() {
      return "/rest/v2/container?action=listen";
   }

   @Test
   public void testGlobalMutableAttributes() {
      CompletionStage<RestResponse> response = adminClient.container().globalConfigurationAttributes(true);
      assertThat(response).isOk();
      String body = join(response).body();
      Json attributes = Json.read(body);
      assertTrue(attributes.asJsonMap().containsKey("metrics.accurate-size"));
      assertEquals("boolean", attributes.at("metrics.accurate-size").at("type").asString());
      // The value was set to true in getGlobalConfigForNode
      assertNotNull(attributes.at("metrics.accurate-size").at("value"));
   }

   @Test
   public void testGlobalMutableAttributesList() {
      CompletionStage<RestResponse> response = adminClient.container().globalConfigurationAttributes(false);
      assertThat(response).isOk();
      String body = join(response).body();
      Json attributeNames = Json.read(body);
      assertTrue(attributeNames.asList().contains("metrics.accurate-size"));
   }

   @Test
   public void testUpdateGlobalConfigurationAttribute() {
      // First set to false
      CompletionStage<RestResponse> response = adminClient.container()
            .updateGlobalConfigurationAttribute("metrics.accurate-size", "false");
      assertThat(response).isOk();

      // Verify the change took effect
      GlobalConfiguration globalConfig = Security.doAs(ADMIN, () -> manager(0).getCacheManagerConfiguration());
      assertFalse(globalConfig.metrics().accurateSize());

      // Set it back to true
      response = adminClient.container()
            .updateGlobalConfigurationAttribute("metrics.accurate-size", "true");
      assertThat(response).isOk();

      assertTrue(globalConfig.metrics().accurateSize());
   }

   @Test
   public void testUpdateImmutableGlobalAttributeFails() {
      CompletionStage<RestResponse> response = adminClient.container()
            .updateGlobalConfigurationAttribute("metrics.gauges", "false");
      assertThat(response).isBadRequest();
   }

   @Test
   public void testContainerMemoryMutableAttributes() {
      CompletionStage<RestResponse> response = adminClient.container().globalConfigurationAttributes(true);
      assertThat(response).isOk();
      String body = join(response).body();
      Json attributes = Json.read(body);
      String countKey = "container-memory." + COUNT_CONTAINER + ".max-count";
      assertTrue(attributes.asJsonMap().containsKey(countKey));
      assertEquals("long", attributes.at(countKey).at("type").asString());
      String sizeKey = "container-memory." + SIZE_CONTAINER + ".max-size";
      assertTrue(attributes.asJsonMap().containsKey(sizeKey));
      assertEquals("string", attributes.at(sizeKey).at("type").asString());
   }

   @Test
   public void testContainerMemoryMutableAttributesList() {
      CompletionStage<RestResponse> response = adminClient.container().globalConfigurationAttributes(false);
      assertThat(response).isOk();
      String body = join(response).body();
      Json attributeNames = Json.read(body);
      assertTrue(attributeNames.asList().contains("container-memory." + COUNT_CONTAINER + ".max-count"));
      assertTrue(attributeNames.asList().contains("container-memory." + SIZE_CONTAINER + ".max-size"));
   }

   @Test
   public void testUpdateContainerMemoryMaxCount() {
      CompletionStage<RestResponse> response = adminClient.container()
            .updateGlobalConfigurationAttribute("container-memory." + COUNT_CONTAINER + ".max-count", "200");
      assertThat(response).isOk();

      GlobalConfiguration globalConfig = Security.doAs(ADMIN, () -> manager(0).getCacheManagerConfiguration());
      assertEquals(200L, globalConfig.getMemoryContainer().get(COUNT_CONTAINER).maxCount());

      // Reset
      response = adminClient.container()
            .updateGlobalConfigurationAttribute("container-memory." + COUNT_CONTAINER + ".max-count", "100");
      assertThat(response).isOk();
      assertEquals(100L, globalConfig.getMemoryContainer().get(COUNT_CONTAINER).maxCount());
   }

   @Test
   public void testUpdateContainerMemoryMaxSize() {
      CompletionStage<RestResponse> response = adminClient.container()
            .updateGlobalConfigurationAttribute("container-memory." + SIZE_CONTAINER + ".max-size", "2MB");
      assertThat(response).isOk();

      GlobalConfiguration globalConfig = Security.doAs(ADMIN, () -> manager(0).getCacheManagerConfiguration());
      assertEquals("2MB", globalConfig.getMemoryContainer().get(SIZE_CONTAINER).maxSize());

      // Reset
      response = adminClient.container()
            .updateGlobalConfigurationAttribute("container-memory." + SIZE_CONTAINER + ".max-size", "1MB");
      assertThat(response).isOk();
      assertEquals("1MB", globalConfig.getMemoryContainer().get(SIZE_CONTAINER).maxSize());
   }
}
