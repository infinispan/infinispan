package org.infinispan.rest.resources;

import static org.assertj.core.api.Assertions.assertThat;
import static org.infinispan.client.rest.configuration.Protocol.HTTP_11;
import static org.infinispan.commons.dataconversion.MediaType.TEXT_PLAIN_TYPE;
import static org.infinispan.configuration.cache.CacheMode.DIST_SYNC;

import javax.security.auth.Subject;

import org.infinispan.client.rest.RestClient;
import org.infinispan.client.rest.RestResponse;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.configuration.global.GlobalConfigurationBuilder;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.rest.assertion.ResponseAssertion;
import org.infinispan.rest.authentication.impl.BasicAuthenticator;
import org.infinispan.rest.helper.RestServerHelper;
import org.infinispan.rest.resources.security.SimpleSecurityDomain;
import org.infinispan.security.AuthorizationPermission;
import org.infinispan.test.TestingUtil;
import org.testng.annotations.Test;

/**
 * Tests the permissions of the REST v3 hot key endpoints.
 * <p>
 * The cache endpoint returns key contents, so it needs {@link AuthorizationPermission#BULK_READ}; {@code MONITOR}
 * alone is not enough. The container overview has no keys and needs {@link AuthorizationPermission#MONITOR}. The reset
 * needs {@link AuthorizationPermission#ADMIN}.
 * </p>
 * <p>
 * Three users: {@code admin} has every permission; {@code user} reads, writes and bulk reads but cannot monitor;
 * {@code monitor} can only monitor.
 * </p>
 *
 * @since 16.4
 */
@Test(groups = "functional", testName = "rest.HotKeysResourceSecurityTest")
public class HotKeysResourceSecurityTest extends AbstractRestResourceTest {

   private static final String HOT_KEYS_CACHE = "hot-keys";
   private static final Subject MONITOR = TestingUtil.makeSubject("MONITOR");

   @Override
   public Object[] factory() {
      return new Object[]{
            new HotKeysResourceSecurityTest().withSecurity(true).protocol(HTTP_11),
      };
   }

   @Override
   protected void addSecurity(GlobalConfigurationBuilder globalBuilder) {
      super.addSecurity(globalBuilder);
      globalBuilder.security().authorization()
            .role("MONITOR").description("monitor role").permission(AuthorizationPermission.MONITOR);
   }

   @Override
   protected RestServerHelper configureServer(RestServerHelper helper) {
      // Replaces the authenticator of the base class, which knows only admin and user.
      return helper.withAuthenticator(new BasicAuthenticator(new SimpleSecurityDomain(ADMIN, USER, MONITOR), REALM));
   }

   @Override
   protected void defineCaches(EmbeddedCacheManager cm) {
      ConfigurationBuilder builder = new ConfigurationBuilder();
      builder.clustering().cacheMode(DIST_SYNC);
      builder.encoding().mediaType(TEXT_PLAIN_TYPE);
      builder.statistics().enable().hotKeys().enabled(true);
      builder.security().authorization().enable().roles("ADMIN", "USER", "MONITOR");
      cm.defineConfiguration(HOT_KEYS_CACHE, builder.build());
   }

   public void testCacheHotKeysNeedBulkRead() throws Exception {
      String path = String.format("/rest/v3/caches/%s/_hotkeys", HOT_KEYS_CACHE);
      try (RestResponse response = join(client.raw().get(path))) {
         ResponseAssertion.assertThat(response).isOk();
      }

      // The response holds key contents, so monitoring is not enough.
      try (RestClient monitorClient = monitorClient();
           RestResponse response = join(monitorClient.raw().get(path))) {
         ResponseAssertion.assertThat(response).isForbidden();
      }
   }

   public void testContainerHotKeysNeedMonitor() throws Exception {
      String path = "/rest/v3/container/_hotkeys";
      try (RestClient monitorClient = monitorClient();
           RestResponse response = join(monitorClient.raw().get(path))) {
         ResponseAssertion.assertThat(response).isOk();
      }

      try (RestResponse response = join(client.raw().get(path))) {
         ResponseAssertion.assertThat(response).isForbidden();
      }
   }

   public void testResetNeedsAdmin() {
      String path = String.format("/rest/v3/caches/%s/_hotkeys-reset", HOT_KEYS_CACHE);
      try (RestResponse response = join(client.raw().post(path))) {
         ResponseAssertion.assertThat(response).isForbidden();
      }

      try (RestResponse response = join(adminClient.raw().post(path))) {
         assertThat(response.status()).as("reset status for admin").isEqualTo(204);
      }
   }

   /**
    * Creates a client that authenticates as the monitor-only user.
    *
    * @return a new client, which the caller closes
    */
   private RestClient monitorClient() {
      return RestClient.forConfiguration(getClientConfig("monitor", "monitor").build());
   }
}
