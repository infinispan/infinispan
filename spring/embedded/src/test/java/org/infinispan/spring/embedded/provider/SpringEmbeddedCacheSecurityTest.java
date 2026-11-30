package org.infinispan.spring.embedded.provider;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.concurrent.CompletableFuture;

import javax.security.auth.Subject;

import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.configuration.global.GlobalConfigurationBuilder;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.security.AuthorizationPermission;
import org.infinispan.security.Security;
import org.infinispan.security.mappers.IdentityRoleMapper;
import org.infinispan.spring.common.provider.SpringCache;
import org.infinispan.test.SingleCacheManagerTest;
import org.infinispan.test.TestingUtil;
import org.infinispan.test.fwk.TestCacheManagerFactory;
import org.testng.annotations.Test;

/**
 * Verifies that {@link SpringEmbeddedCache} stores loaded values with {@code putForExternalRead} on a secured cache
 * when the caller has only the {@code READ} and {@code WRITE} permissions.
 */
@Test(groups = "functional", testName = "spring.embedded.provider.SpringEmbeddedCacheSecurityTest")
public class SpringEmbeddedCacheSecurityTest extends SingleCacheManagerTest {

   private static final Subject ADMIN = TestingUtil.makeSubject("admin");
   private static final Subject WRITER = TestingUtil.makeSubject("writer");

   @Override
   protected EmbeddedCacheManager createCacheManager() {
      GlobalConfigurationBuilder global = new GlobalConfigurationBuilder();
      global.security().authorization().enable()
            .groupOnlyMapping(false)
            .principalRoleMapper(new IdentityRoleMapper())
            .role("admin").permission(AuthorizationPermission.ALL)
            .role("writer").permission(AuthorizationPermission.READ, AuthorizationPermission.WRITE);
      ConfigurationBuilder config = TestCacheManagerFactory.getDefaultCacheConfiguration(false);
      config.security().authorization().enable().role("admin").role("writer");
      return TestCacheManagerFactory.createCacheManager(global, config);
   }

   @Override
   protected void setup() throws Exception {
      Security.doAs(ADMIN, () -> {
         cacheManager = createCacheManager();
         cache = cacheManager.getCache();
      });
   }

   @Override
   protected void teardown() {
      Security.doAs(ADMIN, () -> SpringEmbeddedCacheSecurityTest.super.teardown());
   }

   @Override
   protected void clearContent() {
      Security.doAs(ADMIN, () -> cacheManager.getCache().clear());
   }

   public void testLoadWithoutAdminPermission() {
      SpringCache springCache = springCache(false);

      assertEquals("v", Security.doAs(WRITER, () -> springCache.get("k", () -> "v")));
      assertEquals("v", Security.doAs(ADMIN, () -> cache.get("k")));
   }

   public void testReactiveLoadWithoutAdminPermission() {
      SpringCache springCache = springCache(true);

      assertEquals("v", Security.doAs(WRITER,
            () -> springCache.retrieve("k2", () -> CompletableFuture.completedFuture("v")).join()));
      assertEquals("v", Security.doAs(ADMIN, () -> cache.get("k2")));
   }

   private SpringCache springCache(boolean reactive) {
      return Security.doAs(ADMIN,
            () -> new SpringEmbeddedCacheManager(cacheManager, reactive, true).getCache(cache.getName()));
   }
}
