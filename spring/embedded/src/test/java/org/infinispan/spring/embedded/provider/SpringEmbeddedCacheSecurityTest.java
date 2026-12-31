package org.infinispan.spring.embedded.provider;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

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
 * when the caller has only the {@code READ} and {@code WRITE} permissions, and that a reactive load fails, rather than
 * blocking later loads of the same key, when the caller cannot write.
 */
@Test(groups = "functional", testName = "spring.embedded.provider.SpringEmbeddedCacheSecurityTest")
public class SpringEmbeddedCacheSecurityTest extends SingleCacheManagerTest {

   private static final Subject ADMIN = TestingUtil.makeSubject("admin");
   private static final Subject WRITER = TestingUtil.makeSubject("writer");
   private static final Subject READER = TestingUtil.makeSubject("reader");

   @Override
   protected EmbeddedCacheManager createCacheManager() {
      GlobalConfigurationBuilder global = new GlobalConfigurationBuilder();
      global.security().authorization().enable()
            .groupOnlyMapping(false)
            .principalRoleMapper(new IdentityRoleMapper())
            .role("admin").permission(AuthorizationPermission.ALL)
            .role("writer").permission(AuthorizationPermission.READ, AuthorizationPermission.WRITE)
            .role("reader").permission(AuthorizationPermission.READ);
      ConfigurationBuilder config = TestCacheManagerFactory.getDefaultCacheConfiguration(false);
      config.security().authorization().enable().role("admin").role("writer").role("reader");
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

   public void testReactiveLoadFailsWhenStoreIsNotAllowed() {
      SpringCache springCache = springCache(true);

      // storing the loaded value fails before it returns a future; the second call must not wait for the first one
      for (int i = 0; i < 2; i++) {
         CompletableFuture<String> result = Security.doAs(READER,
               () -> springCache.retrieve("k3", () -> CompletableFuture.completedFuture("v")));
         ExecutionException e = assertThrows(ExecutionException.class, () -> result.get(10, TimeUnit.SECONDS));
         assertInstanceOf(SecurityException.class, e.getCause());
      }
   }

   private SpringCache springCache(boolean reactive) {
      return Security.doAs(ADMIN,
            () -> new SpringEmbeddedCacheManager(cacheManager, reactive, true).getCache(cache.getName()));
   }
}
