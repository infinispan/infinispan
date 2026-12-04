package org.infinispan.security;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.util.function.Supplier;

import javax.security.auth.Subject;

import org.infinispan.commons.api.CacheContainerAdmin.AdminFlag;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.factories.GlobalComponentRegistry;
import org.infinispan.testing.Exceptions;
import org.testng.annotations.Test;

@Test(groups = {"functional", "smoke"}, testName = "security.CacheManagerAuthorizationTest")
public class CacheManagerAuthorizationTest extends BaseAuthorizationTest {

   @TestCachePermission(AuthorizationPermission.ADMIN)
   Runnable GET_GLOBAL_COMPONENT_REGISTRY = () -> GlobalComponentRegistry.of(cacheManager);

   @TestCachePermission(AuthorizationPermission.ADMIN)
   Runnable GET_CACHE_MANAGER_CONFIGURATION = () -> cacheManager.getCacheManagerConfiguration();

   public void testUpdateConfigurationWithCreatePermission() {
      String cacheName = "update-configuration";
      Security.doAs(ADMIN, () -> cacheManager.administration().withFlags(AdminFlag.VOLATILE)
            .createCache(cacheName, new ConfigurationBuilder().build()));
      Security.doAs(SUBJECTS.get(AuthorizationPermission.CREATE), () -> cacheManager.administration()
            .withFlags(AdminFlag.VOLATILE).updateConfigurationAttribute(cacheName, "expiration.lifespan", "1000"));
      Security.doAs(SUBJECTS.get(AuthorizationPermission.CREATE), () -> cacheManager.administration()
            .withFlags(AdminFlag.VOLATILE).updateConfigurationAttribute(cacheName, "expiration.lifespan", "2000"));
      Security.doAs(ADMIN, () -> assertEquals(2000, cacheManager.getCacheConfiguration(cacheName).expiration().lifespan()));
   }

   @TestCachePermission(AuthorizationPermission.MONITOR)
   Runnable GET_STATS = () -> cacheManager.getStats();

   public void testCombinations() throws Exception {
      Field[] fields = this.getClass().getDeclaredFields();
      for (Field f : fields) {
         if (f.getType() == Runnable.class) {
            final Runnable fn = (Runnable) f.get(this);
            Supplier<Boolean> action = () -> {
               fn.run();
               return true;
            };
            TestCachePermission p = f.getAnnotation(TestCachePermission.class);
            for (final AuthorizationPermission perm : AuthorizationPermission.values()) {
               Subject subject = SUBJECTS.get(perm);
               if (perm.implies(p.value())) {
                  assertTrue(Security.doAs(subject, action));
               } else {
                  Exceptions.expectException(SecurityException.class,
                        () -> Security.doAs(subject, action));
               }
            }
         }
      }
   }
}
