package org.infinispan.server.resp.dist;

import org.infinispan.configuration.cache.CacheMode;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.server.resp.ExpirationPreservedOnUpdateTest;
import org.infinispan.server.resp.test.TestSetup;
import org.testng.annotations.Test;

@Test(groups = "functional", testName = "dist.server.resp.ExpirationPreservedOnUpdateClusteredTest")
public class ExpirationPreservedOnUpdateClusteredTest extends ExpirationPreservedOnUpdateTest {

   private CacheMode mode;

   protected ExpirationPreservedOnUpdateClusteredTest withCacheMode(CacheMode mode) {
      this.mode = mode;
      return this;
   }

   @Override
   public Object[] factory() {
      return new Object[] {
            new ExpirationPreservedOnUpdateClusteredTest().withCacheMode(CacheMode.DIST_SYNC),
            new ExpirationPreservedOnUpdateClusteredTest().withCacheMode(CacheMode.REPL_SYNC),
      };
   }

   @Override
   protected String parameters() {
      return "[mode=" + mode + "]";
   }

   @Override
   protected void amendConfiguration(ConfigurationBuilder configurationBuilder) {
      configurationBuilder.clustering().cacheMode(mode);
   }

   @Override
   protected TestSetup setup() {
      return TestSetup.clusteredTestSetup(3);
   }
}
