package org.infinispan.counter;

import org.infinispan.configuration.global.GlobalConfigurationBuilder;

/**
 * A simple consistency test for local {@link org.infinispan.counter.api.WeakCounter}.
 *
 * @author Pedro Ruivo
 * @since 9.2
 */
public class LocalWeakCounterTest extends WeakCounterTest {

   @Override
   protected int clusterSize() {
      return 1;
   }

   @Override
   protected GlobalConfigurationBuilder configure(int nodeId) {
      return new GlobalConfigurationBuilder();
   }
}
