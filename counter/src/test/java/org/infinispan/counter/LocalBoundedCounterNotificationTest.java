package org.infinispan.counter;

import org.infinispan.configuration.global.GlobalConfigurationBuilder;

/**
 * Notification test for threshold aware local counters.
 *
 * @author Pedro Ruivo
 * @since 9.2
 */
public class LocalBoundedCounterNotificationTest extends BoundedCounterNotificationTest {

   @Override
   protected int clusterSize() {
      return 1;
   }

   @Override
   protected GlobalConfigurationBuilder configure(int nodeId) {
      return new GlobalConfigurationBuilder();
   }
}
