package org.infinispan.counter;

import org.infinispan.configuration.global.GlobalConfigurationBuilder;
import org.infinispan.counter.api.WeakCounter;

/**
 * A simple consistency test for {@link WeakCounter} with zero capacity nodes.
 *
 * @author Katia Aresti, karesti@redhat.com
 * @since 9.4
 */
public class WeakCounterWithZeroCapacityNodesTest extends WeakCounterTest {

   @Override
   protected GlobalConfigurationBuilder configure(int nodeId) {
      return GlobalConfigurationBuilder.defaultClusteredBuilder().zeroCapacityNode(nodeId % 2 == 1);
   }
}
