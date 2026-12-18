package org.infinispan.core.test.jupiter;

import org.infinispan.configuration.cache.Configuration;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.configuration.cache.CustomStoreConfigurationBuilder;
import org.infinispan.persistence.spi.NonBlockingStore;

/**
 * Validates {@link AbstractNonBlockingStoreTest} against a store which is
 * segmentable but does not support bulk reads.
 */
class SegmentableNonBulkStoreTest extends AbstractNonBlockingStoreTest {

   @Override
   protected NonBlockingStore<Object, Object> createStore() {
      return new SegmentableInMemoryStore<>();
   }

   @Override
   protected Configuration buildConfig(ConfigurationBuilder builder) {
      builder.persistence()
            .addStore(CustomStoreConfigurationBuilder.class)
            .customStoreClass(SegmentableInMemoryStore.class);
      return builder.build();
   }
}
