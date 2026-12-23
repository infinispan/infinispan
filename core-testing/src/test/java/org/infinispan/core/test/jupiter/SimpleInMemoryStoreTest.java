package org.infinispan.core.test.jupiter;

import static org.assertj.core.api.Assertions.assertThat;

import org.infinispan.configuration.cache.Configuration;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.configuration.cache.CustomStoreConfigurationBuilder;
import org.infinispan.persistence.spi.NonBlockingStore;
import org.junit.jupiter.api.Test;

/**
 * Validates the {@link AbstractNonBlockingStoreTest} harness using the
 * {@link SimpleInMemoryStore} reference implementation.
 */
class SimpleInMemoryStoreTest extends AbstractNonBlockingStoreTest {

   @Override
   protected NonBlockingStore<Object, Object> createStore() {
      return new SimpleInMemoryStore<>();
   }

   @Override
   protected Configuration buildConfig(ConfigurationBuilder builder) {
      builder.persistence()
            .addStore(CustomStoreConfigurationBuilder.class)
            .customStoreClass(SimpleInMemoryStore.class);
      return builder.build();
   }

   /**
    * The harness store keeps its entries across a stop/start cycle, emulating a
    * persistent store. This verifies the opposite behaviour is available too.
    */
   @Test
   void testEntriesAreDiscardedOnStopWhenNotPersistent() {
      NonBlockingStore<Object, Object> ephemeral = new SimpleInMemoryStore<>(false);
      join(ephemeral.start(lastInitializationContext()));
      try {
         Object key = "ephemeral";
         int segment = keyPartitioner.getSegment(key);
         join(ephemeral.write(segment, marshalledEntry(key, "v")));
         assertThat(join(ephemeral.load(segment, key))).isNotNull();

         join(ephemeral.stop());
         join(ephemeral.start(lastInitializationContext()));

         assertThat(join(ephemeral.load(segment, key))).isNull();
      } finally {
         join(ephemeral.stop());
      }
   }
}
