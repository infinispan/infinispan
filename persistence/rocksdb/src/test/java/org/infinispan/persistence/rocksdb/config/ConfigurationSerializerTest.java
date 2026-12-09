package org.infinispan.persistence.rocksdb.config;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.infinispan.configuration.cache.StoreConfiguration;
import org.infinispan.configuration.serializer.AbstractTestNGConfigurationSerializerTest;
import org.infinispan.persistence.rocksdb.configuration.RocksDBStoreConfiguration;
import org.testng.annotations.Test;

@Test(testName = "persistence.rocksdb.configuration.ConfigurationSerializerTest", groups="functional")
public class ConfigurationSerializerTest extends AbstractTestNGConfigurationSerializerTest {
   @Override
   protected void compareStoreConfiguration(String name, StoreConfiguration beforeStore, StoreConfiguration afterStore) {
      super.compareStoreConfiguration(name, beforeStore, afterStore);
      RocksDBStoreConfiguration before = (RocksDBStoreConfiguration) beforeStore;
      RocksDBStoreConfiguration after = (RocksDBStoreConfiguration) afterStore;
      assertEquals(before.attributes(), after.attributes());
      assertEquals(before.expiration().attributes(), after.expiration().attributes());
   }
}
