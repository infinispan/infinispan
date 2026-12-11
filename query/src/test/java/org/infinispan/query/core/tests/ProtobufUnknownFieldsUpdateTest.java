package org.infinispan.query.core.tests;

import static org.assertj.core.api.Assertions.assertThat;
import static org.infinispan.configuration.cache.IndexStorage.LOCAL_HEAP;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;

import org.infinispan.AdvancedCache;
import org.infinispan.Cache;
import org.infinispan.commons.api.CacheContainerAdmin;
import org.infinispan.commons.api.query.Query;
import org.infinispan.commons.dataconversion.MediaType;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.manager.EmbeddedCacheManager;
import org.infinispan.marshall.protostream.impl.SerializationContextRegistry;
import org.infinispan.protostream.ImmutableSerializationContext;
import org.infinispan.protostream.ProtobufUtil;
import org.infinispan.protostream.descriptors.WireType;
import org.infinispan.protostream.impl.TagReaderImpl;
import org.infinispan.protostream.sampledomain.Game;
import org.infinispan.test.SingleCacheManagerTest;
import org.infinispan.test.TestingUtil;
import org.infinispan.test.fwk.TestCacheManagerFactory;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * UPDATE statements must not discard fields unknown to the local Protobuf schema. Such fields are
 * written by nodes running a newer schema and preserving them is required for rolling upgrades.
 */
@Test(groups = "functional", testName = "query.core.tests.ProtobufUnknownFieldsUpdateTest")
public class ProtobufUnknownFieldsUpdateTest extends SingleCacheManagerTest {

   private static final int UNKNOWN_FIELD_NUMBER = 777;
   private static final long UNKNOWN_FIELD_VALUE = 42;

   private Cache<String, Game> gameCache;

   @Override
   protected EmbeddedCacheManager createCacheManager() {
      ConfigurationBuilder builder = getDefaultStandaloneCacheConfig(false);
      builder.encoding().mediaType(MediaType.APPLICATION_PROTOSTREAM_TYPE)
            .indexing().enable().storage(LOCAL_HEAP)
            .addIndexedEntity(Game.ENTITY_NAME);

      cacheManager = TestCacheManagerFactory.createCacheManager(Game.GameSchema.INSTANCE, null);
      gameCache = cacheManager.administration()
            .withFlags(CacheContainerAdmin.AdminFlag.VOLATILE)
            .getOrCreateCache("unknown-fields-update", builder.build());
      return cacheManager;
   }

   @BeforeMethod
   public void populate() throws IOException {
      gameCache.clear();
      ImmutableSerializationContext serCtx = serializationContext();
      Game game = new Game("Unknown", "Written by a newer schema", 90, 19.99,
            List.of("compatibility"), null);
      // Write the entry through the regular cache first so the key is encoded exactly as a
      // normal entry, then replace the value with one containing an unknown field.
      gameCache.put("g-unknown", game);
      storage().put("g-unknown", gameWithUnknownField(serCtx, game));
      assertThat(gameCache.get("g-unknown").getName()).isEqualTo("Unknown");
   }

   /**
    * A cache view that encodes keys like the normal cache but writes values verbatim in the
    * storage format, so the test can insert a message with a field unknown to the local schema.
    */
   @SuppressWarnings("unchecked")
   private AdvancedCache<Object, Object> storage() {
      AdvancedCache<?, ?> advancedCache = gameCache.getAdvancedCache();
      MediaType keyMediaType = advancedCache.getKeyDataConversion().getRequestMediaType();
      MediaType valueMediaType = advancedCache.getValueDataConversion().getStorageMediaType();
      return (AdvancedCache<Object, Object>) (AdvancedCache<?, ?>)
            advancedCache.withMediaType(keyMediaType, valueMediaType);
   }

   @Test
   public void testExpressionUpdatePreservesUnknownFields() throws IOException {
      Query<Game> update = gameCache.query(
            "update from " + Game.ENTITY_NAME + " set rating = rating + 1 where name = 'Unknown'");
      assertThat(update.executeStatement()).isEqualTo(1);

      Game updated = gameCache.get("g-unknown");
      assertThat(updated.getName()).isEqualTo("Unknown");
      assertThat(updated.getRating()).isEqualTo(91);

      assertUnknownFieldSurvived();
   }

   @Test
   public void testConstantUpdatePreservesUnknownFields() throws IOException {
      Query<Game> update = gameCache.query(
            "update from " + Game.ENTITY_NAME + " set rating = 120 where name = 'Unknown'");
      assertThat(update.executeStatement()).isEqualTo(1);

      assertThat(gameCache.get("g-unknown").getRating()).isEqualTo(120);

      assertUnknownFieldSurvived();
   }

   private void assertUnknownFieldSurvived() throws IOException {
      ImmutableSerializationContext serCtx = serializationContext();
      byte[] stored = (byte[]) storage().get("g-unknown");
      byte[] inner = ProtobufUtil.splitWrappedMessage(stored).message();
      assertThat(readUnknownField(serCtx, inner)).isEqualTo(UNKNOWN_FIELD_VALUE);
   }

   private ImmutableSerializationContext serializationContext() {
      return TestingUtil.extractGlobalComponent(cacheManager, SerializationContextRegistry.class).getUserCtx();
   }

   private static byte[] gameWithUnknownField(ImmutableSerializationContext serCtx, Game game) throws IOException {
      ProtobufUtil.WrappedMessageParts parts = ProtobufUtil.splitWrappedMessage(
            ProtobufUtil.toWrappedByteArray(serCtx, game));
      byte[] inner = parts.message();
      // field 777, wire type 0 (varint), value 42
      byte[] innerWithUnknown = Arrays.copyOf(inner, inner.length + 3);
      innerWithUnknown[inner.length] = (byte) 0xC8;
      innerWithUnknown[inner.length + 1] = (byte) 0x30;
      innerWithUnknown[inner.length + 2] = (byte) UNKNOWN_FIELD_VALUE;
      return ProtobufUtil.joinWrappedMessage(parts.typeName(), parts.typeId(), innerWithUnknown);
   }

   private static Long readUnknownField(ImmutableSerializationContext serCtx, byte[] message) throws IOException {
      TagReaderImpl reader = TagReaderImpl.newInstance(serCtx, message);
      int tag;
      while ((tag = reader.readTag()) != 0) {
         if (WireType.getTagFieldNumber(tag) == UNKNOWN_FIELD_NUMBER) {
            return reader.readUInt64();
         }
         reader.skipField(tag);
      }
      return null;
   }
}
