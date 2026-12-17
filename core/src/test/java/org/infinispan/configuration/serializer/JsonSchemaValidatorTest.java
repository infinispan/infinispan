package org.infinispan.configuration.serializer;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.infinispan.commons.dataconversion.internal.Json;
import org.infinispan.test.AbstractInfinispanTest;
import org.testng.annotations.Test;

/**
 * Checks that {@link JsonSchemaValidator} enforces {@code unevaluatedProperties: false}, which the core schema uses to
 * reject misspelled properties in cache and store definitions.
 */
@Test(groups = "unit", testName = "configuration.serializer.JsonSchemaValidatorTest")
public class JsonSchemaValidatorTest extends AbstractInfinispanTest {

   private static final String SCHEMA = JsonSchemaValidator.currentCoreSchema();

   public void testLocalCacheWithKnownPropertiesIsValid() {
      Json document = cache("local-cache", Json.object()
            .set("statistics", true)
            .set("simple-cache", false));
      assertThatCode(() -> JsonSchemaValidator.validate(document, SCHEMA)).doesNotThrowAnyException();
   }

   public void testLocalCacheWithMisspelledPropertyIsRejected() {
      Json document = cache("local-cache", Json.object().set("satistics", true));
      assertThatThrownBy(() -> JsonSchemaValidator.validate(document, SCHEMA))
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("'satistics'")
            .hasMessageContaining("/infinispan/cache-container/caches/test/local-cache");
   }

   public void testDistributedCacheWithPropertiesFromEveryAllOfBranchIsValid() {
      Json document = cache("distributed-cache", Json.object()
            .set("statistics", true)
            .set("mode", "SYNC")
            .set("owners", "2"));
      assertThatCode(() -> JsonSchemaValidator.validate(document, SCHEMA)).doesNotThrowAnyException();
   }

   public void testDistributedCacheWithMisspelledPropertyIsRejected() {
      Json document = cache("distributed-cache", Json.object()
            .set("mode", "SYNC")
            .set("ownres", "2"));
      assertThatThrownBy(() -> JsonSchemaValidator.validate(document, SCHEMA))
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("'ownres'");
   }

   public void testFileStoreWithMisspelledPropertyIsRejected() {
      Json valid = cache("local-cache", Json.object()
            .set("persistence", Json.object().set("file-store", Json.object().set("path", "data"))));
      assertThatCode(() -> JsonSchemaValidator.validate(valid, SCHEMA)).doesNotThrowAnyException();

      Json invalid = cache("local-cache", Json.object()
            .set("persistence", Json.object().set("file-store", Json.object().set("pth", "data"))));
      assertThatThrownBy(() -> JsonSchemaValidator.validate(invalid, SCHEMA))
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("'pth'")
            .hasMessageContaining("/persistence/file-store");
   }

   public void testMisspelledPropertyInYamlIsRejected() {
      String yaml = """
            infinispan:
              cacheContainer:
                caches:
                  test:
                    localCache:
                      satistics: true
            """;
      assertThatThrownBy(() -> JsonSchemaValidator.validateYamlString(yaml, SCHEMA))
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("'satistics'");
   }

   private static Json cache(String cacheType, Json cacheConfiguration) {
      return Json.object().set("infinispan", Json.object()
            .set("cache-container", Json.object()
                  .set("caches", Json.object()
                        .set("test", Json.object().set(cacheType, cacheConfiguration)))));
   }
}
