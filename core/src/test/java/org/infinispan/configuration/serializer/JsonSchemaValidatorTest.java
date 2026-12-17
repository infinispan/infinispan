package org.infinispan.configuration.serializer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Set;

import org.infinispan.commons.dataconversion.internal.Json;
import org.infinispan.test.AbstractInfinispanTest;
import org.testng.annotations.Test;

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

   public void testLeftoverPropertiesAreValidatedAgainstUnevaluatedPropertiesSchema() {
      Json schema = Json.read("""
            {
              "type": "object",
              "properties": { "known": { "type": "string" } },
              "unevaluatedProperties": { "type": "string" }
            }
            """);
      assertThat(check(schema, Json.read("{\"known\": \"a\", \"extra\": \"b\"}"))).isEmpty();
      assertThat(check(schema, Json.read("{\"known\": \"a\", \"extra\": 5}")))
            .singleElement().asString()
            .contains("'extra'")
            .contains("unevaluatedProperties schema");
   }

   public void testPropertiesEvaluatedByIfFollowJsonSchemaRules() {
      Json schema = Json.read("""
            {
              "type": "object",
              "if": { "properties": { "foo": { "enum": ["then"] } }, "required": ["foo"] },
              "then": { "properties": { "bar": { "type": "string" } } },
              "unevaluatedProperties": false
            }
            """);
      assertThat(check(schema, Json.read("{\"foo\": \"then\", \"bar\": \"b\"}"))).isEmpty();
      assertThat(check(schema, Json.read("{\"foo\": \"then\", \"bar\": \"b\", \"baz\": \"z\"}")))
            .singleElement().asString().contains("'baz'");
      assertThat(check(schema, Json.read("{\"foo\": \"else\"}")))
            .singleElement().asString().contains("'foo'");
   }

   private static Set<String> check(Json schema, Json document) {
      return new JsonSchemaValidator.UnevaluatedPropertiesCheck(schema).check(document);
   }

   private static Json cache(String cacheType, Json cacheConfiguration) {
      return Json.object().set("infinispan", Json.object()
            .set("cache-container", Json.object()
                  .set("caches", Json.object()
                        .set("test", Json.object().set(cacheType, cacheConfiguration)))));
   }
}
