package org.infinispan.commons.dataconversion.internal;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

public class JsonTest {

   @Test
   public void testPlainJson() {
      Json json = Json.read("{\"a\": 1}");
      assertEquals(1, json.at("a").asInteger());
   }

   @Test
   public void testSingleLineComment() {
      String jsonc = "{\n // comment\n \"a\": 1 \n}";
      Json json = assertDoesNotThrow(() -> Json.read(jsonc));
      assertEquals(1, json.at("a").asInteger());
   }

   @Test
   public void testBlockComment() {
      Json json = assertDoesNotThrow(() -> Json.read("{\"a\": 1 /* block comment */ }"));
      assertEquals(1, json.at("a").asInteger());
   }

   @Test
   public void testLeadingAndTrailingComments() {
      Json leading = assertDoesNotThrow(() -> Json.read("// leading comment\n{\"a\":1}"));
      assertEquals(1, leading.at("a").asInteger());

      Json trailing = assertDoesNotThrow(() -> Json.read("{\"a\":1} // trailing comment"));
      assertEquals(1, trailing.at("a").asInteger());
   }

   @Test
   public void testCommentInsideArray() {
      Json json = assertDoesNotThrow(() -> Json.read("[1, /* comment */ 2, // comment\n 3]"));
      assertEquals(3, json.asJsonList().size());
      assertEquals(1, json.at(0).asInteger());
      assertEquals(3, json.at(2).asInteger());
   }

   @Test
   public void testCommentLikeInsideString() {
      Json json = assertDoesNotThrow(() -> Json.read("{\"a\": \"// not a comment\"}"));
      assertEquals("// not a comment", json.at("a").asString());
      Json json2 = assertDoesNotThrow(() -> Json.read("{\"a\": \"/* not a comment */\"}"));
      assertEquals("/* not a comment */", json2.at("a").asString());
   }

   @Test
   public void testTrailingCommaObject() {
      Json json = assertDoesNotThrow(() -> Json.read("{\"a\": 1,}"));
      assertEquals(1, json.at("a").asInteger());
   }

   @Test
   public void testTrailingCommaArray() {
      Json json = assertDoesNotThrow(() -> Json.read("[1,2,3,]"));
      assertEquals(3, json.asJsonList().size());
      assertEquals(3, json.at(2).asInteger());
   }

   @Test
   public void testTrailingCommaMultiProp() {
      Json json = assertDoesNotThrow(() -> Json.read("{\"a\":1, \"b\":2,}"));
      assertEquals(1, json.at("a").asInteger());
      assertEquals(2, json.at("b").asInteger());
   }

   @Test
   public void testTrailingCommaWithComments() {
      Json json = assertDoesNotThrow(() -> Json.read("{\"a\": 1, /* comment */ }"));
      assertEquals(1, json.at("a").asInteger());

      Json json2 = assertDoesNotThrow(() -> Json.read("[1,2, /*comment*/]"));
      assertEquals(2, json2.asJsonList().size());

      Json json3 = assertDoesNotThrow(() -> Json.read("{\n\"a\": 1, // comment\n}"));
      assertEquals(1, json3.at("a").asInteger());
   }

   @Test
   public void testNestedTrailingCommas() {
      Json json = assertDoesNotThrow(() -> Json.read("{\"a\": {\"b\": 1,},}"));
      assertEquals(1, json.at("a").at("b").asInteger());

      Json arr = assertDoesNotThrow(() -> Json.read("[1, [2,],]"));
      assertEquals(2, arr.asJsonList().size());
      assertEquals(2, arr.at(1).at(0).asInteger());
   }

   @Test
   public void testJsoncFullExample() {
      String jsonc = "{\n // comment\n \"a\": 1, // trailing comma with comment\n \"b\": [1, 2, /* comment */ 3,]\n}";
      Json json = assertDoesNotThrow(() -> Json.read(jsonc));
      assertEquals(1, json.at("a").asInteger());
      assertEquals(3, json.at("b").asJsonList().size());
   }

   @Test
   public void testInvalidTrailingCommas() {
      assertThrows(Json.MalformedJsonException.class, () -> Json.read("[,]"));
      assertThrows(Json.MalformedJsonException.class, () -> Json.read("{,}"));
      assertThrows(Json.MalformedJsonException.class, () -> Json.read("{\"a\":1,,}"));
      assertThrows(Json.MalformedJsonException.class, () -> Json.read("[1,,2]"));
      assertThrows(Json.MalformedJsonException.class, () -> Json.read("[1,,]"));
   }

   @Test
   public void testEmptyObjectAndArrayStillValid() {
      Json emptyObject = assertDoesNotThrow(() -> Json.read("{}"));
      assertTrue(emptyObject.isObject());
      assertTrue(emptyObject.asJsonMap().isEmpty());
      Json emptyArray = assertDoesNotThrow(() -> Json.read("[]"));
      assertTrue(emptyArray.isArray());
      assertTrue(emptyArray.asJsonList().isEmpty());
   }

   @Test
   public void testTrailingContentIsRejected() {
      assertThrows(Json.MalformedJsonException.class, () -> Json.read("{} trailing"));
      assertThrows(Json.MalformedJsonException.class, () -> Json.read("[] 123"));
      assertThrows(Json.MalformedJsonException.class, () -> Json.read("{} {}"));
      // trailing whitespace and comments are allowed
      assertDoesNotThrow(() -> Json.read("{} // comment"));
      assertDoesNotThrow(() -> Json.read("{} /* comment */"));
      assertDoesNotThrow(() -> Json.read("[]   \n  "));
   }
}
