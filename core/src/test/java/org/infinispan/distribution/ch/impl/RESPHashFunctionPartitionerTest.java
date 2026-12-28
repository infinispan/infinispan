package org.infinispan.distribution.ch.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;

import org.infinispan.commons.hash.CRC16;
import org.infinispan.commons.marshall.WrappedByteArray;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Tests the hash tag support of {@link RESPHashFunctionPartitioner}.
 *
 * @see <a href="https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/#hash-tags">RESP hash tags</a>
 */
@Test(groups = "unit", testName = "distribution.ch.impl.RESPHashFunctionPartitionerTest")
public class RESPHashFunctionPartitionerTest {

   private static final int SLOT_MASK = 0x3FFF;

   private final RESPHashFunctionPartitioner partitioner = RESPHashFunctionPartitioner.instance(16384);

   @DataProvider(name = "keys")
   protected Object[][] keys() {
      return new Object[][]{
            // The examples from the specification.
            {"{user1000}.following", "user1000"},
            {"{user1000}.followers", "user1000"},
            {"foo{}{bar}", "foo{}{bar}"},
            {"foo{{bar}}zap", "{bar"},
            {"foo{bar}{zap}", "bar"},
            // Tag anywhere in the key.
            {"prefix{tag}", "tag"},
            {"pre{tag}post", "tag"},
            {"{a}", "a"},
            // No tag at all.
            {"key", "key"},
            {"", ""},
            // Unclosed or empty tags hash the whole key.
            {"{", "{"},
            {"}", "}"},
            {"{}", "{}"},
            {"{key", "{key"},
            {"key}", "key}"},
            {"}{", "}{"},
            {"}key{", "}key{"},
            {"{}key", "{}key"},
            {"key{}", "key{}"},
            // A closing brace before the opening one is ignored.
            {"}{tag}", "tag"},
            // Only the first opening brace is considered.
            {"{{}", "{"},
            {"{{}}", "{"},
            {"{}{tag}", "{}{tag}"},
            // Non ASCII content inside the tag.
            {"{ключ}.value", "ключ"},
      };
   }

   @Test(dataProvider = "keys")
   public void testHashTag(String key, String hashed) {
      byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
      int expected = CRC16.getInstance().hash(hashed.getBytes(StandardCharsets.UTF_8)) & SLOT_MASK;
      assertEquals(expected, partitioner.getHashForKey(keyBytes), key);
      assertEquals(expected, partitioner.getHashForKey(new WrappedByteArray(keyBytes)), key);
      assertEquals(expected, partitioner.getSegment(keyBytes), key);
      assertEquals(expected, partitioner.getSegment(new WrappedByteArray(keyBytes)), key);
   }

   public void testKeysWithoutTagUnchanged() {
      for (int i = 0; i < 1000; i++) {
         byte[] key = ("key" + i).getBytes(StandardCharsets.US_ASCII);
         assertEquals(CRC16.getInstance().hash(key) & SLOT_MASK, partitioner.getHashForKey(key));
      }
   }

   public void testKeysSharingTagColocate() {
      for (int segments = 2; segments <= 16384; segments <<= 1) {
         RESPHashFunctionPartitioner p = RESPHashFunctionPartitioner.instance(segments);
         for (int i = 0; i < 100; i++) {
            String tag = "tag" + i;
            int segment = p.getSegment(tag.getBytes(StandardCharsets.US_ASCII));
            assertTrue(segment >= 0 && segment < segments);
            for (String key : new String[]{"{" + tag + "}", "{" + tag + "}.a", "x{" + tag + "}y", "{" + tag + "}{other}"}) {
               assertEquals(segment, p.getSegment(key.getBytes(StandardCharsets.US_ASCII)), key);
            }
         }
      }
   }

   public void testBinaryKeys() {
      byte[] key = {(byte) 0xFF, '{', 0, (byte) 0x80, '}', 1};
      int expected = CRC16.getInstance().hash(new byte[]{0, (byte) 0x80}) & SLOT_MASK;
      assertEquals(expected, partitioner.getHashForKey(key));
   }

   public void testNonByteKeysUseHashFunction() {
      Object key = "{user1000}.following";
      assertEquals(CRC16.getInstance().hash(key) & SLOT_MASK, partitioner.getHashForKey(key));
      assertEquals(CRC16.getInstance().hash(42) & SLOT_MASK, partitioner.getHashForKey(42));
   }
}
