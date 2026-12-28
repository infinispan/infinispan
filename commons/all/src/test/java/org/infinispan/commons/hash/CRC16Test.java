package org.infinispan.commons.hash;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Random;

import org.junit.jupiter.api.Test;

public class CRC16Test {

   private final CRC16 crc16 = CRC16.getInstance();

   @Test
   public void testReferenceValue() {
      // See: https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/#appendix-a-crc16-reference-implementation-in-ansi-c
      byte[] bytes = "123456789".getBytes(StandardCharsets.US_ASCII);
      assertEquals(0x31C3, crc16.hash(bytes));
      assertEquals(0x31C3, crc16.hash(bytes, 0, bytes.length));
   }

   @Test
   public void testRangeMatchesCopy() {
      Random random = new Random(42);
      for (int i = 0; i < 10_000; i++) {
         byte[] bytes = new byte[random.nextInt(64) + 1];
         random.nextBytes(bytes);
         int offset = random.nextInt(bytes.length + 1);
         int length = random.nextInt(bytes.length - offset + 1);
         byte[] copy = Arrays.copyOfRange(bytes, offset, offset + length);
         assertEquals(crc16.hash(copy), crc16.hash(bytes, offset, length),
               "Mismatch for offset=" + offset + ", length=" + length);
      }
   }

   @Test
   public void testEmptyRange() {
      assertEquals(0, crc16.hash(new byte[0]));
      assertEquals(0, crc16.hash(new byte[]{1, 2, 3}, 3, 0));
   }

   @Test
   public void testInvalidRange() {
      byte[] bytes = new byte[4];
      assertThrows(IndexOutOfBoundsException.class, () -> crc16.hash(bytes, -1, 2));
      assertThrows(IndexOutOfBoundsException.class, () -> crc16.hash(bytes, 0, -1));
      assertThrows(IndexOutOfBoundsException.class, () -> crc16.hash(bytes, 3, 2));
      assertThrows(IndexOutOfBoundsException.class, () -> crc16.hash(bytes, 5, 0));
   }
}
