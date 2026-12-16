package org.infinispan.commons.util;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;

public class UriUtilsTest {

   @Test
   public void testDecode() {
      assertEquals("p@ssw:rd", UriUtils.decode("p%40ssw%3Ard"));
      assertEquals("p&x=secret", UriUtils.decode("p%26x%3Dsecret"));
      assertEquals("UTF-8: pässword", UriUtils.decode("UTF-8: p%C3%A4ssword"));
      assertEquals("unescaped", UriUtils.decode("unescaped"));
      assertNull(UriUtils.decode((String) null));
   }

   @Test
   public void testDecodeDoesNotTreatPlusAsSpace() {
      assertEquals("p+ss", UriUtils.decode("p+ss"));
      assertEquals("p ss", UriUtils.decode("p%20ss"));
      assertEquals("p+ ss", UriUtils.decode("p+%20ss"));
   }

   @Test
   public void testDecodeArray() {
      assertArrayEquals(new String[]{"admin", "p@ss"}, UriUtils.decode(new String[]{"admin", "p%40ss"}));
      assertArrayEquals(new String[0], UriUtils.decode(new String[0]));
   }
}
