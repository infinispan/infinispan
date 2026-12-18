package org.infinispan.server.memcached;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;

import org.testng.annotations.Test;

@Test(groups = "unit", testName = "server.memcached.ParseUtilTest")
public class ParseUtilTest {

   public void testWriteLongDigits() {
      // 10^10 is the first value with 11 digits.
      long[] values = {10_000_000_000L, -10_000_000_000L, Long.MAX_VALUE, Long.MIN_VALUE};
      for (long value : values) {
         byte[] encoded = ParseUtil.writeAsciiLong(value);
         assertThat(new String(encoded, StandardCharsets.US_ASCII))
               .as("ASCII encoding of %d", value)
               .isEqualTo(Long.toString(value));
      }
   }
}
