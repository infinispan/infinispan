package org.infinispan.server.memcached;

import org.infinispan.testing.jupiter.tags.Fuzz;

import com.code_intelligence.jazzer.junit.FuzzTest;

@Fuzz
public class ParseUtilFuzzTest {

   @FuzzTest(maxDuration = "5m")
   void fuzzReadLong(byte[] data) {
      try {
         ParseUtil.readLong(data);
      } catch (NumberFormatException e) {
         // expected for invalid input
      }
   }
}
