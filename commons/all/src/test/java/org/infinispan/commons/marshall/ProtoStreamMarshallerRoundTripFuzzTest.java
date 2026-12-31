package org.infinispan.commons.marshall;

import org.infinispan.testing.jupiter.tags.Fuzz;

import com.code_intelligence.jazzer.api.FuzzedDataProvider;
import com.code_intelligence.jazzer.junit.FuzzTest;

@Fuzz
public class ProtoStreamMarshallerRoundTripFuzzTest {

   private static final ProtoStreamMarshaller marshaller = new ProtoStreamMarshaller();

   @FuzzTest
   void fuzzRoundTrip(FuzzedDataProvider data) throws Exception {
      String value = data.consumeRemainingAsString();
      if (value.isEmpty()) return;

      byte[] encoded = marshaller.objectToByteBuffer(value);
      Object decoded = marshaller.objectFromByteBuffer(encoded);
      if (!value.equals(decoded)) {
         throw new AssertionError("Roundtrip failed: input=" + value + " output=" + decoded);
      }
   }
}
