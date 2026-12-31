package org.infinispan.commons.marshall;

import java.io.IOException;

import org.infinispan.testing.jupiter.tags.Fuzz;

import com.code_intelligence.jazzer.junit.FuzzTest;

@Fuzz
public class ProtoStreamMarshallerFuzzTest {

   private static final ProtoStreamMarshaller marshaller = new ProtoStreamMarshaller();

   @FuzzTest
   void fuzzObjectFromByteBuffer(byte[] data) {
      try {
         marshaller.objectFromByteBuffer(data, 0, data.length);
      } catch (IOException | ClassNotFoundException | IllegalStateException e) {
         //  expected for malformed input
      }
   }
}
