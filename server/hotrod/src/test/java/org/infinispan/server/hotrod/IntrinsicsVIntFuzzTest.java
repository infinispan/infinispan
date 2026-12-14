package org.infinispan.server.hotrod;

import org.infinispan.testing.jupiter.tags.Fuzz;

import com.code_intelligence.jazzer.junit.FuzzTest;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

@Fuzz
public class IntrinsicsVIntFuzzTest {

   @FuzzTest(maxDuration = "5m")
   void fuzzVInt(byte[] data) {
      ByteBuf buf = Unpooled.wrappedBuffer(data);
      try {
         Intrinsics.vInt(buf);
      } finally {
         buf.release();
      }
   }
}
