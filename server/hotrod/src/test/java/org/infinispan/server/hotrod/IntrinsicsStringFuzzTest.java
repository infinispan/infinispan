package org.infinispan.server.hotrod;

import org.infinispan.testing.jupiter.tags.Fuzz;

import com.code_intelligence.jazzer.junit.FuzzTest;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

@Fuzz
public class IntrinsicsStringFuzzTest {

   @FuzzTest(maxDuration = "5m")
   void fuzzString(byte[] data) {
      ByteBuf buf = Unpooled.wrappedBuffer(data);
      try {
         Intrinsics.string(buf, 1024);
      } catch (io.netty.handler.codec.TooLongFrameException e) {
         // expected for oversized strings
      } finally {
         buf.release();
      }
   }
}
