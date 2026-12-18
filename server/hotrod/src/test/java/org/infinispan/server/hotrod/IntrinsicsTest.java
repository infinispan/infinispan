package org.infinispan.server.hotrod;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.testng.annotations.Test;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.TooLongFrameException;

@Test(groups = "unit", testName = "server.hotrod.IntrinsicsTest")
public class IntrinsicsTest {

   // A 5-byte vint with the sign bit set decodes to -1, followed by a few payload bytes.
   private static final byte[] NEGATIVE_LENGTH = {(byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x0F, 'a', 'b', 'c'};

   // A complete 5-byte vint that decodes to Integer.MIN_VALUE, followed by a few payload bytes.
   private static final byte[] MIN_VALUE_LENGTH = {(byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x08, 'a', 'b', 'c'};

   // A vint cut after two continuation bytes, as when the rest of the frame has not arrived yet.
   private static final byte[] INCOMPLETE_LENGTH = {(byte) 0x80, (byte) 0x80};

   public void testStringNegativeLength() {
      ByteBuf buf = Unpooled.wrappedBuffer(NEGATIVE_LENGTH);
      try {
         // The decoder closes the connection on TooLongFrameException, since the stream can't be parsed further.
         assertThatThrownBy(() -> Intrinsics.string(buf, 1024))
               .as("A negative string length is rejected as a malformed frame")
               .isInstanceOf(TooLongFrameException.class);
      } finally {
         buf.release();
      }
   }

   public void testArrayNegativeLength() {
      ByteBuf buf = Unpooled.wrappedBuffer(NEGATIVE_LENGTH);
      try {
         assertThatThrownBy(() -> Intrinsics.array(buf, 1024))
               .as("A negative array length is rejected as a malformed frame")
               .isInstanceOf(TooLongFrameException.class);
      } finally {
         buf.release();
      }
   }

   public void testArrayMinValueLength() {
      ByteBuf buf = Unpooled.wrappedBuffer(MIN_VALUE_LENGTH);
      try {
         // Integer.MIN_VALUE is also the "incomplete vint" sentinel, but here the vint is complete.
         assertThatThrownBy(() -> Intrinsics.array(buf, 1024))
               .as("A complete vint decoding to Integer.MIN_VALUE is rejected as a malformed frame")
               .isInstanceOf(TooLongFrameException.class);
      } finally {
         buf.release();
      }
   }

   public void testStringMinValueLength() {
      ByteBuf buf = Unpooled.wrappedBuffer(MIN_VALUE_LENGTH);
      try {
         assertThatThrownBy(() -> Intrinsics.string(buf, 1024))
               .as("A complete vint decoding to Integer.MIN_VALUE is rejected as a malformed frame")
               .isInstanceOf(TooLongFrameException.class);
      } finally {
         buf.release();
      }
   }

   public void testArrayIncompleteLength() {
      ByteBuf buf = Unpooled.wrappedBuffer(INCOMPLETE_LENGTH);
      try {
         assertThat(Intrinsics.array(buf, 1024))
               .as("An incomplete length waits for more bytes")
               .isNull();
         assertThat(buf.readerIndex())
               .as("The length bytes are read again once more bytes arrive")
               .isZero();
      } finally {
         buf.release();
      }
   }

   public void testStringIncompleteLength() {
      ByteBuf buf = Unpooled.wrappedBuffer(INCOMPLETE_LENGTH);
      try {
         assertThat(Intrinsics.string(buf, 1024))
               .as("An incomplete length waits for more bytes")
               .isNull();
         assertThat(buf.readerIndex())
               .as("The length bytes are read again once more bytes arrive")
               .isZero();
      } finally {
         buf.release();
      }
   }
}
