package org.infinispan.client.hotrod.impl.transport.netty;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.List;
import java.util.concurrent.ExecutorService;

import org.infinispan.client.hotrod.DataFormat;
import org.infinispan.client.hotrod.configuration.ClientIntelligence;
import org.infinispan.client.hotrod.configuration.ConfigurationBuilder;
import org.infinispan.client.hotrod.event.impl.ClientListenerNotifier;
import org.infinispan.client.hotrod.impl.consistenthash.SegmentConsistentHash;
import org.infinispan.client.hotrod.impl.operations.AbstractHotRodOperation;
import org.infinispan.client.hotrod.impl.operations.CacheUnmarshaller;
import org.infinispan.client.hotrod.impl.protocol.Codec;
import org.infinispan.client.hotrod.impl.protocol.HotRodConstants;
import org.infinispan.client.hotrod.impl.topology.CacheInfo;
import org.infinispan.commons.time.DefaultTimeService;
import org.infinispan.commons.util.Util;
import org.infinispan.test.AbstractInfinispanTest;
import org.infinispan.test.TestingUtil;
import org.testng.annotations.Test;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.reactivex.rxjava3.core.Flowable;

/**
 * The server decides whether a topology update carries hash metadata from the intelligence it read in the request
 * header, so a response has to be decoded with the intelligence its own request was sent with. With
 * {@link ClientIntelligence#AUTO} the two can differ: a hash aware request already in flight when the cache degrades
 * to {@link ClientIntelligence#BASIC} still comes back with a hash, and a request sent while degraded still comes
 * back without one after a cluster switch restored hash awareness. Decoding either against the cache's current
 * intelligence leaves bytes in the buffer, or takes bytes that belong to the payload, and misaligns every frame
 * after it (ISPN-18126).
 */
@Test(groups = "unit", testName = "client.hotrod.impl.transport.netty.AutoIntelligenceResponseDecodingTest")
public class AutoIntelligenceResponseDecodingTest extends AbstractInfinispanTest {
   private static final InetSocketAddress A = InetSocketAddress.createUnresolved("localhost", 11222);
   private static final InetSocketAddress B = InetSocketAddress.createUnresolved("localhost", 11223);
   private static final short PAYLOAD = 42;

   public void testHashAwareResponseArrivingAfterFallbackIsStillDecodedWithItsHash() {
      Fixture fixture = new Fixture();
      long messageId = fixture.sendRequest(ClientIntelligence.HASH_DISTRIBUTION_AWARE);

      // The cache degrades while the request is in flight
      fixture.degradeToBasic();

      fixture.receiveResponse(messageId, true);

      assertThat(fixture.operation.join())
            .as("the hash the server appended must be consumed, leaving the payload where the decoder expects it")
            .isEqualTo(PAYLOAD);
      assertThat(fixture.dispatcher.getTopologyId("")).isEqualTo(7);
      assertThat(((SegmentConsistentHash) fixture.dispatcher.getConsistentHash("")).getSegmentOwners())
            .as("the hash must be parsed, not skipped")
            .isDeepEqualTo(new SocketAddress[][]{{A}, {B}});
   }

   public void testResponseSentWhileDegradedIsDecodedWithoutHashAfterHashAwarenessIsRestored() {
      Fixture fixture = new Fixture();
      fixture.degradeToBasic();
      long messageId = fixture.sendRequest(ClientIntelligence.BASIC);

      // A cluster switch clears the degradation and the cache is hash aware again before the response arrives
      fixture.restoreHashAwareness();

      fixture.receiveResponse(messageId, false);

      assertThat(fixture.operation.join())
            .as("no hash was asked for, so none may be read out of the payload")
            .isEqualTo(PAYLOAD);
      assertThat(fixture.dispatcher.getConsistentHash("")).isNull();
   }

   private static final class Fixture {
      final OperationDispatcher dispatcher;
      final HeaderDecoder decoder;
      final EmbeddedChannel channel;
      final TestOperation operation = new TestOperation();

      Fixture() {
         ConfigurationBuilder builder = new ConfigurationBuilder();
         builder.addServer().host(A.getHostString()).port(A.getPort());
         builder.clientIntelligence(ClientIntelligence.AUTO);
         dispatcher = new OperationDispatcher(builder.build(), mock(ExecutorService.class), new DefaultTimeService(),
               mock(ClientListenerNotifier.class), null);
         dispatcher.addCacheTopologyInfoIfAbsent("");

         decoder = new HeaderDecoder(builder.build(), dispatcher);
         channel = new EmbeddedChannel(decoder);
         ChannelRecord.set(channel, A);

         OperationChannel operationChannel = mock(OperationChannel.class);
         when(operationChannel.getChannel()).thenReturn(channel);
         when(operationChannel.isAcceptingRequests()).thenReturn(true);
         when(operationChannel.pendingOperationFlowable()).thenReturn(Flowable.empty());
         channel.attr(OperationChannel.OPERATION_CHANNEL_ATTRIBUTE_KEY).set(operationChannel);
         TestingUtil.<java.util.concurrent.ConcurrentMap<SocketAddress, OperationChannel>>extractField(
               dispatcher.getChannelHandler(), "channels").put(A, operationChannel);
      }

      /**
       * Registers the operation and records the intelligence its header carries, the way
       * {@link OperationChannel} does when it writes the request.
       */
      long sendRequest(ClientIntelligence intelligence) {
         assertThat(dispatcher.getClientIntelligence("")).isEqualTo(intelligence);
         long messageId = decoder.registerOperation(operation);
         decoder.recordRequestIntelligence(messageId, intelligence);
         return messageId;
      }

      void degradeToBasic() {
         replaceIntelligence(ClientIntelligence.BASIC);
      }

      void restoreHashAwareness() {
         replaceIntelligence(ClientIntelligence.HASH_DISTRIBUTION_AWARE);
      }

      private void replaceIntelligence(ClientIntelligence intelligence) {
         CacheInfo cacheInfo = dispatcher.getCacheInfo("");
         dispatcher.updateCacheInfo("", cacheInfo.withNewServers(cacheInfo.getTopologyId(), cacheInfo.getServers(),
               intelligence));
         assertThat(dispatcher.getClientIntelligence("")).isEqualTo(intelligence);
      }

      void receiveResponse(long messageId, boolean withHash) {
         ByteBuf buf = Unpooled.buffer();
         buf.writeByte(HotRodConstants.RESPONSE_MAGIC);
         ByteBufUtil.writeVLong(buf, messageId);
         buf.writeByte(HotRodConstants.PUT_RESPONSE);
         buf.writeByte(HotRodConstants.NO_ERROR_STATUS);
         buf.writeByte(1); // a new topology follows
         ByteBufUtil.writeVInt(buf, 7);
         ByteBufUtil.writeVInt(buf, 2);
         for (InetSocketAddress server : List.of(A, B)) {
            ByteBufUtil.writeString(buf, server.getHostString());
            buf.writeShort(server.getPort());
         }
         if (withHash) {
            buf.writeByte(3); // hash function version
            ByteBufUtil.writeVInt(buf, 2); // segments
            for (int member = 0; member < 2; member++) {
               buf.writeByte(1); // owners of this segment
               ByteBufUtil.writeVInt(buf, member);
            }
         }
         buf.writeByte(PAYLOAD);

         channel.writeInbound(buf);
         assertThat(operation).isDone();
      }
   }

   private static final class TestOperation extends AbstractHotRodOperation<Short> {
      @Override
      public Short createResponse(ByteBuf buf, short status, HeaderDecoder decoder, Codec codec,
                                  CacheUnmarshaller unmarshaller) {
         return buf.readUnsignedByte();
      }

      @Override
      public short requestOpCode() {
         return HotRodConstants.PUT_REQUEST;
      }

      @Override
      public short responseOpCode() {
         return HotRodConstants.PUT_RESPONSE;
      }

      @Override
      public int flags() {
         return 0;
      }

      @Override
      public byte[] getCacheNameBytes() {
         return Util.EMPTY_BYTE_ARRAY;
      }

      @Override
      public String getCacheName() {
         return "";
      }

      @Override
      public DataFormat getDataFormat() {
         return DataFormat.builder().build();
      }
   }
}
