package org.infinispan.server.resp.commands.generic;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.infinispan.AdvancedCache;
import org.infinispan.commons.dataconversion.MediaType;
import org.infinispan.server.resp.AclCategory;
import org.infinispan.server.resp.Resp3Handler;
import org.infinispan.server.resp.RespCommand;
import org.infinispan.server.resp.RespRequestHandler;
import org.infinispan.server.resp.commands.Resp3Command;
import org.infinispan.server.resp.serialization.ResponseWriter;

import io.netty.channel.ChannelHandlerContext;

/**
 * PERSIST
 *
 * @see <a href="https://redis.io/commands/persist/">PERSIST</a>
 * @since 15.0
 */
public class PERSIST extends RespCommand implements Resp3Command {
   public PERSIST() {
      super(2, 1, 1, 1, AclCategory.KEYSPACE.mask() | AclCategory.WRITE.mask() | AclCategory.FAST.mask());
   }

   @Override
   public CompletionStage<RespRequestHandler> perform(Resp3Handler handler,
                                                      ChannelHandlerContext ctx,
                                                      List<byte[]> arguments) {
      byte[] keyBytes = arguments.get(0);

      return handler.stageToReturn(persist(handler, keyBytes), ctx, ResponseWriter.INTEGER);
   }

   private static CompletableFuture<Long> persist(Resp3Handler handler, byte[] keyBytes) {
      // The value must be read and written with the storage media type, otherwise collection types, e.g. hashes,
      // are rewritten as plain strings.
      MediaType vmt = handler.cache().getValueDataConversion().getStorageMediaType();
      final AdvancedCache<byte[], Object> acm = handler.typedCache(vmt);
      return acm.getCacheEntryAsync(keyBytes).thenCompose(e -> {
         if (e == null || e.getLifespan() < 0) {
            return EXPIRE.NOT_APPLIED;
         } else {
            return acm.replaceAsync(e.getKey(), e.getValue(), e.getValue())
                  .thenCompose(replaced -> replaced ? EXPIRE.APPLIED : persist(handler, keyBytes));
         }
      });
   }
}
