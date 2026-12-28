package org.infinispan.server.resp.commands.cluster;

import java.util.List;
import java.util.concurrent.CompletionStage;

import org.infinispan.distribution.ch.impl.RESPHashFunctionPartitioner;
import org.infinispan.security.AuthorizationPermission;
import org.infinispan.server.resp.AclCategory;
import org.infinispan.server.resp.Resp3Handler;
import org.infinispan.server.resp.RespCommand;
import org.infinispan.server.resp.RespRequestHandler;
import org.infinispan.server.resp.commands.Resp3Command;

import io.netty.channel.ChannelHandlerContext;

/**
 * CLUSTER KEYSLOT
 * <p>
 * Returns the slot a key is mapped to. Useful for debugging.
 * </p>
 * <p>
 * Hash tags are taken into account, so the returned slot always matches the routing of the key.
 * </p>
 *
 * @see <a href="https://redis.io/commands/cluster-keyslot/">CLUSTER KEYSLOT</a>
 * @since 15.0
 */
public class KEYSLOT extends RespCommand implements Resp3Command {

   public KEYSLOT() {
      super(3, 0, 0, 0, AclCategory.SLOW.mask());
   }

   @Override
   public CompletionStage<RespRequestHandler> perform(Resp3Handler handler, ChannelHandlerContext ctx, List<byte[]> arguments) {
      handler.checkPermission(AuthorizationPermission.ADMIN);
      if (handler.cache().getDistributionManager() == null) {
         handler.writer().customError("This instance has cluster support disabled");
         return handler.myStage();
      }

      // Shares the slot computation with RESPHashFunctionPartitioner, including hash tags, so the result always
      // matches the routing of the key. The cache KeyPartitioner component cannot be used directly because it is
      // wrapped, e.g., by KeyPartitionerDelegate.
      int slot = RESPHashFunctionPartitioner.keySlot(arguments.get(1));
      handler.writer().integers(slot);
      return handler.myStage();
   }
}
