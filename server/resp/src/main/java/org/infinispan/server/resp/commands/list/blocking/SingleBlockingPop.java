package org.infinispan.server.resp.commands.list.blocking;

import java.util.List;

import org.infinispan.server.resp.Resp3Handler;

/**
 * Base class for the blocking pop commands with the {@code key [key ...] timeout} syntax.
 *
 * @param <R> the type of a successful pop result
 */
public abstract class SingleBlockingPop<R> extends AbstractBlockingPop<R> {

   private final boolean head;

   protected SingleBlockingPop(Source<R> source, boolean head, int arity, int firstKeyPos, int lastKeyPos, int steps, long aclMask) {
      super(source, arity, firstKeyPos, lastKeyPos, steps, aclMask);
      this.head = head;
   }

   @Override
   protected PopConfiguration parseArguments(Resp3Handler handler, List<byte[]> arguments) {
      int lastKeyIdx = arguments.size() - 1;
      List<byte[]> filterKeys = arguments.subList(0, lastKeyIdx);
      long timeout = AbstractBlockingPop.parseTimeout(handler, arguments.get(lastKeyIdx));
      if (timeout < 0) {
         return null;
      }

      return new PopConfiguration(head, 1, timeout, filterKeys);
   }
}
