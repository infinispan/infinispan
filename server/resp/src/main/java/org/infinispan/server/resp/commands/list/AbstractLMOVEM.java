package org.infinispan.server.resp.commands.list;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import org.infinispan.commons.util.concurrent.CompletableFutures;
import org.infinispan.multimap.impl.EmbeddedMultimapListCache;
import org.infinispan.server.resp.Resp3Handler;
import org.infinispan.server.resp.RespCommand;
import org.infinispan.server.resp.RespUtil;
import org.infinispan.server.resp.commands.ArgumentUtils;
import org.infinispan.server.resp.logging.Log;

/**
 * Shared logic for the {@code LMOVEM} and {@code BLMOVEM} commands: argument parsing and the
 * underlying poll-from-source/push-to-destination operation.
 */
public abstract class AbstractLMOVEM extends RespCommand {
   protected static final byte[] LEFT = "LEFT".getBytes(StandardCharsets.US_ASCII);
   protected static final byte[] RIGHT = "RIGHT".getBytes(StandardCharsets.US_ASCII);
   protected static final byte[] COUNT = "COUNT".getBytes(StandardCharsets.US_ASCII);
   protected static final byte[] EXACTLY = "EXACTLY".getBytes(StandardCharsets.US_ASCII);
   protected static final byte[] OBO = "OBO".getBytes(StandardCharsets.US_ASCII);
   protected static final byte[] BULK = "BULK".getBytes(StandardCharsets.US_ASCII);

   protected AbstractLMOVEM(int arity, long aclMask) {
      super(arity, 1, 2, 1, aclMask);
   }

    /**
     * Parse the shared LMOVEM arguments.
     * Arguments: source destination LEFT|RIGHT LEFT|RIGHT [timeout] [COUNT|EXACTLY count OBO|BULK]
     *
     * @param handler the handler for error responses
     * @param arguments the argument list
     * @param withTimeout whether a timeout argument is present between the directions and the optional block
     * @return parsed config, or null if an error response was written
     */
    protected static LmovemConfig parseArguments(Resp3Handler handler, List<byte[]> arguments, boolean withTimeout) {
      int size = arguments.size();
      int baseArgs = withTimeout ? 5 : 4;
      if (size != baseArgs && size != baseArgs + 3) {
         handler.writer().syntaxError();
         return null;
      }

      byte[] source = arguments.get(0);
      byte[] destination = arguments.get(1);

      Boolean sourceLeft = parseDirection(handler, arguments.get(2));
      if (sourceLeft == null) return null;
      Boolean destLeft = parseDirection(handler, arguments.get(3));
      if (destLeft == null) return null;

      long timeout = 0;
      if (withTimeout) {
         double timeoutSeconds = ArgumentUtils.toDouble(arguments.get(4));
         if (timeoutSeconds < 0) {
            handler.writer().mustBePositive();
            return null;
         }
         if (Double.isNaN(timeoutSeconds)) {
            handler.writer().customError("timeout is not a float or out of range");
            return null;
         }
         // Round up like Redis, so a positive sub-millisecond timeout does not become 0 (block forever).
         double timeoutMillis = Math.ceil(timeoutSeconds * Duration.ofSeconds(1).toMillis());
         // Reject timeouts whose deadline would overflow the nanosecond clock (including +inf).
         if (timeoutMillis > TimeUnit.NANOSECONDS.toMillis(Long.MAX_VALUE)) {
            handler.writer().customError("timeout is out of range");
            return null;
         }
         timeout = (long) timeoutMillis;
      }

      int count = 1;
      boolean exactly = false;
      boolean obo = true;

      if (size == baseArgs + 3) {
         byte[] mode = arguments.get(baseArgs);
         if (RespUtil.isAsciiBytesEquals(COUNT, mode)) {
            exactly = false;
         } else if (RespUtil.isAsciiBytesEquals(EXACTLY, mode)) {
            exactly = true;
         } else {
            handler.writer().syntaxError();
            return null;
         }

         try {
            count = ArgumentUtils.toInt(arguments.get(baseArgs + 1));
         } catch (NumberFormatException e) {
            handler.writer().syntaxError();
            return null;
         }

         if (count <= 0) {
            handler.writer().mustBePositive("count");
            return null;
         }

         byte[] ordering = arguments.get(baseArgs + 2);
         if (RespUtil.isAsciiBytesEquals(OBO, ordering)) {
            obo = true;
         } else if (RespUtil.isAsciiBytesEquals(BULK, ordering)) {
            obo = false;
         } else {
            handler.writer().syntaxError();
            return null;
         }
      }

      return new LmovemConfig(source, destination, sourceLeft, destLeft, count, exactly, obo, timeout);
   }

   private static Boolean parseDirection(Resp3Handler handler, byte[] direction) {
      if (RespUtil.isAsciiBytesEquals(LEFT, direction)) return true;
      if (RespUtil.isAsciiBytesEquals(RIGHT, direction)) return false;
      handler.writer().syntaxError();
      return null;
   }

   /**
    * Execute the LMOVEM operation: poll from source, push to destination.
    *
    * <p>A source that is not a list fails the returned stage with WRONGTYPE.</p>
    *
    * @param command the command name, used in the consistency log message
    * @param emlc    the list multimap holding source and destination
    * @param config  the parsed move arguments
    * @return a stage that completes with the moved elements, or null if nothing was moved
    */
   public static CompletionStage<Collection<byte[]>> executeLmovem(String command, EmbeddedMultimapListCache<byte[], byte[]> emlc, LmovemConfig config) {
       return executeLmovem(command, emlc, config, true);
   }

   /**
    * Execute the LMOVEM operation, poll from source, push to destination. A destination that is not a list always
    * fails the returned stage with WRONGTYPE. When source and destination are the same key, that key follows the
    * source rule.
    *
    * @param command        the command name, used in the consistency log message
    * @param listMultimap   the list multimap holding source and destination
    * @param config         the parsed move arguments
    * @param failSourceType whether a source that is not a list fails the stage with WRONGTYPE; when false, it is
    *                       treated as empty and the stage completes with null
    * @return a stage that completes with the moved elements, or null if nothing was moved
    */
   public static CompletionStage<Collection<byte[]>> executeLmovem(
         String command,
         EmbeddedMultimapListCache<byte[], byte[]> listMultimap,
         LmovemConfig config,
         boolean failSourceType
   ) {

      boolean sameList = Arrays.equals(config.source(), config.destination());
      if (!sameList) {
         Log.SERVER.lmoveConsistencyMessage(command);
      }

      // Same-list, count=1 optimization (like LMOVE)
      if (sameList && config.count() == 1) {
         CompletionStage<byte[]> singleResult;
         if (config.sourceLeft() && config.destLeft()) {
            singleResult = listMultimap.index(config.source(), 0);
         } else if (!config.sourceLeft() && !config.destLeft()) {
            singleResult = listMultimap.index(config.source(), -1);
         } else {
            singleResult = listMultimap.rotate(config.source(), config.sourceLeft());
         }
         CompletionStage<Collection<byte[]>> result =
               singleResult.thenApply(element -> element == null ? null : List.of(element));
         return failSourceType ? result : nullOnWrongType(result);
      }

      // For different lists, validate the destination type before polling from the source so that
      // a wrong-type destination does not leave the source partially modified.
      CompletionStage<?> precheck = sameList
            ? CompletableFutures.completedNull()
            : listMultimap.get(config.destination());

      return precheck.thenCompose(ignore -> pollThenOffer(listMultimap, config, failSourceType));
   }

   /**
    * Turns a WRONGTYPE failure of the given stage into a null result. Every other outcome passes through unchanged.
    *
    * @param stage the stage reading the source list
    * @param <T>   the stage's result type
    * @return a stage that completes with null when {@code stage} fails with WRONGTYPE, and like {@code stage} otherwise
    */
   private static <T> CompletionStage<T> nullOnWrongType(CompletionStage<T> stage) {
      return stage.exceptionallyCompose(t -> RespUtil.isWrongTypeError(t)
            ? CompletableFutures.completedNull()
            : CompletableFuture.failedFuture(t));
   }

   private static CompletionStage<Collection<byte[]>> pollThenOffer(
         EmbeddedMultimapListCache<byte[], byte[]> listMultimap,
         LmovemConfig config,
         boolean failSourceType
   ) {

      long minSize = config.exactly() ? config.count() : 0;
      CompletionStage<Collection<byte[]>> pollStage =
            listMultimap.poll(config.source(), config.count(), config.sourceLeft(), minSize);
      if (!failSourceType)
         pollStage = nullOnWrongType(pollStage);

      return pollStage.thenCompose(polled -> {
         if (polled == null || polled.isEmpty()) return CompletableFutures.completedNull();

         List<byte[]> elements = new ArrayList<>(polled);

         // BULK + RIGHT pop: reverse to restore source order
         if (!config.obo() && !config.sourceLeft()) {
            Collections.reverse(elements);
         }

         CompletionStage<Void> offerStage;
         if (config.destLeft()) {
            if (config.obo()) {
               offerStage = listMultimap.offerFirst(config.destination(), elements);
            } else {
               // BULK LEFT: reverse for offerFirst so destination preserves source order
               List<byte[]> reversed = new ArrayList<>(elements);
               Collections.reverse(reversed);
               offerStage = listMultimap.offerFirst(config.destination(), reversed);
            }
         } else {
            offerStage = listMultimap.offerLast(config.destination(), elements);
         }

         return offerStage.thenApply(v -> {
            if (config.obo() && config.destLeft()) {
               // OBO LEFT: offerFirst reversed the order, return destination order
               List<byte[]> result = new ArrayList<>(elements);
               Collections.reverse(result);
               return result;
            }
            return elements;
         });
      });
   }

   public record LmovemConfig(byte[] source, byte[] destination, boolean sourceLeft, boolean destLeft, int count,
                              boolean exactly, boolean obo, long timeout) {
   }
}
