package org.infinispan.server.resp.commands.connection;

import static org.infinispan.server.resp.RespUtil.ascii;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletionStage;
import java.util.function.Predicate;

import org.infinispan.commons.util.GlobMatcher;
import org.infinispan.server.resp.AclCategory;
import org.infinispan.server.resp.Resp3Handler;
import org.infinispan.server.resp.RespCommand;
import org.infinispan.server.resp.RespRequestHandler;
import org.infinispan.server.resp.RespUtil;
import org.infinispan.server.resp.commands.Commands;
import org.infinispan.server.resp.commands.Resp3Command;
import org.infinispan.server.resp.serialization.JavaObjectSerializer;
import org.infinispan.server.resp.serialization.Resp3Type;
import org.infinispan.server.resp.serialization.ResponseWriter;

import io.netty.channel.ChannelHandlerContext;

/**
 * COMMAND
 *
 * @see <a href="https://redis.io/commands/command/">COMMAND</a>
 * @since 14.0
 */
public class COMMAND extends RespCommand implements Resp3Command {
   public static final String NAME = "COMMAND";
   private static final byte[] FILTERBY = "FILTERBY".getBytes(StandardCharsets.US_ASCII);
   private static final byte[] PATTERN = "PATTERN".getBytes(StandardCharsets.US_ASCII);
   private static final byte[] ACLCAT = "ACLCAT".getBytes(StandardCharsets.US_ASCII);
   private static final byte[] MODULE = "MODULE".getBytes(StandardCharsets.US_ASCII);

   private static final JavaObjectSerializer<Object> SERIALIZER = (ignore, writer) -> {
      List<RespCommand> commands = Commands.all();
      writer.arrayStart(commands.size());
      for (RespCommand command : commands) {
         writer.arrayNext();
         describeCommand(command, writer);
      }
      writer.arrayEnd();
   };

   public COMMAND() {
      super(NAME, -1, 0, 0, 0, AclCategory.SLOW.mask() | AclCategory.CONNECTION.mask());
   }

   @Override
   public CompletionStage<RespRequestHandler> perform(Resp3Handler handler,
                                                      ChannelHandlerContext ctx,
                                                      List<byte[]> arguments) {
      ResponseWriter writer = handler.writer();
      if (arguments.isEmpty()) {
         // If we ever support a command that isn't ASCII this will need to change
         writer.write(SERIALIZER);
      } else {
         String subcommand = ascii(arguments.get(0)).toUpperCase();
         switch (subcommand) {
            case "COUNT":
               writer.integers(Commands.all().size());
               break;
            case "INFO":
               if (arguments.size() == 1) {
                  // print them all
                  writer.write(SERIALIZER);
               } else {
                  writer.arrayStart(arguments.size() - 1);
                  for (int i = 1; i < arguments.size(); i++) {
                     RespCommand command = RespCommand.fromString(ascii(arguments.get(i)));
                     if (command == null) {
                        writer.nulls();
                     } else {
                        describeCommand(command, writer);
                     }
                  }
                  writer.arrayEnd();
               }
               break;
            case "LIST":
               listCommands(arguments, writer);
               break;
            default:
               // this will also catch any unimplemented subcommands such as DOCS, GETKEYS, GETKEYSANDFLAGS
               writer.customError("unknown subcommand '" + subcommand + "'. Try COMMAND HELP.");
               break;
         }
      }
      return handler.myStage();
   }

   private static void listCommands(List<byte[]> arguments, ResponseWriter writer) {
      Predicate<RespCommand> filter;
      if (arguments.size() == 1) {
         filter = c -> true;
      } else if (arguments.size() == 4 && matchesKeyword(FILTERBY, arguments.get(1))) {
         byte[] type = arguments.get(2);
         byte[] value = arguments.get(3);
         if (matchesKeyword(PATTERN, type)) {
            // Matching is case-insensitive. Work on the raw bytes so that non-ASCII
            // bytes are not turned into the '?' wildcard by a String conversion.
            toLowerAscii(value);
            filter = c -> GlobMatcher.match(value, commandName(c).getBytes(StandardCharsets.US_ASCII));
         } else if (matchesKeyword(ACLCAT, type)) {
            AclCategory category = aclCategory(ascii(value));
            filter = category == null ? c -> false : c -> category.matches(c.aclMask());
         } else if (matchesKeyword(MODULE, type)) {
            // ReJSON is the only module advertised by MODULE LIST, and its commands are built in
            filter = "ReJSON".equalsIgnoreCase(ascii(value))
                  ? c -> AclCategory.JSON.matches(c.aclMask())
                  : c -> false;
         } else {
            writer.customError("syntax error");
            return;
         }
      } else {
         writer.customError("syntax error");
         return;
      }
      List<String> names = Commands.all().stream()
            .filter(filter)
            .map(COMMAND::commandName)
            .toList();
      writer.array(names, Resp3Type.BULK_STRING);
   }

   private static String commandName(RespCommand command) {
      return command.getName().toLowerCase(Locale.ROOT);
   }

   private static AclCategory aclCategory(String name) {
      for (AclCategory category : AclCategory.values()) {
         if (category.name().equalsIgnoreCase(name)) {
            return category;
         }
      }
      return null;
   }

   /**
    * Compares a client-supplied argument with an uppercase keyword. Arguments that contain anything other than ASCII
    * letters are rejected up front, so a malformed keyword results in a syntax error instead of tripping the assertion
    * in {@link RespUtil#isAsciiBytesEquals(byte[], byte[])}.
    */
   private static boolean matchesKeyword(byte[] keyword, byte[] argument) {
      if (argument.length != keyword.length) return false;
      for (byte b : argument) {
         if (!RespUtil.isAsciiChar(b)) return false;
      }
      return RespUtil.isAsciiBytesEquals(keyword, argument);
   }

   private static void toLowerAscii(byte[] bytes) {
      for (int i = 0; i < bytes.length; i++) {
         if (bytes[i] >= 'A' && bytes[i] <= 'Z') {
            bytes[i] += 'a' - 'A';
         }
      }
   }

   private static void describeCommand(RespCommand command, ResponseWriter writer) {
      // Each command has 10 subsections.
      writer.arrayStart(10);

      // Name
      writer.arrayNext();
      writer.string(command.getName());

      // Arity
      writer.arrayNext();
      writer.integers(command.getArity());

      // Flags, a set
      writer.arrayNext();
      writer.emptySet();

      // First key
      writer.arrayNext();
      writer.integers(command.getFirstKeyPos());

      // Last key
      writer.arrayNext();
      writer.integers(command.getLastKeyPos());

      // Step
      writer.arrayNext();
      writer.integers(command.getSteps());

      // Additional command metadata
      // ACL categories
      writer.arrayNext();
      writer.array(AclCategory.aclNames(command.aclMask()), Resp3Type.BULK_STRING);

      // Tips
      writer.arrayNext();
      writer.emptySet();

      // Key specifications
      writer.arrayNext();
      writer.emptySet();

      // Subcommands
      writer.arrayNext();
      writer.emptySet();

      writer.arrayEnd();
   }
}
