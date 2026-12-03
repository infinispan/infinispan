package org.infinispan.cli.commands;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;

import org.aesh.command.CommandException;
import org.aesh.command.CommandResult;
import org.infinispan.cli.impl.ContextAwareCommandInvocation;
import org.infinispan.cli.test.AeshTestShell;
import org.infinispan.cli.test.CliExtension;
import org.infinispan.commons.CacheConfigurationException;
import org.infinispan.testing.jupiter.tags.Cli;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Verifies that {@link CliCommand} turns the different failure modes of a command into a failure result plus a concise
 * message, instead of letting exceptions escape or printing bare stack traces.
 */
@Cli
public class CliCommandTest {

   @RegisterExtension
   final CliExtension cli = new CliExtension();

   @Test
   public void testSuccessfulCommandReturnsSuccess() throws Exception {
      TestCommand command = new TestCommand(invocation -> CommandResult.SUCCESS);

      assertEquals(CommandResult.SUCCESS, command.execute(cli.invocation()));
   }

   @Test
   public void testHelpBypassesExecution() throws Exception {
      TestCommand command = new TestCommand(invocation -> {
         throw new AssertionError("The command must not be executed when help is requested");
      });
      command.help = true;

      ContextAwareCommandInvocation invocation = cli.invocation();
      assertEquals(CommandResult.SUCCESS, command.execute(invocation));
      assertFalse(shell(invocation).getBuffer().isEmpty());
   }

   @Test
   public void testCommandExceptionIsReported() throws Exception {
      TestCommand command = new TestCommand(invocation -> {
         throw new CommandException("boom");
      });

      ContextAwareCommandInvocation invocation = cli.invocation();
      assertEquals(CommandResult.FAILURE, command.execute(invocation));
      assertTrue(shell(invocation).getBuffer().contains("boom"));
   }

   @Test
   public void testCommandExceptionCauseIsReported() throws Exception {
      TestCommand command = new TestCommand(invocation -> {
         throw new CommandException("outer", new IOException("inner"));
      });

      ContextAwareCommandInvocation invocation = cli.invocation();
      assertEquals(CommandResult.FAILURE, command.execute(invocation));
      String output = shell(invocation).getBuffer();
      assertTrue(output.contains("outer"));
      assertTrue(output.contains("IOException: inner"));
   }

   @Test
   public void testCacheConfigurationExceptionIsReported() throws Exception {
      TestCommand command = new TestCommand(invocation -> {
         throw new CacheConfigurationException("bad configuration");
      });

      ContextAwareCommandInvocation invocation = cli.invocation();
      assertEquals(CommandResult.FAILURE, command.execute(invocation));
      assertTrue(shell(invocation).getBuffer().contains("bad configuration"));
   }

   @Test
   public void testUnhandledExceptionIsReportedWithoutStackTrace() throws Exception {
      TestCommand command = new TestCommand(invocation -> {
         throw new RuntimeException(new IllegalStateException("root cause"));
      });

      ContextAwareCommandInvocation invocation = cli.invocation();
      assertEquals(CommandResult.FAILURE, command.execute(invocation));
      String output = shell(invocation).getBuffer();
      assertTrue(output.contains("IllegalStateException: root cause"));
      assertFalse(output.contains("\tat "));
   }

   private static AeshTestShell shell(ContextAwareCommandInvocation invocation) {
      return (AeshTestShell) invocation.getShell();
   }

   private static class TestCommand extends CliCommand {
      private final Exec exec;

      private TestCommand(Exec exec) {
         this.exec = exec;
      }

      @Override
      protected CommandResult exec(ContextAwareCommandInvocation invocation) throws CommandException {
         return exec.run(invocation);
      }

      @FunctionalInterface
      private interface Exec {
         CommandResult run(ContextAwareCommandInvocation invocation) throws CommandException;
      }
   }
}
