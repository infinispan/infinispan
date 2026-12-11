package org.infinispan.cli.commands.rest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Properties;

import org.aesh.command.CommandResult;
import org.infinispan.cli.connection.Connection;
import org.infinispan.cli.connection.NoConnection;
import org.infinispan.cli.impl.ContextAwareCommandInvocation;
import org.infinispan.cli.test.AeshTestShell;
import org.infinispan.cli.test.CliExtension;
import org.infinispan.testing.jupiter.tags.Cli;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * A REST command must fail cleanly when the connection is missing or was never established, instead of silently
 * succeeding against the no-connection sentinel.
 */
@Cli
public class RestCliCommandTest {

   @RegisterExtension
   final CliExtension cli = new CliExtension();

   @Test
   public void testCommandFailsWithoutAConnection() throws Exception {
      ContextAwareCommandInvocation invocation = cli.invocation(NoConnection.INSTANCE, new Properties());

      assertEquals(CommandResult.FAILURE, new Health().execute(invocation));

      assertTrue(shell(invocation).getBuffer().contains("not available"));
   }

   @Test
   public void testCommandFailsWithAnUnestablishedConnection() throws Exception {
      Connection connection = new CliExtension.StubConnection("http://localhost:11222", null) {
         @Override
         public boolean isConnected() {
            return false;
         }
      };
      ContextAwareCommandInvocation invocation = cli.invocation(connection, new Properties());

      assertEquals(CommandResult.FAILURE, new Health().execute(invocation));

      assertTrue(shell(invocation).getBuffer().contains("not available"));
   }

   @Test
   public void testCommandRunsWithAConnectedConnection() throws Exception {
      Connection connection = new CliExtension.StubConnection("http://localhost:11222", null);
      ContextAwareCommandInvocation invocation = cli.invocation(connection, new Properties());

      assertEquals(CommandResult.SUCCESS, new Health().execute(invocation));
   }

   private static AeshTestShell shell(ContextAwareCommandInvocation invocation) {
      return (AeshTestShell) invocation.getShell();
   }
}
