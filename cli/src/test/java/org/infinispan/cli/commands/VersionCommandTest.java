package org.infinispan.cli.commands;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Properties;

import org.aesh.command.CommandResult;
import org.infinispan.cli.connection.Connection;
import org.infinispan.cli.impl.ContextAwareCommandInvocation;
import org.infinispan.cli.test.AeshTestShell;
import org.infinispan.cli.test.CliExtension;
import org.infinispan.cli.test.CliTerminal;
import org.infinispan.testing.jupiter.tags.Cli;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

@Cli
public class VersionCommandTest {

   @RegisterExtension
   final CliExtension cli = new CliExtension();

   @Test
   public void testVersionWhenDisconnected() {
      try (CliTerminal terminal = cli.run("version")) {
         assertEquals(0, terminal.exitCode(), terminal.output());
         terminal.assertContains("CLI: ");
      }
   }

   @Test
   public void testVersionWhenConnected() throws Exception {
      Connection connection = new CliExtension.StubConnection("http://localhost:11222", null) {
         @Override
         public String getServerVersion() {
            return "16.4.0";
         }
      };
      ContextAwareCommandInvocation invocation = cli.invocation(connection, new Properties());

      assertEquals(CommandResult.SUCCESS, new Version().execute(invocation));

      String output = ((AeshTestShell) invocation.getShell()).getBuffer();
      assertTrue(output.contains("CLI: "));
      assertTrue(output.contains("Server: 16.4.0"));
   }
}
