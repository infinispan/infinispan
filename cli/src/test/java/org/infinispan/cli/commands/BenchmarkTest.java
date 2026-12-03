package org.infinispan.cli.commands;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.Properties;

import org.aesh.command.CommandResult;
import org.infinispan.cli.connection.Connection;
import org.infinispan.cli.impl.ContextImpl;
import org.infinispan.cli.test.CliExtension;
import org.infinispan.testing.jupiter.tags.Cli;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

@Cli
public class BenchmarkTest {

   @RegisterExtension
   final CliExtension cli = new CliExtension();

   @Test
   public void testUsesUriOfPendingConnection(@TempDir Path configPath) {
      LazyConnectionContext context = new LazyConnectionContext(configPath,
            new CliExtension.StubConnection("bogus://localhost:11222", null));

      Benchmark benchmark = new Benchmark();

      IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
            () -> benchmark.exec(cli.invocation(context)));
      // Resolving the connection URI succeeded, otherwise the benchmark would have complained about the missing URI
      assertEquals("Unknown scheme bogus", e.getMessage());
      assertTrue(context.established);
   }

   @Test
   public void testRequiresUriWithoutConnection(@TempDir Path configPath) {
      ContextImpl context = new ContextImpl(propertiesFor(configPath));

      Benchmark benchmark = new Benchmark();

      IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
            () -> benchmark.exec(cli.invocation(context)));
      assertEquals("You must specify a URI", e.getMessage());
   }

   @Test
   public void testFailsWhenPendingConnectionCannotBeEstablished(@TempDir Path configPath) throws Exception {
      LazyConnectionContext context = new LazyConnectionContext(configPath, null);

      Benchmark benchmark = new Benchmark();

      assertEquals(CommandResult.FAILURE, benchmark.exec(cli.invocation(context)));
      assertTrue(context.established);
   }

   private static Properties propertiesFor(Path configPath) {
      Properties properties = new Properties();
      properties.setProperty("cli.dir", configPath.toString());
      return properties;
   }

   /**
    * Simulates a connection which has been configured but not established yet.
    */
   private static class LazyConnectionContext extends ContextImpl {
      private final Connection connection;
      private boolean established;

      LazyConnectionContext(Path configPath, Connection connection) {
         super(propertiesFor(configPath));
         this.connection = connection;
      }

      @Override
      public Connection connection() {
         established = true;
         return connection != null ? connection : super.connection();
      }

      @Override
      public boolean hasConnection() {
         return true;
      }

      @Override
      public boolean isConnected() {
         return established && connection != null && connection.isConnected();
      }
   }
}
