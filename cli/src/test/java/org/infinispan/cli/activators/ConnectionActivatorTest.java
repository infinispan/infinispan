package org.infinispan.cli.activators;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.Properties;

import org.infinispan.cli.connection.Connection;
import org.infinispan.cli.connection.NoConnection;
import org.infinispan.cli.impl.ContextImpl;
import org.infinispan.cli.test.CliExtension;
import org.infinispan.testing.jupiter.tags.Cli;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Commands which need a server must only be activated when a connection is usable, and the checks must never throw
 * when the context has no connection at all.
 */
@Cli
public class ConnectionActivatorTest {

   private final ConnectionActivator activator = new ConnectionActivator();

   @Test
   public void testNullContextActivatesEverything() {
      activator.setContext(null);

      assertTrue(activator.isActivated(null));
   }

   @Test
   public void testContextWithoutConnectionDeactivates(@TempDir Path configPath) {
      activator.setContext(newContext(configPath));

      assertFalse(activator.isActivated(null));
   }

   @Test
   public void testConnectedContextActivates(@TempDir Path configPath) {
      activator.setContext(new FakeContext(configPath, new CliExtension.StubConnection("http://localhost:11222", null)));

      assertTrue(activator.isActivated(null));
   }

   @Test
   public void testFailedConnectionDeactivates(@TempDir Path configPath) {
      activator.setContext(new FakeContext(configPath, NoConnection.INSTANCE));

      assertFalse(activator.isActivated(null));
   }

   @Test
   public void testNullConnectionDeactivates(@TempDir Path configPath) {
      activator.setContext(new FakeContext(configPath, null));

      assertFalse(activator.isActivated(null));
   }

   private static ContextImpl newContext(Path configPath) {
      Properties properties = new Properties();
      properties.setProperty("cli.dir", configPath.toString());
      return new ContextImpl(properties);
   }

   private static class FakeContext extends ContextImpl {
      private final Connection connection;

      private FakeContext(Path configPath, Connection connection) {
         super(propertiesFor(configPath));
         this.connection = connection;
      }

      @Override
      public Connection connection() {
         return connection;
      }

      private static Properties propertiesFor(Path configPath) {
         Properties properties = new Properties();
         properties.setProperty("cli.dir", configPath.toString());
         return properties;
      }
   }
}
