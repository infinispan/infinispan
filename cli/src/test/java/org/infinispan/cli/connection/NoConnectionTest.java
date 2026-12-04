package org.infinispan.cli.connection;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Collection;

import org.infinispan.testing.jupiter.tags.Cli;
import org.junit.jupiter.api.Test;

/**
 * Verifies the contract of the sentinel used while the CLI is not connected: every method must be safe to call and
 * return a neutral value so that commands can degrade gracefully instead of failing with an NPE.
 */
@Cli
public class NoConnectionTest {

   private final NoConnection connection = NoConnection.INSTANCE;

   @Test
   public void testSentinelIsASingleton() {
      assertSame(connection, NoConnection.INSTANCE);
   }

   @Test
   public void testConnectionLifecycleIsANoop() {
      assertDoesNotThrow(() -> {
         connection.connect();
         connection.connect("user", "password");
         connection.credentials("user", "password");
         connection.setActiveResource(null);
         connection.setEncoding(null);
         connection.refreshServerInfo();
         connection.close();
      });
   }

   @Test
   public void testStateIsAlwaysDisconnectedAndEmpty() throws Exception {
      assertFalse(connection.isConnected());
      assertEquals("", connection.getURI());
      assertEquals("", connection.execute((client, resource) -> null, Connection.ResponseMode.BODY));
      assertNull(connection.getActiveResource());
      assertNull(connection.getActiveContainer());
      assertNull(connection.getEncoding());
   }

   @Test
   public void testCollectionsAreEmpty() throws Exception {
      assertEmpty(connection.getAvailableCaches());
      assertEmpty(connection.getAvailableContainers());
      assertEmpty(connection.getAvailableCounters());
      assertEmpty(connection.getAvailableCacheConfigurations());
      assertEmpty(connection.getAvailableSchemas());
      assertEmpty(connection.getAvailableServers());
      assertEmpty(connection.getAvailableSites("cache"));
      assertEmpty(connection.getAvailableTasks());
      assertEmpty(connection.getClusterNodes());
      assertEmpty(connection.getAvailableLogAppenders());
      assertEmpty(connection.getAvailableLoggers());
      assertEmpty(connection.getBackupNames());
      assertEmpty(connection.getSitesView());
      assertEmpty(connection.getRelayNodes());
      assertEmpty(connection.getConnectorNames());
      assertEmpty(connection.getDataSourceNames());
      assertEmpty(connection.getCacheConfigurationAttributes("cache"));
      assertEmpty(connection.getRoles());
   }

   @Test
   public void testIterablesAreNull() throws Exception {
      assertNull(connection.getCacheKeys("cache"));
      assertNull(connection.getCacheKeys("cache", 10));
      assertNull(connection.getCacheEntries("cache", 10, false));
      assertNull(connection.getCounterValue("counter"));
   }

   @Test
   public void testDescriptionsAreEmpty() throws Exception {
      assertEquals("", connection.describeContainer());
      assertEquals("", connection.describeCache("cache"));
      assertEquals("", connection.describeKey("cache", "key"));
      assertEquals("", connection.describeConfiguration("configuration"));
      assertEquals("", connection.describeCounter("counter"));
      assertEquals("", connection.describeTask("task"));
      assertEquals("", connection.getConnectionInfo());
      assertEquals("", connection.getServerVersion());
      assertEquals("", connection.getLocalSiteName());
      assertEquals("", connection.getUsername());
      assertFalse(connection.isRelayNode());
   }

   private static void assertEmpty(Collection<String> values) {
      assertTrue(values.isEmpty());
   }
}
