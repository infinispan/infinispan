package org.infinispan.cli.impl;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Properties;

import org.infinispan.cli.connection.Connection;
import org.infinispan.cli.connection.rest.RestConnection;
import org.infinispan.cli.connection.rest.RestConnector;
import org.infinispan.client.rest.configuration.RestClientConfiguration;
import org.infinispan.client.rest.configuration.RestClientConfigurationBuilder;
import org.infinispan.commons.dataconversion.MediaType;
import org.infinispan.testing.jupiter.tags.Cli;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

@Cli
public class ContextImplTest {

   @Test
   public void testReadPasswordFromStream(@TempDir Path configPath) throws Exception {
      ContextImpl context = newContext(configPath,
            new ByteArrayInputStream("secret\n".getBytes(StandardCharsets.UTF_8)));

      assertEquals("secret", context.readPassword("Password: ", null));
   }

   @Test
   public void testReadPasswordFailsAtEndOfStream(@TempDir Path configPath) {
      ContextImpl context = newContext(configPath, InputStream.nullInputStream());

      assertThrows(IllegalStateException.class, () -> context.readPassword("Password: ", null));
   }

   @Test
   public void testSetConnectionAppliesCredentials(@TempDir Path configPath) throws Exception {
      ContextImpl context = newContext(configPath, InputStream.nullInputStream());

      context.setConnection("http://localhost:11222", "admin", "secret");

      RestConnection connection = (RestConnection) getConnection(context);
      RestClientConfiguration configuration = getConfiguration(connection);
      assertTrue(configuration.security().authentication().enabled());
      assertEquals("admin", configuration.security().authentication().username());
      assertArrayEquals("secret".toCharArray(), configuration.security().authentication().password());
   }

   @Test
   public void testIsConnectedDoesNotEstablishTheConnection(@TempDir Path configPath) throws Exception {
      ContextImpl context = newContext(configPath, InputStream.nullInputStream());
      context.setConnection("http://127.0.0.1:1");

      assertFalse(context.isConnected());
      // The pending connection must not have been replaced by a failed attempt
      assertInstanceOf(RestConnection.class, getConnection(context));
   }

   @Test
   public void testReadPasswordConfirmation(@TempDir Path configPath) throws Exception {
      ContextImpl context = newContext(configPath,
            new ByteArrayInputStream("secret\nwrong\nsecret\n".getBytes(StandardCharsets.UTF_8)));

      assertEquals("secret", context.readPassword("Password: ", "Confirm: "));
   }

   @Test
   public void testReadPasswordWithoutShellFailsGracefully(@TempDir Path configPath) {
      Assumptions.assumeTrue(System.console() == null);
      ContextImpl context = new ContextImpl(properties(configPath));

      assertThrows(IllegalStateException.class, () -> context.readPassword("Password: ", null));
   }

   @Test
   public void testConnectionLifecycle(@TempDir Path configPath) {
      ContextImpl context = newContext(configPath, InputStream.nullInputStream());
      assertFalse(context.hasConnection());
      assertFalse(context.isConnected());

      context.setConnection("http://localhost:11222");
      assertTrue(context.hasConnection());
      assertFalse(context.isConnected());

      context.disconnect();
      assertFalse(context.hasConnection());
      assertFalse(context.isConnected());
   }

   @Test
   public void testCloseDisconnects(@TempDir Path configPath) {
      ContextImpl context = newContext(configPath, InputStream.nullInputStream());
      context.setConnection("http://localhost:11222");
      assertTrue(context.hasConnection());

      context.close();

      assertFalse(context.hasConnection());
   }

   @Test
   public void testPropertiesArePersisted(@TempDir Path configPath) {
      ContextImpl context = newContext(configPath, InputStream.nullInputStream());
      context.setProperty("key", "value");

      context.saveProperties();

      ContextImpl reloaded = newContext(configPath, InputStream.nullInputStream());
      assertEquals("value", reloaded.getProperty("key"));

      reloaded.resetProperties();
      assertNull(reloaded.getProperty("key"));
   }

   @Test
   public void testConfigurationDirectoryUsesTheCliDirProperty(@TempDir Path configPath) {
      assertEquals(configPath, ContextImpl.getConfigurationDirectory(properties(configPath)));
   }

   @Test
   public void testEncodingIsDelegatedToTheConnection(@TempDir Path configPath) {
      ContextImpl context = newContext(configPath, InputStream.nullInputStream());

      assertNull(context.getEncoding());
      context.setEncoding(MediaType.APPLICATION_JSON);
      assertNull(context.getEncoding());
   }

   @Test
   public void testFailedConnectionLeavesTheContextDisconnected(@TempDir Path configPath) {
      ByteArrayOutputStream output = new ByteArrayOutputStream();
      ContextImpl context = new ContextImpl(properties(configPath),
            new StreamShell(InputStream.nullInputStream(), new PrintStream(output, true, StandardCharsets.UTF_8)));
      context.setConnection("http://127.0.0.1:1");

      context.connection();

      assertFalse(context.isConnected());
      assertFalse(context.hasConnection());
      assertTrue(output.toString(StandardCharsets.UTF_8).contains("Error connecting to http://127.0.0.1:1"));
   }

   @Test
   public void testAuthenticationRequirementWithoutConsoleDoesNotHang(@TempDir Path configPath) throws Exception {
      ContextImpl context = newContext(configPath, InputStream.nullInputStream());
      RestConnection connection = (RestConnection) new RestConnector().getConnection(context, "http://localhost:11222", null);
      RestClientConfigurationBuilder builder = getBuilder(connection);
      builder.pingOnCreate(false);
      builder.security().authentication().mechanism("BASIC").username("user");
      setConnection(context, connection);

      context.connection();

      assertFalse(context.isConnected());
      assertFalse(context.hasConnection());
   }

   private static void setConnection(ContextImpl context, Connection connection) throws Exception {
      Field field = ContextImpl.class.getDeclaredField("connection");
      field.setAccessible(true);
      field.set(context, connection);
   }

   private static Connection getConnection(ContextImpl context) throws Exception {
      Field field = ContextImpl.class.getDeclaredField("connection");
      field.setAccessible(true);
      return (Connection) field.get(context);
   }

   private static RestClientConfiguration getConfiguration(RestConnection connection) throws Exception {
      return getBuilder(connection).build();
   }

   private static RestClientConfigurationBuilder getBuilder(RestConnection connection) throws Exception {
      Method getBuilder = RestConnection.class.getDeclaredMethod("getBuilder");
      getBuilder.setAccessible(true);
      return (RestClientConfigurationBuilder) getBuilder.invoke(connection);
   }

   private ContextImpl newContext(Path configPath, InputStream in) {
      StreamShell shell = new StreamShell(in, new PrintStream(OutputStream.nullOutputStream()));
      return new ContextImpl(properties(configPath), shell);
   }

   private static Properties properties(Path configPath) {
      Properties properties = new Properties();
      properties.setProperty("cli.dir", configPath.toString());
      return properties;
   }
}
