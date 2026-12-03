package org.infinispan.cli.impl;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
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
import org.infinispan.client.rest.configuration.RestClientConfiguration;
import org.infinispan.client.rest.configuration.RestClientConfigurationBuilder;
import org.infinispan.testing.jupiter.tags.Cli;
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

   private static Connection getConnection(ContextImpl context) throws Exception {
      Field field = ContextImpl.class.getDeclaredField("connection");
      field.setAccessible(true);
      return (Connection) field.get(context);
   }

   private static RestClientConfiguration getConfiguration(RestConnection connection) throws Exception {
      Method getBuilder = RestConnection.class.getDeclaredMethod("getBuilder");
      getBuilder.setAccessible(true);
      RestClientConfigurationBuilder builder = (RestClientConfigurationBuilder) getBuilder.invoke(connection);
      return builder.build();
   }

   private ContextImpl newContext(Path configPath, InputStream in) {
      Properties properties = new Properties();
      properties.setProperty("cli.dir", configPath.toString());
      StreamShell shell = new StreamShell(in, new PrintStream(OutputStream.nullOutputStream()));
      return new ContextImpl(properties, shell);
   }
}
