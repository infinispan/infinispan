package org.infinispan.cli.connection.rest;


import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.security.NoSuchAlgorithmException;
import java.util.Properties;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;

import org.infinispan.cli.impl.ContextImpl;
import org.infinispan.cli.util.ZeroSecurityTrustManager;
import org.infinispan.client.rest.configuration.RestClientConfiguration;
import org.infinispan.client.rest.configuration.RestClientConfigurationBuilder;
import org.infinispan.testing.jupiter.tags.Cli;
import org.junit.jupiter.api.Test;

/**
 * @author Tristan Tarrant &lt;tristan@infinispan.org&gt;
 * @since 10.0
 **/
@Cli
public class RestConnectorTest {
   @Test
   public void testUrlWithCredentials() {
      RestConnector connector = new RestConnector();
      RestConnection connection = (RestConnection) connector.getConnection(new ContextImpl(new Properties()), "http://user:password@localhost:11222", null);
      RestClientConfigurationBuilder builder = connection.getBuilder();
      RestClientConfiguration configuration = builder.build();
      assertEquals(11222, configuration.servers().get(0).port());
      assertEquals("localhost", configuration.servers().get(0).host());
      assertTrue(configuration.security().authentication().enabled());
      assertEquals("user", configuration.security().authentication().username());
      assertArrayEquals("password".toCharArray(), configuration.security().authentication().password());
   }

   @Test
   public void testUrlWithoutCredentials() {
      RestConnector connector = new RestConnector();
      RestConnection connection = (RestConnection) connector.getConnection(new ContextImpl(new Properties()), "http://localhost:11222", null);
      RestClientConfigurationBuilder builder = connection.getBuilder();
      RestClientConfiguration configuration = builder.build();
      assertEquals(11222, configuration.servers().get(0).port());
      assertEquals("localhost", configuration.servers().get(0).host());
      assertFalse(configuration.security().authentication().enabled());
   }

   @Test
   public void testUrlWithoutPort() {
      RestConnector connector = new RestConnector();
      RestConnection connection = (RestConnection) connector.getConnection(new ContextImpl(new Properties()), "http://localhost", null);
      RestClientConfigurationBuilder builder = connection.getBuilder();
      RestClientConfiguration configuration = builder.build();
      assertEquals(80, configuration.servers().get(0).port());
      assertEquals("localhost", configuration.servers().get(0).host());
      assertFalse(configuration.security().authentication().enabled());
   }

   @Test
   public void testUrlWithSSL() throws NoSuchAlgorithmException {
      RestConnector connector = new RestConnector();
      RestConnection connection = (RestConnection) connector.getConnection(new ContextImpl(new Properties()), "https://localhost", null);
      RestClientConfigurationBuilder builder = connection.getBuilder();
      builder.security().ssl().sslContext(SSLContext.getDefault()).trustManagers(new TrustManager[]{new ZeroSecurityTrustManager()});
      RestClientConfiguration configuration = builder.build();
      assertEquals(443, configuration.servers().get(0).port());
      assertEquals("localhost", configuration.servers().get(0).host());
      assertFalse(configuration.security().authentication().enabled());
      assertTrue(configuration.security().ssl().enabled());
   }


   @Test
   public void testLocalConnectionEnablesAuthentication() {
      RestConnector connector = new RestConnector();
      RestConnection connection = (RestConnection) connector.getConnection(new ContextImpl(new Properties()), "-", null);
      RestClientConfiguration configuration = connection.getConfiguration();
      assertEquals(11222, configuration.servers().get(0).port());
      assertEquals("localhost", configuration.servers().get(0).host());
      // Authentication must be enabled (without credentials) so that the local realm can authenticate the user
      assertTrue(configuration.security().authentication().enabled());
      assertNull(configuration.security().authentication().username());
      // Without credentials the URI must still be valid, as benchmark reuses it to resolve the protocol
      assertEquals("http://localhost:11222", configuration.toURI());
   }

   @Test
   public void testEmptyUrl() {
      RestConnector connector = new RestConnector();
      RestConnection connection = (RestConnection) connector.getConnection(new ContextImpl(new Properties()), "", null);
      RestClientConfigurationBuilder builder = connection.getBuilder();
      RestClientConfiguration configuration = builder.build();
      assertEquals(11222, configuration.servers().get(0).port());
      assertEquals("localhost", configuration.servers().get(0).host());
   }

   @Test
   public void testPlainHostPort() {
      RestConnector connector = new RestConnector();
      RestConnection connection = (RestConnection) connector.getConnection(new ContextImpl(new Properties()), "my.host.com:12345", null);
      RestClientConfigurationBuilder builder = connection.getBuilder();
      RestClientConfiguration configuration = builder.build();
      assertEquals(12345, configuration.servers().get(0).port());
      assertEquals("my.host.com", configuration.servers().get(0).host());
   }
}
