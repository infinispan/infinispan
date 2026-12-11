package org.infinispan.cli.connection.rest;


import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.AccessDeniedException;
import java.nio.file.Path;
import java.security.NoSuchAlgorithmException;
import java.util.Properties;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;

import org.infinispan.cli.connection.RegexHostnameVerifier;
import org.infinispan.cli.impl.ContextImpl;
import org.infinispan.cli.impl.SSLContextSettings;
import org.infinispan.cli.util.ZeroSecurityTrustManager;
import org.infinispan.client.rest.configuration.RestClientConfiguration;
import org.infinispan.client.rest.configuration.RestClientConfigurationBuilder;
import org.infinispan.client.rest.configuration.RestClientConfigurationProperties;
import org.infinispan.testing.jupiter.tags.Cli;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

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

   @Test
   public void testIpv6Host() {
      RestConnector connector = new RestConnector();
      RestConnection connection = (RestConnection) connector.getConnection(new ContextImpl(new Properties()), "[::1]:11222", null);
      RestClientConfiguration configuration = connection.getBuilder().build();
      assertEquals("[::1]", configuration.servers().get(0).host());
      assertEquals(11222, configuration.servers().get(0).port());
   }

   @Test
   public void testUrlWithEncodedCredentials() {
      RestConnector connector = new RestConnector();
      RestConnection connection = (RestConnection) connector.getConnection(new ContextImpl(new Properties()),
            "http://user%40domain:p%3Ass@localhost:11222", null);
      RestClientConfiguration configuration = connection.getBuilder().build();
      assertTrue(configuration.security().authentication().enabled());
      assertEquals("user@domain", configuration.security().authentication().username());
      assertArrayEquals("p:ss".toCharArray(), configuration.security().authentication().password());
   }

   @Test
   public void testSslContextSettingsArePropagated() {
      SSLContextSettings settings = SSLContextSettings.getInstance("TLS", null,
            new TrustManager[]{new ZeroSecurityTrustManager()}, null, new RegexHostnameVerifier(".*\\.example\\.com"));
      RestConnector connector = new RestConnector();

      RestConnection connection = (RestConnection) connector.getConnection(new ContextImpl(new Properties()),
            "https://localhost:11222", settings);
      RestClientConfiguration configuration = connection.getBuilder().build();

      assertTrue(configuration.security().ssl().enabled());
      assertNotNull(configuration.security().ssl().sslContext());
      assertSame(settings.getHostnameVerifier(), configuration.security().ssl().hostnameVerifier());
   }

   @Test
   public void testUnsupportedProtocolIsRejected() {
      RestConnector connector = new RestConnector();

      assertNull(connector.getConnection(new ContextImpl(new Properties()), "ftp://localhost:11222", null));
   }

   @Test
   public void testMalformedUrlIsRejected() {
      RestConnector connector = new RestConnector();

      assertNull(connector.getConnection(new ContextImpl(new Properties()), "not a valid url", null));
   }

   @Test
   public void testConnectionStateBeforeConnect() throws Exception {
      RestConnector connector = new RestConnector();
      RestConnection connection = (RestConnection) connector.getConnection(new ContextImpl(new Properties()), "http://localhost:11222", null);

      assertFalse(connection.isConnected());
      assertNull(connection.getURI());
      connection.close();
   }

   @Test
   public void testPingOnCreateCanBeDisabledWithAProperty() {
      Properties properties = new Properties();
      properties.setProperty(RestClientConfigurationProperties.PING_ON_CREATE, "false");

      RestClientConfiguration configuration = new RestClientConfigurationBuilder().withProperties(properties).build();

      assertFalse(configuration.pingOnCreate());
   }

   @Test
   public void testConnectWithoutPasswordAsksForCredentials(@TempDir Path configPath) {
      Properties properties = new Properties();
      properties.setProperty("cli.dir", configPath.toString());
      ContextImpl context = new ContextImpl(properties);
      context.setProperty(RestClientConfigurationProperties.PING_ON_CREATE, "false");
      RestConnector connector = new RestConnector();
      RestConnection connection = (RestConnection) connector.getConnection(context, "http://user@localhost:11222", null);
      connection.getBuilder().security().authentication().mechanism("BASIC");

      assertThrows(AccessDeniedException.class, connection::connect);
   }
}
