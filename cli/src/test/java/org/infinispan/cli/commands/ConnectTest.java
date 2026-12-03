package org.infinispan.cli.commands;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.OutputStream;
import java.io.Writer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.Map;
import java.util.Properties;

import javax.net.ssl.HostnameVerifier;

import org.infinispan.cli.connection.Connection;
import org.infinispan.cli.connection.NoConnection;
import org.infinispan.cli.impl.ContextImpl;
import org.infinispan.cli.impl.SSLContextSettings;
import org.infinispan.cli.test.CliExtension;
import org.infinispan.cli.util.ZeroSecurityHostnameVerifier;
import org.infinispan.client.rest.configuration.RestClientConfigurationProperties;
import org.infinispan.testing.jupiter.tags.Cli;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

@Cli
public class ConnectTest {

   @RegisterExtension
   final CliExtension cli = new CliExtension();

   @Test
   public void testBookmarkHostnameVerifierIsUsed(@TempDir Path configPath) throws Exception {
      writeBookmark(configPath, Map.of(
            "secure.url", "https://localhost:11222",
            "secure.truststore", createTruststore(configPath).toString(),
            "secure.hostname-verifier", ".*\\.example\\.com"));

      RecordingContext context = new RecordingContext(configPath);
      Connect connect = new Connect();
      connect.connectionString = "secure";

      connect.exec(cli.invocation(context));

      HostnameVerifier verifier = hostnameVerifier(context);
      assertTrue(verifier.verify("server.example.com", null));
      assertFalse(verifier.verify("server.other.com", null));
   }

   @Test
   public void testExplicitHostnameVerifierOverridesBookmark(@TempDir Path configPath) throws Exception {
      writeBookmark(configPath, Map.of(
            "secure.url", "https://localhost:11222",
            "secure.hostname-verifier", ".*\\.bookmark\\.com"));

      RecordingContext context = new RecordingContext(configPath);
      Connect connect = new Connect();
      connect.connectionString = "secure";
      connect.truststore = createTruststore(configPath).toString();
      connect.hostnameVerifier = ".*\\.explicit\\.com";

      connect.exec(cli.invocation(context));

      HostnameVerifier verifier = hostnameVerifier(context);
      assertTrue(verifier.verify("server.explicit.com", null));
      assertFalse(verifier.verify("server.bookmark.com", null));
   }

   @Test
   public void testBookmarkTrustAllIsUsed(@TempDir Path configPath) throws Exception {
      writeBookmark(configPath, Map.of(
            "secure.url", "https://localhost:11222",
            "secure.trustall", "true"));

      RecordingContext context = new RecordingContext(configPath);
      Connect connect = new Connect();
      connect.connectionString = "secure";

      connect.exec(cli.invocation(context));

      assertNotNull(context.sslContext);
      assertInstanceOf(ZeroSecurityHostnameVerifier.class, context.sslContext.getHostnameVerifier());
   }

   @Test
   public void testExplicitUsernameOverridesBookmark(@TempDir Path configPath) throws Exception {
      writeBookmark(configPath, Map.of(
            "secure.url", "http://localhost:11222",
            "secure.username", "bookmarkUser"));

      RecordingContext context = new RecordingContext(configPath);
      Connect connect = new Connect();
      connect.connectionString = "secure";
      connect.username = "explicitUser";

      connect.exec(cli.invocation(context));

      assertEquals("http://localhost:11222", context.connectionString);
      assertEquals("explicitUser", context.username);
   }

   @Test
   public void testUnsupportedProtocolIsRejected(@TempDir Path configPath) {
      RecordingContext context = new RecordingContext(configPath);
      Connect connect = new Connect();
      connect.connectionString = "ftp://localhost:11222";

      IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
            () -> connect.exec(cli.invocation(context)));
      assertTrue(e.getMessage().contains("Unsupported protocol"));
   }

   @Test
   public void testContextPathIsApplied(@TempDir Path configPath) throws Exception {
      RecordingContext context = new RecordingContext(configPath);
      Connect connect = new Connect();
      connect.connectionString = "http://localhost:11222";
      connect.contextPath = "/custom";

      connect.exec(cli.invocation(context));

      assertEquals("/custom", context.getProperty(RestClientConfigurationProperties.CONTEXT_PATH));
   }

   @Test
   public void testEmptyConnectionStringIsPassedToTheConnector(@TempDir Path configPath) throws Exception {
      RecordingContext context = new RecordingContext(configPath);
      Connect connect = new Connect();
      connect.connectionString = "";

      connect.exec(cli.invocation(context));

      assertEquals("", context.connectionString);
   }

   private static HostnameVerifier hostnameVerifier(RecordingContext context) {
      assertNotNull(context.sslContext);
      HostnameVerifier verifier = context.sslContext.getHostnameVerifier();
      assertNotNull(verifier);
      return verifier;
   }

   private static void writeBookmark(Path configPath, Map<String, String> entries) throws Exception {
      Properties bookmarks = new Properties();
      bookmarks.putAll(entries);
      try (Writer w = Files.newBufferedWriter(configPath.resolve(Bookmark.BOOKMARKS_FILE))) {
         bookmarks.store(w, null);
      }
   }

   private static Path createTruststore(Path configPath) throws Exception {
      KeyStore keyStore = KeyStore.getInstance("PKCS12");
      keyStore.load(null, null);
      Path path = configPath.resolve("truststore.p12");
      try (OutputStream out = Files.newOutputStream(path)) {
         keyStore.store(out, new char[0]);
      }
      return path;
   }

   private static class RecordingContext extends ContextImpl {
      private SSLContextSettings sslContext;
      private String connectionString;
      private String username;
      private String password;

      RecordingContext(Path configPath) {
         super(propertiesFor(configPath));
      }

      @Override
      public void setSslContext(SSLContextSettings sslContext) {
         this.sslContext = sslContext;
      }

      @Override
      public void setConnection(String connectionString) {
         this.connectionString = connectionString;
      }

      @Override
      public void setConnection(String connectionString, String username, String password) {
         this.connectionString = connectionString;
         this.username = username;
         this.password = password;
      }

      @Override
      public Connection connection() {
         return NoConnection.INSTANCE;
      }

      private static Properties propertiesFor(Path configPath) {
         Properties properties = new Properties();
         properties.setProperty("cli.dir", configPath.toString());
         return properties;
      }
   }
}
