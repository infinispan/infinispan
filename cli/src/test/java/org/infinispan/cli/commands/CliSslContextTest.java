package org.infinispan.cli.commands;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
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
import javax.net.ssl.TrustManager;

import org.infinispan.cli.Context;
import org.infinispan.cli.connection.RegexHostnameVerifier;
import org.infinispan.cli.impl.ContextImpl;
import org.infinispan.cli.impl.SSLContextSettings;
import org.infinispan.cli.util.ZeroSecurityHostnameVerifier;
import org.infinispan.cli.util.ZeroSecurityTrustManager;
import org.infinispan.testing.jupiter.tags.Cli;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Exercises {@link CLI#configureSslContext} without contacting a server.
 */
@Cli
public class CliSslContextTest {

   @Test
   public void testNoSslConfigurationLeavesTheContextUntouched(@TempDir Path configPath) throws Exception {
      RecordingContext context = new RecordingContext(configPath);

      CLI.configureSslContext(context, null, null, null, null, null, null, false);

      assertNull(context.sslContext);
   }

   @Test
   public void testTrustAllUsesTheZeroSecurityManagers(@TempDir Path configPath) throws Exception {
      RecordingContext context = new RecordingContext(configPath);

      CLI.configureSslContext(context, null, null, null, null, null, null, true);

      assertNotNull(context.sslContext);
      assertInstanceOf(ZeroSecurityHostnameVerifier.class, context.sslContext.getHostnameVerifier());
      assertInstanceOf(ZeroSecurityTrustManager.class, context.sslContext.getTrustManagers()[0]);
   }

   @Test
   public void testTrustAllCanBeSetFromAProperty(@TempDir Path configPath) throws Exception {
      RecordingContext context = new RecordingContext(configPath);
      context.setProperty(Context.Property.TRUSTALL.propertyName(), "true");

      CLI.configureSslContext(context, null, null, null, null, null, null, false);

      assertNotNull(context.sslContext);
      assertInstanceOf(ZeroSecurityTrustManager.class, context.sslContext.getTrustManagers()[0]);
   }

   @Test
   public void testTruststoreAndHostnameVerifier(@TempDir Path configPath) throws Exception {
      Path truststore = createTruststore(configPath);
      RecordingContext context = new RecordingContext(configPath);

      CLI.configureSslContext(context, truststore.toString(), null, null, null, null, ".*\\.example\\.com", false);

      assertNotNull(context.sslContext);
      TrustManager[] trustManagers = context.sslContext.getTrustManagers();
      assertNotNull(trustManagers);
      assertTrue(trustManagers.length > 0);
      HostnameVerifier verifier = context.sslContext.getHostnameVerifier();
      assertInstanceOf(RegexHostnameVerifier.class, verifier);
      assertTrue(verifier.verify("server.example.com", null));
      assertFalse(verifier.verify("server.other.com", null));
   }

   @Test
   public void testHostnameVerifierCanBeAppliedWithoutATruststore(@TempDir Path configPath) throws Exception {
      RecordingContext context = new RecordingContext(configPath);

      CLI.configureSslContext(context, null, null, null, null, null, ".*\\.example\\.com", false);

      assertNotNull(context.sslContext);
      HostnameVerifier verifier = context.sslContext.getHostnameVerifier();
      assertInstanceOf(RegexHostnameVerifier.class, verifier);
      assertTrue(verifier.verify("server.example.com", null));
      assertFalse(verifier.verify("server.other.com", null));
   }

   @Test
   public void testTrustAllWithHostnameVerifierUsesTheExplicitVerifier(@TempDir Path configPath) throws Exception {
      RecordingContext context = new RecordingContext(configPath);

      CLI.configureSslContext(context, null, null, null, null, null, ".*\\.example\\.com", true);

      assertNotNull(context.sslContext);
      assertInstanceOf(ZeroSecurityTrustManager.class, context.sslContext.getTrustManagers()[0]);
      HostnameVerifier verifier = context.sslContext.getHostnameVerifier();
      assertInstanceOf(RegexHostnameVerifier.class, verifier);
      assertTrue(verifier.verify("server.example.com", null));
      assertFalse(verifier.verify("server.other.com", null));
   }

   @Test
   public void testBookmarkHostnameVerifierIsAppliedAtStartup(@TempDir Path configPath) throws Exception {
      writeBookmark(configPath, "secure", Map.of(
            "secure.url", "https://localhost:11222",
            "secure.hostname-verifier", ".*\\.bookmark\\.com"));

      RecordingContext context = new RecordingContext(configPath);
      CLI command = new CLI();
      command.setContext(context);
      command.connect = "secure";

      command.afterParse();

      assertNotNull(context.sslContext);
      HostnameVerifier verifier = context.sslContext.getHostnameVerifier();
      assertInstanceOf(RegexHostnameVerifier.class, verifier);
      assertTrue(verifier.verify("server.bookmark.com", null));
      assertFalse(verifier.verify("server.other.com", null));
   }

   @Test
   public void testGlobalHostnameVerifierOverridesBookmarkAtStartup(@TempDir Path configPath) throws Exception {
      writeBookmark(configPath, "secure", Map.of(
            "secure.url", "https://localhost:11222",
            "secure.hostname-verifier", ".*\\.bookmark\\.com"));

      RecordingContext context = new RecordingContext(configPath);
      CLI command = new CLI();
      command.setContext(context);
      command.connect = "secure";
      command.hostnameVerifier = ".*\\.explicit\\.com";

      command.afterParse();

      HostnameVerifier verifier = context.sslContext.getHostnameVerifier();
      assertTrue(verifier.verify("server.explicit.com", null));
      assertFalse(verifier.verify("server.bookmark.com", null));
   }

   @Test
   public void testBookmarkTrustAllIsAppliedAtStartup(@TempDir Path configPath) throws Exception {
      writeBookmark(configPath, "secure", Map.of(
            "secure.url", "https://localhost:11222",
            "secure.trustall", "true"));

      RecordingContext context = new RecordingContext(configPath);
      CLI command = new CLI();
      command.setContext(context);
      command.connect = "secure";

      command.afterParse();

      assertNotNull(context.sslContext);
      assertInstanceOf(ZeroSecurityTrustManager.class, context.sslContext.getTrustManagers()[0]);
   }

   @Test
   public void testTruststoreCanBeSetFromAProperty(@TempDir Path configPath) throws Exception {
      Path truststore = createTruststore(configPath);
      RecordingContext context = new RecordingContext(configPath);
      context.setProperty(Context.Property.TRUSTSTORE.propertyName(), truststore.toString());

      CLI.configureSslContext(context, null, null, null, null, null, null, false);

      assertNotNull(context.sslContext);
   }

   @Test
   public void testMissingTruststoreIsReported(@TempDir Path configPath) {
      RecordingContext context = new RecordingContext(configPath);

      assertThrows(Exception.class,
            () -> CLI.configureSslContext(context, configPath.resolve("missing.p12").toString(), null, null, null, null, null, false));
      assertNull(context.sslContext);
   }

   @Test
   public void testMissingKeystoreIsReported(@TempDir Path configPath) {
      RecordingContext context = new RecordingContext(configPath);

      assertThrows(Exception.class,
            () -> CLI.configureSslContext(context, null, null, configPath.resolve("missing.p12").toString(), null, null, null, false));
      assertNull(context.sslContext);
   }

   private static void writeBookmark(Path configPath, String name, Map<String, String> entries) throws Exception {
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

      RecordingContext(Path configPath) {
         super(propertiesFor(configPath));
      }

      @Override
      public void setSslContext(SSLContextSettings sslContext) {
         this.sslContext = sslContext;
      }

      private static Properties propertiesFor(Path configPath) {
         Properties properties = new Properties();
         properties.setProperty("cli.dir", configPath.toString());
         return properties;
      }
   }
}
