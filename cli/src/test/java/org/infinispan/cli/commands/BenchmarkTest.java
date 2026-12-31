package org.infinispan.cli.commands;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.nio.file.Path;
import java.util.Properties;

import org.aesh.command.CommandResult;
import org.infinispan.cli.connection.Connection;
import org.infinispan.cli.impl.ContextImpl;
import org.infinispan.cli.test.CliExtension;
import org.infinispan.client.hotrod.impl.HotRodURI;
import org.infinispan.client.rest.RestURI;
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

   @Test
   public void testBookmarkCredentialsRoundTrip() {
      String username = "user:name+suffix@domain";
      String password = "p:ss+word/@?#% ü";
      RestURI rest = RestURI.create(Benchmark.embedCredentials(bookmark("http://localhost:11222", username, password)));
      assertEquals(username, rest.getUsername());
      assertEquals(password, rest.getPassword());
      HotRodURI hotrod = HotRodURI.create(Benchmark.embedCredentials(bookmark("hotrod://localhost:11222", username, password)));
      assertEquals(username, hotrod.getUsername());
      assertEquals(password, hotrod.getPassword());
   }

   @Test
   public void testMultiServerBookmarkRetainsAddresses() {
      RestURI rest = RestURI.create(Benchmark.embedCredentials(bookmark("http://one:11222,two:11322", "user", "pass")));
      assertEquals(2, rest.getAddresses().size());
      assertEquals("one", rest.getAddresses().get(0).getHostString());
      assertEquals("two", rest.getAddresses().get(1).getHostString());
      assertEquals(11322, rest.getAddresses().get(1).getPort());
      HotRodURI hotrod = HotRodURI.create(Benchmark.embedCredentials(bookmark("hotrod://one:11222,two:11322", "user", "pass")));
      assertEquals(rest.getAddresses(), hotrod.getAddresses());
   }

   @Test
   public void testBookmarkRetainsRawComponents() {
      String url = "https://[::1]:11222/a%2Fb?other=x%26y#f%20g";
      URI result = URI.create(Benchmark.embedCredentials(bookmark(url, "user", "pass")));
      assertEquals("user:pass@[::1]:11222", result.getRawAuthority());
      assertEquals("/a%2Fb", result.getRawPath());
      assertEquals("other=x%26y", result.getRawQuery());
      assertEquals("f%20g", result.getRawFragment());
      assertEquals(url, Benchmark.embedCredentials(bookmark(url, null, null)));
   }

   @Test
   public void testBookmarkCredentialsOverrideLegacyUserInfo() {
      RestURI result = RestURI.create(Benchmark.embedCredentials(bookmark("http://old:secret@localhost:11222", "new", "")));
      assertEquals("new", result.getUsername());
      assertEquals("", result.getPassword());
      assertEquals("localhost", result.getAddresses().get(0).getHostString());
   }

   private static Bookmark.ResolvedBookmark bookmark(String url, String username, String password) {
      return new Bookmark.ResolvedBookmark(url, username, password, null, null, null, null, false, null);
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
