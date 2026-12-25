package org.infinispan.cli.commands;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

import org.aesh.command.CommandResult;
import org.infinispan.cli.benchmark.HttpBenchmark;
import org.infinispan.cli.connection.rest.RestConnection;
import org.infinispan.cli.connection.rest.RestConnector;
import org.infinispan.cli.impl.ContextImpl;
import org.infinispan.cli.test.CliExtension;
import org.infinispan.testing.jupiter.tags.Cli;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import com.sun.net.httpserver.BasicAuthenticator;
import com.sun.net.httpserver.HttpServer;

@Cli
public class BookmarkConnectionTest {
   @RegisterExtension
   final CliExtension cli = new CliExtension();

   @Test
   public void testAuthenticatedConnectionBookmarkAndBenchmark() throws Exception {
      BookmarkTest.registerProviders();
      AtomicInteger authenticatedRequests = new AtomicInteger();
      HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
      server.createContext("/", exchange -> {
         authenticatedRequests.incrementAndGet();
         String body = switch (exchange.getRequestURI().getPath()) {
            case "/rest/v2/server" -> "{\"version\":\"test\",\"cache-manager-name\":\"default\"}";
            case "/rest/v2/container" -> "{\"defined_caches\":[],\"sites_view\":[],\"cluster_members\":[]}";
            case "/rest/v2/container/cache-configs" -> "[]";
            default -> "{}";
         };
         exchange.getRequestBody().readAllBytes();
         exchange.getResponseHeaders().set("Content-Type", "application/json");
         byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
         exchange.sendResponseHeaders(200, exchange.getRequestMethod().equals("HEAD") ? -1 : bytes.length);
         if (!exchange.getRequestMethod().equals("HEAD")) exchange.getResponseBody().write(bytes);
         exchange.close();
      }).setAuthenticator(new BasicAuthenticator("test") {
         @Override
         public boolean checkCredentials(String username, String password) {
            return (username.equals("synthetic-user") && password.equals("synthetic-secret"))
                  || (username.equals("user+suffix@domain") && password.equals("p:ss+word/@?#%"));
         }
      });
      server.start();
      Properties properties = new Properties();
      properties.setProperty("cli.dir", cli.configPath().toString());
      try (ContextImpl context = new ContextImpl(properties) {
         @Override
         public String readPassword(String prompt, String confirmPrompt) {
            return "synthetic-master";
         }
      }) {
         String url = "http://synthetic-user:synthetic-secret@127.0.0.1:" + server.getAddress().getPort();
         context.setConnection(url);
         RestConnection connection = (RestConnection) context.connection();
         assertTrue(connection.isConnected());
         String reconnectUri = connection.getURI();
         Bookmark.SetBookmark command = new Bookmark.SetBookmark();
         command.name = "connected";
         assertEquals(CommandResult.SUCCESS, command.exec(cli.invocation(context)));
         assertThat(Files.readString(cli.configPath().resolve(Bookmark.BOOKMARKS_FILE)))
               .doesNotContain("synthetic-secret", "synthetic-user:");
         Bookmark.ResolvedBookmark bookmark = Bookmark.resolve(context, "connected");
         assertEquals("synthetic-user", bookmark.username());
         assertEquals("synthetic-secret", bookmark.password());
         try (RestConnection reconnected = (RestConnection) new RestConnector().getConnection(context, reconnectUri, null)) {
            reconnected.connect();
            assertTrue(reconnected.isConnected());
         }
         HttpBenchmark benchmark = HttpBenchmark.get(connection.getConfiguration(), "benchmark", 16, 16, 1);
         int before = authenticatedRequests.get();
         try {
            benchmark.setup();
            benchmark.run();
         } finally {
            benchmark.teardown();
         }
         assertThat(authenticatedRequests.get()).isGreaterThan(before);
         Benchmark bookmarkBenchmark = new Benchmark();
         bookmarkBenchmark.uri = "connected";
         bookmarkBenchmark.cache = "benchmark";
         bookmarkBenchmark.threads = 1;
         bookmarkBenchmark.count = 1;
         bookmarkBenchmark.time = "1ms";
         bookmarkBenchmark.warmupCount = 0;
         bookmarkBenchmark.warmupTime = "1ms";
         bookmarkBenchmark.timeUnit = "MICROSECONDS";
         bookmarkBenchmark.mode = "Throughput";
         bookmarkBenchmark.verbosity = "SILENT";
         bookmarkBenchmark.keySize = 16;
         bookmarkBenchmark.valueSize = 16;
         bookmarkBenchmark.keySetSize = 1;
         before = authenticatedRequests.get();
         assertEquals(CommandResult.SUCCESS, bookmarkBenchmark.exec(cli.invocation(context)));
         assertThat(authenticatedRequests.get()).isGreaterThan(before);
         Bookmark.SetBookmark encoded = new Bookmark.SetBookmark();
         encoded.name = "encoded";
         String serverAddress = "127.0.0.1:" + server.getAddress().getPort();
         encoded.url = "http://" + serverAddress + "," + serverAddress;
         encoded.username = "user+suffix@domain";
         encoded.password = "p:ss+word/@?#%";
         assertEquals(CommandResult.SUCCESS, encoded.exec(cli.invocation(context)));
         bookmarkBenchmark.uri = "encoded";
         before = authenticatedRequests.get();
         assertEquals(CommandResult.SUCCESS, bookmarkBenchmark.exec(cli.invocation(context)));
         assertThat(authenticatedRequests.get()).isGreaterThan(before);
         context.disconnect();
         context.setConnection(bookmark.url(), bookmark.username(), bookmark.password());
         assertTrue(context.connection().isConnected());
      } finally {
         server.stop(0);
      }
   }
}
