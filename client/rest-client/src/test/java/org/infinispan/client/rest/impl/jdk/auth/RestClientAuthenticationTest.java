package org.infinispan.client.rest.impl.jdk.auth;

import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.security.auth.Subject;

import org.ietf.jgss.GSSContext;
import org.ietf.jgss.GSSManager;
import org.ietf.jgss.GSSName;
import org.ietf.jgss.Oid;
import org.infinispan.client.rest.RestClient;
import org.infinispan.client.rest.RestResponse;
import org.infinispan.client.rest.configuration.AuthenticationConfiguration;
import org.infinispan.client.rest.configuration.Protocol;
import org.infinispan.client.rest.configuration.RestClientConfigurationBuilder;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

/**
 * Exercises the REST client authentication mechanisms against an ad-hoc JDK HTTP server instead of a full Infinispan
 * server. Negotiate is tested at the GSSAPI boundary with a fake {@link GSSManager}, since the JDK provides a GSSAPI
 * client but no Kerberos KDC.
 */
public class RestClientAuthenticationTest {

   @Test
   public void testBasicPreauthentication() throws Exception {
      try (TestAuthServer server = new TestAuthServer("Basic");
           RestClient client = client(server, "BASIC", TestAuthServer.USERNAME, TestAuthServer.PASSWORD)) {
         RestResponse response = get(client);

         assertThat(response.status()).isEqualTo(200);
         assertThat(response.usedAuthentication()).isTrue();
         assertThat(server.requests()).isEqualTo(1);
      }
   }

   @Test
   public void testBasicInvalidCredentialsDoNotRetry() throws Exception {
      try (TestAuthServer server = new TestAuthServer("Basic");
           RestClient client = client(server, "BASIC", TestAuthServer.USERNAME, "wrong")) {
         RestResponse response = get(client);

         assertThat(response.status()).isEqualTo(401);
         assertThat(server.requests()).isEqualTo(1);
      }
   }

   @Test
   public void testBearerPreauthentication() throws Exception {
      try (TestAuthServer server = new TestAuthServer("Bearer");
           RestClient client = client(server, "BEARER_TOKEN", TestAuthServer.BEARER_TOKEN, null)) {
         RestResponse response = get(client);

         assertThat(response.status()).isEqualTo(200);
         assertThat(response.usedAuthentication()).isTrue();
         assertThat(server.requests()).isEqualTo(1);
      }
   }

   @Test
   public void testDigestChallengeResponseAndPreauthentication() throws Exception {
      try (TestAuthServer server = new TestAuthServer("Digest");
           RestClient client = client(server, "DIGEST", TestAuthServer.USERNAME, TestAuthServer.PASSWORD)) {
         RestResponse first = get(client);
         assertThat(first.status()).isEqualTo(200);
         assertThat(first.usedAuthentication()).isTrue();
         assertThat(server.requests()).isEqualTo(2);

         RestResponse second = get(client);
         assertThat(second.status()).isEqualTo(200);
         assertThat(second.usedAuthentication()).isTrue();
         assertThat(server.requests()).isEqualTo(3);
      }
   }

   @Test
   public void testDigestInvalidCredentialsDoNotRetry() throws Exception {
      try (TestAuthServer server = new TestAuthServer("Digest");
           RestClient client = client(server, "DIGEST", TestAuthServer.USERNAME, "wrong")) {
         RestResponse response = get(client);

         assertThat(response.status()).isEqualTo(401);
         assertThat(server.requests()).isEqualTo(2);
      }
   }

   @Test
   public void testDigestStaleChallengeDoesNotRetryForever() throws Exception {
      try (TestAuthServer server = new TestAuthServer(true, true, "Digest");
           RestClient client = client(server, "DIGEST", TestAuthServer.USERNAME, TestAuthServer.PASSWORD)) {
         RestResponse response = client.raw().get("/test").toCompletableFuture().get(10, TimeUnit.SECONDS);

         assertThat(response.status()).isEqualTo(401);
         // The initial challenge plus at most two Digest attempts (initial and one stale retry)
         assertThat(server.requests()).isEqualTo(3);
      }
   }

   @Test
   public void testLocalUserChallengeResponseAndSessionTokenPreauthentication() throws Exception {
      try (TestAuthServer server = new TestAuthServer("Localuser");
           RestClient client = client(server, "LOCALUSER", null, null)) {
         RestResponse first = get(client);
         assertThat(first.status()).isEqualTo(200);
         assertThat(first.usedAuthentication()).isTrue();
         assertThat(server.requests()).isEqualTo(3);

         RestResponse second = get(client);
         assertThat(second.status()).isEqualTo(200);
         assertThat(second.usedAuthentication()).isTrue();
         assertThat(server.requests()).isEqualTo(4);
      }
   }

   @Test
   public void testAutoDetectBasic() throws Exception {
      try (TestAuthServer server = new TestAuthServer("Basic");
           RestClient client = client(server, "AUTO", TestAuthServer.USERNAME, TestAuthServer.PASSWORD)) {
         RestResponse response = get(client);

         assertThat(response.status()).isEqualTo(200);
         assertThat(response.usedAuthentication()).isTrue();
         assertThat(server.requests()).isEqualTo(2);
      }
   }

   @Test
   public void testAutoDetectFallsBackToLocalUser() throws Exception {
      try (TestAuthServer server = new TestAuthServer("Digest", "Localuser");
           RestClient client = client(server, "AUTO", null, null)) {
         RestResponse first = get(client);
         assertThat(first.status()).isEqualTo(200);
         assertThat(first.usedAuthentication()).isTrue();
         assertThat(server.requests()).isEqualTo(3);

         // The selected authenticator is now used for preauthentication
         RestResponse second = get(client);
         assertThat(second.status()).isEqualTo(200);
         assertThat(second.usedAuthentication()).isTrue();
         assertThat(server.requests()).isEqualTo(4);
      }
   }

   @Test
   public void testAutoDetectTriesTheNextMechanismAfterARejectedAttempt() throws Exception {
      try (TestAuthServer server = new TestAuthServer("Bearer", "Basic");
           RestClient client = client(server, "AUTO", TestAuthServer.USERNAME, TestAuthServer.PASSWORD)) {
         RestResponse response = get(client);

         assertThat(response.status()).isEqualTo(200);
         assertThat(response.usedAuthentication()).isTrue();
         // The initial challenge, the rejected Bearer attempt and the successful Basic attempt
         assertThat(server.requests()).isEqualTo(3);
      }
   }

   @Test
   public void testAutoDetectUnknownMechanismReturnsChallenge() throws Exception {
      try (TestAuthServer server = new TestAuthServer("Unknown");
           RestClient client = client(server, "AUTO", null, null)) {
         RestResponse response = get(client);

         assertThat(response.status()).isEqualTo(401);
         assertThat(server.requests()).isEqualTo(1);
      }
   }

   @Test
   public void testAutoDetectDoesNotRetryAnAttemptedMechanism() throws Exception {
      try (TestAuthServer server = new TestAuthServer(true, "Basic");
           RestClient client = client(server, "AUTO", TestAuthServer.USERNAME, TestAuthServer.PASSWORD)) {
         RestResponse response = client.raw().get("/test").toCompletableFuture().get(10, TimeUnit.SECONDS);

         assertThat(response.status()).isEqualTo(401);
         // The initial challenge plus a single Basic attempt
         assertThat(server.requests()).isEqualTo(2);
      }
   }

   @Test
   public void testNegotiateUsesGssApiToken() throws Exception {
      byte[] token = "negotiate-token".getBytes(UTF_8);
      try (TestAuthServer server = new TestAuthServer("Negotiate")) {
         HttpClient httpClient = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
         AuthenticationConfiguration configuration = new RestClientConfigurationBuilder()
               .security().authentication()
               .mechanism("SPNEGO")
               .clientSubject(new Subject())
               .create();

         GSSName gssName = mock(GSSName.class);
         GSSContext gssContext = mock(GSSContext.class);
         GSSManager gssManager = mock(GSSManager.class);
         when(gssManager.createName(anyString(), any(Oid.class))).thenReturn(gssName);
         when(gssName.canonicalize(any(Oid.class))).thenReturn(gssName);
         when(gssManager.createContext(same(gssName), any(Oid.class), isNull(), anyInt())).thenReturn(gssContext);
         when(gssContext.initSecContext(any(byte[].class), anyInt(), anyInt())).thenReturn(token);

         HttpResponse<String> challenge = httpClient.send(
               HttpRequest.newBuilder(server.uri("/test")).GET().build(),
               HttpResponse.BodyHandlers.ofString());
         assertThat(challenge.statusCode()).isEqualTo(401);
         assertThat(challenge.headers().allValues(HttpAuthenticator.WWW_AUTH)).contains("Negotiate");

         NegotiateAuthenticator authenticator = new NegotiateAuthenticator(httpClient, configuration, gssManager);
         HttpResponse<String> response = authenticator.authenticate(challenge, HttpResponse.BodyHandlers.ofString())
               .toCompletableFuture().get(10, TimeUnit.SECONDS).orElseThrow();

         assertThat(response.statusCode()).isEqualTo(200);
         assertThat(server.lastAuthorization()).isEqualTo("Negotiate " + Base64.getEncoder().encodeToString(token));
         verify(gssManager).createName(eq("HTTP@" + server.host()), any(Oid.class));
      }
   }

   @Test
   public void testNegotiateIsAttemptedOncePerExchange() throws Exception {
      byte[] token = "negotiate-token".getBytes(UTF_8);
      try (TestAuthServer server = new TestAuthServer(true, "Negotiate")) {
         HttpClient httpClient = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
         AuthenticationConfiguration configuration = new RestClientConfigurationBuilder()
               .security().authentication()
               .mechanism("SPNEGO")
               .clientSubject(new Subject())
               .create();

         GSSName gssName = mock(GSSName.class);
         GSSContext gssContext = mock(GSSContext.class);
         GSSManager gssManager = mock(GSSManager.class);
         when(gssManager.createName(anyString(), any(Oid.class))).thenReturn(gssName);
         when(gssName.canonicalize(any(Oid.class))).thenReturn(gssName);
         when(gssManager.createContext(same(gssName), any(Oid.class), isNull(), anyInt())).thenReturn(gssContext);
         when(gssContext.initSecContext(any(byte[].class), anyInt(), anyInt())).thenReturn(token);

         HttpResponse<String> challenge = httpClient.send(
               HttpRequest.newBuilder(server.uri("/test")).GET().build(),
               HttpResponse.BodyHandlers.ofString());
         assertThat(challenge.statusCode()).isEqualTo(401);

         AuthenticationContext context = new AuthenticationContext();
         NegotiateAuthenticator authenticator = new NegotiateAuthenticator(httpClient, configuration, gssManager);
         HttpResponse<String> first = authenticator.authenticate(challenge, HttpResponse.BodyHandlers.ofString(), context)
               .toCompletableFuture().get(10, TimeUnit.SECONDS).orElseThrow();
         assertThat(first.statusCode()).isEqualTo(401);
         assertThat(server.requests()).isEqualTo(2);

         // The authenticator has already been attempted in this exchange, so it declines to perform another request
         Optional<HttpResponse<String>> second = authenticator.authenticate(first, HttpResponse.BodyHandlers.ofString(), context)
               .toCompletableFuture().get(10, TimeUnit.SECONDS);
         assertThat(second).isEmpty();
         assertThat(server.requests()).isEqualTo(2);
      }
   }

   private static RestResponse get(RestClient client) throws Exception {
      return client.raw().get("/test").toCompletableFuture().get(10, TimeUnit.SECONDS);
   }

   private static RestClient client(TestAuthServer server, String mechanism, String username, String password) {
      RestClientConfigurationBuilder builder = new RestClientConfigurationBuilder();
      builder.addServer().host(server.host()).port(server.port());
      builder.protocol(Protocol.HTTP_11).pingOnCreate(false);
      builder.security().authentication()
            .mechanism(mechanism)
            .username(username)
            .password(password);
      return RestClient.forConfiguration(builder.build());
   }

   /**
    * A minimal HTTP server which implements the client-side authentication mechanisms needed by the REST client.
    */
   private static final class TestAuthServer implements AutoCloseable {
      static final String USERNAME = "admin";
      static final String PASSWORD = "secret";
      static final String BEARER_TOKEN = "bearer-token";
      static final String REALM = "infinispan";
      private static final Pattern AUTH_PARAM = Pattern.compile("(\\w+)=(?:\"([^\"]*)\"|([^,\\s]+))");

      private final HttpServer server;
      private final List<String> mechanisms;
      private final boolean alwaysChallenge;
      private final boolean staleChallenge;
      private final AtomicInteger requests = new AtomicInteger();
      private final String nonce = UUID.randomUUID().toString();
      private final String sessionToken = UUID.randomUUID().toString();
      private volatile String lastAuthorization;
      private Path challengeFile;
      private byte[] challengeBytes;

      TestAuthServer(String... mechanisms) throws IOException {
         this(false, false, mechanisms);
      }

      TestAuthServer(boolean alwaysChallenge, String... mechanisms) throws IOException {
         this(alwaysChallenge, false, mechanisms);
      }

      TestAuthServer(boolean alwaysChallenge, boolean staleChallenge, String... mechanisms) throws IOException {
         this.mechanisms = List.of(mechanisms);
         this.alwaysChallenge = alwaysChallenge;
         this.staleChallenge = staleChallenge;
         server = HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
         server.createContext("/", this::handle);
         server.start();
      }

      String host() {
         return server.getAddress().getAddress().getHostAddress();
      }

      int port() {
         return server.getAddress().getPort();
      }

      int requests() {
         return requests.get();
      }

      URI uri(String path) {
         return URI.create("http://" + host() + ":" + port() + path);
      }

      String lastAuthorization() {
         return lastAuthorization;
      }

      private void handle(HttpExchange exchange) throws IOException {
         requests.incrementAndGet();
         String authorization = exchange.getRequestHeaders().getFirst("Authorization");
         lastAuthorization = authorization;
         if (!alwaysChallenge && authorization != null && authenticate(exchange, authorization)) {
            return;
         }
         sendChallenge(exchange);
      }

      private boolean authenticate(HttpExchange exchange, String authorization) throws IOException {
         for (String mechanism : mechanisms) {
            switch (mechanism) {
               case "Basic" -> {
                  if (basicAuthorization().equals(authorization)) {
                     success(exchange);
                     return true;
                  }
               }
               case "Bearer" -> {
                  if (("Bearer " + BEARER_TOKEN).equals(authorization)) {
                     success(exchange);
                     return true;
                  }
               }
               case "Digest" -> {
                  if (authorization.startsWith("Digest ") && verifyDigest(exchange, authorization.substring("Digest ".length()))) {
                     success(exchange);
                     return true;
                  }
               }
               case "Localuser" -> {
                  if (authorization.startsWith("Localuser")) {
                     return localUser(exchange, authorization.substring("Localuser".length()).trim());
                  }
               }
               case "Negotiate" -> {
                  if (authorization.startsWith("Negotiate ")) {
                     success(exchange);
                     return true;
                  }
               }
            }
         }
         return false;
      }

      private boolean localUser(HttpExchange exchange, String token) throws IOException {
         if (token.isEmpty()) {
            // Round 1: the client asks for a challenge
            Path file = challengeFile();
            exchange.getResponseHeaders().add(HttpAuthenticator.WWW_AUTH, "Localuser " + file);
            send(exchange, 401, "challenge");
            return true;
         }
         if (token.startsWith("token:")) {
            // Preauthentication with the session token issued after a successful handshake
            if (sessionToken.equals(token.substring("token:".length()))) {
               success(exchange);
            } else {
               sendChallenge(exchange);
            }
            return true;
         }
         String[] parts = token.split(" ", 2);
         if (parts.length == 2 && Path.of(parts[0]).equals(challengeFile)
               && HexFormat.of().withUpperCase().formatHex(challengeBytes).equals(parts[1])) {
            // Round 2: the client has read and encoded the challenge
            success(exchange);
         } else {
            sendChallenge(exchange);
         }
         return true;
      }

      private Path challengeFile() throws IOException {
         if (challengeFile == null) {
            challengeBytes = "localuser-challenge".getBytes(UTF_8);
            challengeFile = Files.createTempFile("infinispan-localuser-", ".challenge");
            Files.write(challengeFile, challengeBytes);
         }
         return challengeFile;
      }

      private boolean verifyDigest(HttpExchange exchange, String authorization) {
         Map<String, String> params = parseParams(authorization);
         if (!USERNAME.equals(params.get("username"))
               || !REALM.equals(params.get("realm"))
               || !nonce.equals(params.get("nonce"))
               || !"MD5".equalsIgnoreCase(params.getOrDefault("algorithm", "MD5"))) {
            return false;
         }
         String qop = params.get("qop");
         String ha1 = md5(USERNAME + ":" + REALM + ":" + PASSWORD);
         String ha2 = md5(exchange.getRequestMethod() + ":" + params.get("uri"));
         String expected = qop == null
               ? md5(ha1 + ":" + nonce + ":" + ha2)
               : md5(ha1 + ":" + nonce + ":" + params.get("nc") + ":" + params.get("cnonce") + ":" + qop + ":" + ha2);
         return expected.equalsIgnoreCase(params.get("response"));
      }

      private void sendChallenge(HttpExchange exchange) throws IOException {
         for (String mechanism : mechanisms) {
            switch (mechanism) {
               case "Basic" -> exchange.getResponseHeaders().add(HttpAuthenticator.WWW_AUTH, "Basic realm=\"" + REALM + "\"");
               case "Bearer" -> exchange.getResponseHeaders().add(HttpAuthenticator.WWW_AUTH, "Bearer realm=\"" + REALM + "\"");
               case "Digest" -> exchange.getResponseHeaders().add(HttpAuthenticator.WWW_AUTH,
                     "Digest realm=\"" + REALM + "\", nonce=\"" + nonce + "\", qop=\"auth\", algorithm=MD5"
                           + (staleChallenge ? ", stale=true" : ""));
               case "Localuser" -> exchange.getResponseHeaders().add(HttpAuthenticator.WWW_AUTH, "Localuser");
               case "Negotiate" -> exchange.getResponseHeaders().add(HttpAuthenticator.WWW_AUTH, "Negotiate");
               default -> exchange.getResponseHeaders().add(HttpAuthenticator.WWW_AUTH, mechanism);
            }
         }
         send(exchange, 401, "unauthorized");
      }

      private void success(HttpExchange exchange) throws IOException {
         exchange.getResponseHeaders().add("X-Localuser-Token", sessionToken);
         send(exchange, 200, "ok");
      }

      private static void send(HttpExchange exchange, int status, String body) throws IOException {
         byte[] bytes = body.getBytes(UTF_8);
         exchange.getResponseHeaders().add("Content-Type", "text/plain; charset=utf-8");
         exchange.sendResponseHeaders(status, bytes.length);
         try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
         }
      }

      private static String basicAuthorization() {
         String credentials = USERNAME + ":" + PASSWORD;
         return "Basic " + Base64.getEncoder().encodeToString(credentials.getBytes(ISO_8859_1));
      }

      private static Map<String, String> parseParams(String header) {
         Map<String, String> params = new HashMap<>();
         Matcher matcher = AUTH_PARAM.matcher(header);
         while (matcher.find()) {
            params.put(matcher.group(1), matcher.group(2) != null ? matcher.group(2) : matcher.group(3));
         }
         return params;
      }

      private static String md5(String value) {
         try {
            byte[] digest = MessageDigest.getInstance("MD5").digest(value.getBytes(ISO_8859_1));
            return HexFormat.of().formatHex(digest);
         } catch (Exception e) {
            throw new IllegalStateException(e);
         }
      }

      @Override
      public void close() throws IOException {
         server.stop(0);
         if (challengeFile != null) {
            Files.deleteIfExists(challengeFile);
         }
      }
   }
}
