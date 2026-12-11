package org.infinispan.client.rest.impl.jdk.auth;

import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletionStage;
import java.util.function.BiPredicate;

import org.infinispan.client.rest.configuration.AuthenticationConfiguration;

/**
 * @since 15.0
 **/
public abstract class HttpAuthenticator {
   public static final String WWW_AUTH = "www-authenticate";
   public static final String WWW_AUTH_RESP = "Authorization";
   protected final HttpClient client;
   protected final AuthenticationConfiguration configuration;

   public HttpAuthenticator(HttpClient client, AuthenticationConfiguration configuration) {
      this.client = client;
      this.configuration = configuration;
   }

   public  boolean supportsPreauthentication() {
      return false;
   }

   public HttpRequest.Builder preauthenticate(HttpRequest.Builder request) {
      throw new UnsupportedOperationException();
   }

   /**
    * Attempts to authenticate against the challenge in {@code response}.
    * <p>
    * Implementations must never return {@code null}. If authentication cannot or must not be attempted, they must
    * return a {@link java.util.concurrent.CompletableFuture} completed with an empty {@link Optional}, which lets the
    * caller detect that no further request was performed. Otherwise the returned stage contains the response to the
    * request that was performed. Implementations must also consult {@code context} to bound the number of attempts
    * they make within a single exchange.
    */
   public abstract <T> CompletionStage<Optional<HttpResponse<T>>> authenticate(HttpResponse<T> response,
         HttpResponse.BodyHandler<?> bodyHandler, AuthenticationContext context);

   /**
    * Performs a single, standalone authentication attempt. Callers that drive the full challenge/response exchange
    * should use {@link #authenticate(HttpResponse, HttpResponse.BodyHandler, AuthenticationContext)} so that attempts
    * are tracked per exchange.
    */
   public <T> CompletionStage<Optional<HttpResponse<T>>> authenticate(HttpResponse<T> response,
         HttpResponse.BodyHandler<?> bodyHandler) {
      return authenticate(response, bodyHandler, new AuthenticationContext());
   }

   public static HttpRequest.Builder copyRequest(HttpRequest request, BiPredicate<String, String> filter) {
      Objects.requireNonNull(request);
      Objects.requireNonNull(filter);

      final HttpRequest.Builder builder = HttpRequest.newBuilder();
      builder.uri(request.uri());
      builder.expectContinue(request.expectContinue());

      HttpHeaders headers = HttpHeaders.of(request.headers().map(), filter);
      headers.map().forEach((name, values) -> values.forEach(value -> builder.header(name, value)));
      request.version().ifPresent(builder::version);
      request.timeout().ifPresent(builder::timeout);
      var method = request.method();
      request.bodyPublisher().ifPresentOrElse(
            bodyPublisher -> builder.method(method, bodyPublisher),
            () -> {
               switch (method) {
                  case "GET":
                     builder.GET();
                     break;
                  case "DELETE":
                     builder.DELETE();
                     break;
                  default:
                     builder.method(method, HttpRequest.BodyPublishers.noBody());
                     break;
               }
            }
      );
      return builder;
   }

   static String findHeader(HttpResponse<?> response, String name, String prefix) {
      final List<String> authHeaders = response.headers().allValues(name);
      for (String header : authHeaders) {
         if (header.startsWith(prefix)) {
            return header;
         }
      }
      throw new AuthenticationException("unsupported auth scheme: " + authHeaders);
   }


}
