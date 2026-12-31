package org.infinispan.client.rest.impl.jdk.auth;

import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.infinispan.client.rest.configuration.AuthenticationConfiguration;

public class AutoDetectAuthenticator extends HttpAuthenticator {
   private final Map<String, HttpAuthenticator> authenticatorMap;
   // Tracks the authenticator that completed a successful exchange, so we only
   // preauthenticate with the mechanism the server actually supports.
   private volatile HttpAuthenticator activeAuthenticator;

   public AutoDetectAuthenticator(HttpClient client, AuthenticationConfiguration configuration) {
      super(client, configuration);
      authenticatorMap = new LinkedHashMap<>();
      if (configuration.username() != null && configuration.password() != null) {
         authenticatorMap.put("Digest", new DigestAuthenticator(client, configuration));
         authenticatorMap.put("Basic", new BasicAuthenticator(client, configuration));
      }
      if (configuration.username() != null) {
         authenticatorMap.put("Bearer", new BearerAuthenticator(client, configuration));
      }
      authenticatorMap.put("Negotiate", new NegotiateAuthenticator(client, configuration));
      authenticatorMap.put("Localuser", new LocalUserAuthenticator(client, configuration));
   }

   @Override
   public boolean supportsPreauthentication() {
      HttpAuthenticator active = activeAuthenticator;
      return active != null && active.supportsPreauthentication();
   }

   @Override
   public HttpRequest.Builder preauthenticate(HttpRequest.Builder request) {
      if (supportsPreauthentication()) {
         return activeAuthenticator.preauthenticate(request);
      }
      return request;
   }

   @Override
   public <T> CompletionStage<Optional<HttpResponse<T>>> authenticate(HttpResponse<T> response,
         HttpResponse.BodyHandler<?> bodyHandler, AuthenticationContext context) {
      List<String> headers = response.headers().allValues(WWW_AUTH);
      // A fresh exchange starts with no Authorization header; clear per-exchange history
      if (response.request().headers().firstValue(WWW_AUTH_RESP).isEmpty()) {
         context.challengedMechanisms.clear();
         context.attemptedMechanisms.clear();
      }
      List<String> candidates = new ArrayList<>();
      for (String header : headers) {
         int space = header.indexOf(' ');
         String mech = space >= 0 ? header.substring(0, space) : header;
         context.challengedMechanisms.add(mech);
         if (!candidates.contains(mech)) {
            candidates.add(mech);
         }
      }
      // Server may prune re-challenges after a mechanism has failed (e.g. BASIC removed after DIGEST failure)
      for (String mech : new ArrayList<>(context.challengedMechanisms)) {
         if (!candidates.contains(mech) && authenticatorMap.containsKey(mech)) {
            candidates.add(mech);
         }
      }
      return authenticate(response, bodyHandler, candidates.iterator(), context);
   }

   private <T> CompletionStage<Optional<HttpResponse<T>>> authenticate(HttpResponse<T> response,
         HttpResponse.BodyHandler<?> bodyHandler, Iterator<String> headers, AuthenticationContext context) {
      while (headers.hasNext()) {
         String header = headers.next();
         // Candidates are already mechanism names, not raw headers
         String mech = header;
         int space = mech.indexOf(' ');
         if (space >= 0) {
            mech = mech.substring(0, space);
         }
         if (context.attemptedMechanisms.contains(mech)) {
            continue;
         }
         HttpAuthenticator authenticator = authenticatorMap.get(mech);
         if (authenticator != null) {
            final String currentMech = mech;
            return authenticator.authenticate(response, bodyHandler, context).thenCompose(outcome -> {
               if (outcome.isEmpty()) {
                  context.attemptedMechanisms.add(currentMech);
                  return authenticate(response, bodyHandler, headers, context);
               }
               HttpResponse<T> r = outcome.get();
               if (r.statusCode() == 401 && headers.hasNext()) {
                  return authenticate(response, bodyHandler, headers, context);
               }
               if (r.statusCode() != 401) {
                  activeAuthenticator = authenticator;
                  context.challengedMechanisms.clear();
                  context.attemptedMechanisms.clear();
               }
               return CompletableFuture.completedFuture(outcome);
            });
         }
      }
      return CompletableFuture.completedFuture(Optional.empty());
   }
}
