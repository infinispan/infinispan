package org.infinispan.client.rest.impl.jdk.auth;

import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.security.PrivilegedActionException;
import java.security.PrivilegedExceptionAction;
import java.util.Base64;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;

import javax.security.auth.Subject;

import org.ietf.jgss.GSSContext;
import org.ietf.jgss.GSSException;
import org.ietf.jgss.GSSManager;
import org.ietf.jgss.GSSName;
import org.ietf.jgss.Oid;
import org.infinispan.client.rest.configuration.AuthenticationConfiguration;

public class NegotiateAuthenticator extends HttpAuthenticator {
   private static final String SPNEGO_OID = "1.3.6.1.5.5.2";
   public static final byte[] EMPTY = {};
   private final GSSManager gssManager;
   private final Oid oid;
   private final AtomicReference<String> token = new AtomicReference<>();
   private final String overrideHost;

   public NegotiateAuthenticator(HttpClient client, AuthenticationConfiguration configuration) {
      this(client, configuration, GSSManager.getInstance());
   }

   NegotiateAuthenticator(HttpClient client, AuthenticationConfiguration configuration, GSSManager gssManager) {
      super(client, configuration);
      overrideHost = configuration.properties().getProperty("infinispan.negotiate.host-override");
      this.gssManager = gssManager;
      try {
         this.oid = new Oid(SPNEGO_OID);
      } catch (GSSException e) {
         throw new RuntimeException(e); // This will never happen
      }
   }

   @Override
   public <T> CompletionStage<Optional<HttpResponse<T>>> authenticate(HttpResponse<T> response,
         HttpResponse.BodyHandler<?> bodyHandler, AuthenticationContext context) {
      if (!context.tryAttempt(this, 1)) {
         // Only a single SPNEGO exchange is supported, so do not retry the same challenge indefinitely
         return CompletableFuture.completedFuture(Optional.empty());
      }
      try {
         HttpRequest request = response.request();
         String host = overrideHost == null ? request.uri().getHost() : overrideHost;
         token.set(generateToken(EMPTY, host));
         HttpRequest.Builder newRequest = copyRequest(request, (n, v) -> true).header(WWW_AUTH_RESP, "Negotiate " + token.get());
         return client.sendAsync(newRequest.build(), (HttpResponse.BodyHandler<T>) bodyHandler).thenApply(Optional::of);
      } catch (GSSException e) {
         throw new AuthenticationException(e.getMessage(), e);
      }
   }

   protected String generateToken(byte[] input, String authServer) throws GSSException {
      GSSName serverName = gssManager.createName("HTTP@" + authServer, GSSName.NT_HOSTBASED_SERVICE);
      GSSContext gssContext = gssManager.createContext(serverName.canonicalize(oid), oid, null, GSSContext.DEFAULT_LIFETIME);
      gssContext.requestMutualAuth(true);
      try {
         byte[] bytes = Subject.doAs(configuration.clientSubject(), (PrivilegedExceptionAction<byte[]>) () ->
               gssContext.initSecContext(input, 0, input.length)
         );
         return Base64.getEncoder().encodeToString(bytes);
      } catch (PrivilegedActionException e) {
         throw new SecurityException(e);
      }
   }
}
