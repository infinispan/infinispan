package org.infinispan.client.rest.impl.jdk.auth;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Per-exchange authentication state.
 * <p>
 * A new instance is created for every client request and shared by all the challenge/response rounds triggered by
 * that request. It records how many times each authenticator has been attempted, so a mechanism which has already
 * failed is not retried indefinitely within the same exchange, and it bounds the total number of rounds regardless of
 * how the individual authenticators behave.
 *
 * @since 16.4
 */
public final class AuthenticationContext {

   private static final int MAX_ROUNDS = 32;

   private final Map<HttpAuthenticator, AtomicInteger> attempts = new ConcurrentHashMap<>();
   private final AtomicInteger rounds = new AtomicInteger();

   // Digest per-request state (moved from authenticator instance to avoid sharing across concurrent requests)
   volatile String lastNonce;
   final AtomicLong nonceCount = new AtomicLong();
   volatile String cnonce;
   volatile boolean preauthenticated;

   // AutoDetect per-exchange mechanism history (to handle server pruning BASIC from later challenges)
   final java.util.Set<String> challengedMechanisms = java.util.concurrent.ConcurrentHashMap.newKeySet();
   final java.util.Set<String> attemptedMechanisms = java.util.concurrent.ConcurrentHashMap.newKeySet();

   /**
    * @return {@code true} if another authentication round is allowed for this exchange.
    */
   public boolean tryNextRound() {
      return rounds.incrementAndGet() <= MAX_ROUNDS;
   }

   /**
    * Registers an attempt for {@code authenticator}.
    *
    * @return {@code true} if the authenticator has not exceeded {@code maxAttempts}.
    */
   public boolean tryAttempt(HttpAuthenticator authenticator, int maxAttempts) {
      return attempts.computeIfAbsent(authenticator, a -> new AtomicInteger()).incrementAndGet() <= maxAttempts;
   }

   /**
    * Forgets the attempts recorded for {@code authenticator}, e.g. after invalidating cached credentials.
    */
   public void reset(HttpAuthenticator authenticator) {
      attempts.remove(authenticator);
   }
}
