package org.infinispan.client.rest.impl.jdk.auth;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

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

   private static final int MAX_ROUNDS = 16;

   private final Map<HttpAuthenticator, AtomicInteger> attempts = new ConcurrentHashMap<>();
   private final AtomicInteger rounds = new AtomicInteger();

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
