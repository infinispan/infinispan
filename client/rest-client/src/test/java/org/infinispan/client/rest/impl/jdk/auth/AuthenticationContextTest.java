package org.infinispan.client.rest.impl.jdk.auth;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import org.junit.jupiter.api.Test;

public class AuthenticationContextTest {

   @Test
   public void testAttemptsAreBoundedPerAuthenticator() {
      AuthenticationContext context = new AuthenticationContext();
      HttpAuthenticator authenticator = mock(HttpAuthenticator.class);

      assertThat(context.tryAttempt(authenticator, 2)).isTrue();
      assertThat(context.tryAttempt(authenticator, 2)).isTrue();
      assertThat(context.tryAttempt(authenticator, 2)).isFalse();

      context.reset(authenticator);
      assertThat(context.tryAttempt(authenticator, 2)).isTrue();
   }

   @Test
   public void testRoundsAreBoundedPerExchange() {
      AuthenticationContext context = new AuthenticationContext();

      for (int i = 0; i < 16; i++) {
         assertThat(context.tryNextRound()).isTrue();
      }
      assertThat(context.tryNextRound()).isFalse();
   }
}
