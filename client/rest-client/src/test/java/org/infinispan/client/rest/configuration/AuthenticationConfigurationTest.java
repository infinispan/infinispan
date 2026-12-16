package org.infinispan.client.rest.configuration;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Properties;

import org.junit.jupiter.api.Test;

/**
 * Verifies that credentials are never exposed by {@link AuthenticationConfiguration#toString()}, including when it is
 * rendered transitively by {@link SecurityConfiguration} and {@link RestClientConfiguration}.
 */
public class AuthenticationConfigurationTest {

   private static final String USERNAME = "admin";
   private static final String PASSWORD = "s3cret-Passw0rd";

   @Test
   public void testToStringDoesNotExposeCredentials() {
      Properties properties = new Properties();
      properties.setProperty(RestClientConfigurationProperties.AUTH_PASSWORD, PASSWORD);
      properties.setProperty(RestClientConfigurationProperties.AUTH_USERNAME, USERNAME);
      properties.setProperty("infinispan.rest.protocol", "HTTP20");
      AuthenticationConfiguration authentication = new AuthenticationConfiguration(null, true, "BASIC", "default",
            USERNAME, PASSWORD.toCharArray(), properties);

      String s = authentication.toString();
      assertFalse(s.contains(PASSWORD));
      assertFalse(s.contains(USERNAME));
      assertTrue(s.contains("password=***"));
      // Non-sensitive properties are still rendered
      assertTrue(s.contains("infinispan.rest.protocol=HTTP20"));
   }

   @Test
   public void testConfigurationToStringDoesNotExposeCredentials() {
      RestClientConfiguration configuration = new RestClientConfigurationBuilder()
            .addServer().host("localhost").port(11222)
            .security().authentication().enable().username(USERNAME).password(PASSWORD.toCharArray())
            .build();

      String s = configuration.toString();
      assertFalse(s.contains(PASSWORD));
      assertFalse(s.contains(USERNAME));
   }
}
