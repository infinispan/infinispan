package org.infinispan.client.rest.configuration;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Properties;

import org.junit.jupiter.api.Test;

public class RestClientConfigurationBuilderTest {

   @Test
   public void testPingOnCreateIsEnabledByDefault() {
      RestClientConfiguration configuration = new RestClientConfigurationBuilder().build();

      assertTrue(configuration.pingOnCreate());
   }

   @Test
   public void testPingOnCreateCanBeDisabledWithAProperty() {
      Properties properties = new Properties();
      properties.setProperty(RestClientConfigurationProperties.PING_ON_CREATE, "false");

      RestClientConfiguration configuration = new RestClientConfigurationBuilder().withProperties(properties).build();

      assertFalse(configuration.pingOnCreate());
   }

   @Test
   public void testPingOnCreateCanBeEnabledWithAProperty() {
      Properties properties = new Properties();
      properties.setProperty(RestClientConfigurationProperties.PING_ON_CREATE, "true");

      RestClientConfiguration configuration = new RestClientConfigurationBuilder().pingOnCreate(false).withProperties(properties).build();

      assertTrue(configuration.pingOnCreate());
   }
}
