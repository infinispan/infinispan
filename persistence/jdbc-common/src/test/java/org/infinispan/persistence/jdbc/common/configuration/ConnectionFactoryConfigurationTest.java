package org.infinispan.persistence.jdbc.common.configuration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.infinispan.commons.configuration.attributes.AttributeSet;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Verifies that credentials are never exposed by the toString() of the JDBC connection factory configurations.
 */
@Tag("unit")
public class ConnectionFactoryConfigurationTest {

   private static final String CONNECTION_URL = "jdbc:postgresql://dbuser:dbpassword@localhost:5432/infinispan";

   @Test
   public void testToStringDoesNotExposeCredentials() {
      AttributeSet attributes = AbstractUnmanagedConnectionFactoryConfiguration.attributeSet();
      attributes.attribute(AbstractUnmanagedConnectionFactoryConfiguration.USERNAME).set("dbuser");
      attributes.attribute(AbstractUnmanagedConnectionFactoryConfiguration.PASSWORD).set("dbpassword");
      attributes.attribute(AbstractUnmanagedConnectionFactoryConfiguration.CONNECTION_URL).set(CONNECTION_URL);
      SimpleConnectionFactoryConfiguration configuration = new SimpleConnectionFactoryConfiguration(attributes.protect());

      String s = configuration.toString();
      assertFalse(s.contains("dbpassword"));
      assertFalse(s.contains("dbuser"));
      assertTrue(s.contains("username=***"));
      assertTrue(s.contains("password=***"));
      // The connection URL may embed credentials, so the whole value is redacted
      assertTrue(s.contains("connection-url=***"));
      // The actual values are still accessible programmatically
      assertEquals("dbuser", configuration.username());
      assertEquals("dbpassword", configuration.password());
      assertEquals(CONNECTION_URL, configuration.connectionUrl());
   }
}
