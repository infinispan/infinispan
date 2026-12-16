package org.infinispan.commons.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Properties;

import org.junit.jupiter.api.Test;

public class SensitiveTest {

   @Test
   public void testIsSensitiveKey() {
      assertTrue(Sensitive.isSensitiveKey("infinispan.client.hotrod.auth_password"));
      assertTrue(Sensitive.isSensitiveKey("infinispan.client.hotrod.auth_username"));
      assertTrue(Sensitive.isSensitiveKey("infinispan.client.hotrod.auth_token"));
      assertTrue(Sensitive.isSensitiveKey("KEY_STORE_PASSWORD"));
      assertTrue(Sensitive.isSensitiveKey("trust-store-token"));
      assertFalse(Sensitive.isSensitiveKey("socket_timeout"));
      assertFalse(Sensitive.isSensitiveKey("max_retries"));
      assertFalse(Sensitive.isSensitiveKey(null));
   }

   @Test
   public void testRedacted() {
      Properties properties = new Properties();
      properties.setProperty("auth_password", "s3cret");
      properties.setProperty("auth_username", "admin");
      properties.setProperty("socket_timeout", "5000");

      Properties redacted = Sensitive.redacted(properties);

      assertEquals("***", redacted.getProperty("auth_password"));
      assertEquals("***", redacted.getProperty("auth_username"));
      assertEquals("5000", redacted.getProperty("socket_timeout"));
      // The original properties are untouched
      assertEquals("s3cret", properties.getProperty("auth_password"));
   }

   @Test
   public void testRedactedToleratesNonStringKeysAndValues() {
      Properties properties = new Properties();
      properties.put(new Object(), new Object());
      properties.put("auth_password", "s3cret");

      Properties redacted = Sensitive.redacted(properties);
      assertEquals(2, redacted.size());
      assertEquals("***", redacted.getProperty("auth_password"));
   }
}
