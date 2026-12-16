package org.infinispan.commons.util;

import java.util.Properties;

/**
 * Utilities for redacting sensitive information when rendering configuration objects, e.g. in {@code toString()}
 * implementations. Property values whose keys refer to credentials (passwords, usernames, tokens) are replaced with a
 * fixed marker. Non-string keys and values are rendered defensively via {@link String#valueOf(Object)}.
 *
 * @since 16.4
 */
public final class Sensitive {

   private static final String[] KEY_MARKERS = {"password", "username", "token"};
   private static final String REDACTED = "***";

   private Sensitive() {
   }

   /**
    * Returns whether the property key refers to a credential (a password, username or token).
    */
   public static boolean isSensitiveKey(String key) {
      if (key == null) {
         return false;
      }
      String lowerCase = key.toLowerCase();
      for (String marker : KEY_MARKERS) {
         if (lowerCase.contains(marker)) {
            return true;
         }
      }
      return false;
   }

   /**
    * Returns a copy of the properties where the values of credential-like keys are replaced by a redaction marker.
    */
   public static Properties redacted(Properties properties) {
      Properties redacted = new Properties();
      properties.forEach((key, value) -> {
         String k = String.valueOf(key);
         redacted.setProperty(k, isSensitiveKey(k) ? REDACTED : String.valueOf(value));
      });
      return redacted;
   }
}
