package org.infinispan.client.rest.configuration;

import java.util.Properties;

import javax.security.auth.Subject;

import org.infinispan.commons.util.Sensitive;

/**
 * AuthenticationConfiguration.
 *
 * @author Tristan Tarrant
 * @since 10.0
 */
public record AuthenticationConfiguration(Subject clientSubject, boolean enabled, String mechanism, String realm,
                                          String username, char[] password, Properties properties) {

   @Override
   public String toString() {
      return "AuthenticationConfiguration[" +
            "clientSubject=" + clientSubject +
            ", enabled=" + enabled +
            ", mechanism=" + mechanism +
            ", realm=" + realm +
            ", username=" + redact(username) +
            ", password=" + (password == null ? "null" : "***") +
            ", properties=" + Sensitive.redacted(properties) +
            ']';
   }

   private static String redact(String value) {
      return value == null ? "null" : "***";
   }
}
