package org.infinispan.rest.hotkeys;

import java.util.Locale;

import org.infinispan.rest.logging.Log;

/**
 * Which nodes a hot keys response covers, from the {@code scope} query parameter.
 *
 * @since 16.4
 */
enum HotKeysScope {
   /**
    * The node handling the request.
    */
   LOCAL,

   /**
    * Every cluster member.
    */
   CLUSTER;

   /**
    * Parses the {@code scope} query parameter.
    *
    * @param value the parameter value, case insensitive, or {@code null} when the request does not set it
    * @param scope the scope to use when the parameter is absent; it differs between endpoints
    * @return the matching scope, or {@code defaultScope} when the parameter is absent
    * @throws IllegalArgumentException if the value names no scope; the message names the parameter and the value
    */
   public static HotKeysScope fromParameter(String value, HotKeysScope scope) {
      if (value == null)
         return scope;

      try {
         return valueOf(value.toUpperCase(Locale.ROOT));
      } catch (IllegalArgumentException ignore) {
         throw Log.REST.illegalArgument("scope", value);
      }
   }
}
