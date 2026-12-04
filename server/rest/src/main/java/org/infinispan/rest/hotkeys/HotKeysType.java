package org.infinispan.rest.hotkeys;

import java.util.Locale;

import org.infinispan.rest.logging.Log;

/**
 * Which ranked key lists a hot keys response includes, from the {@code type} query parameter.
 * <p>
 * The type selects key lists only; read and write counts are always reported.
 * </p>
 *
 * @since 16.4
 */
enum HotKeysType {
   READS,
   WRITES,
   ALL;

   /**
    * Parses the {@code type} query parameter.
    *
    * @param value the parameter value, case insensitive, or {@code null} when the request does not set it
    * @return the matching type, or {@link #ALL} when the parameter is absent
    * @throws IllegalArgumentException if the value names no type
    */
   public static HotKeysType fromParameter(String value) {
      if (value == null)
         return ALL;

      try {
         return valueOf(value.toUpperCase(Locale.ROOT));
      } catch (IllegalArgumentException ignore) {
         throw Log.REST.illegalArgument("type", value);
      }
   }

   /**
    * Tells whether the response lists the most read keys.
    *
    * @return {@code true} for {@link #READS} and {@link #ALL}
    */
   public boolean includeReads() {
      return this != WRITES;
   }

   /**
    * Tells whether the response lists the most written keys.
    *
    * @return {@code true} for {@link #WRITES} and {@link #ALL}
    */
   public boolean includeWrites() {
      return this != READS;
   }
}
