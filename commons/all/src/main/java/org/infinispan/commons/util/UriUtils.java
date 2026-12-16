package org.infinispan.commons.util;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;

/**
 * Utilities for handling URI components.
 *
 * @since 16.4
 */
public final class UriUtils {

   private UriUtils() {
   }

   /**
    * Percent-decodes a raw URI component according to RFC 3986, e.g. {@code p%40ssw0rd} becomes {@code p@ssw0rd}.
    * Unlike {@link URLDecoder#decode(String, java.nio.charset.Charset)}, a literal {@code +} is left untouched since
    * it is not an escape character in URIs. The input is expected to come from a parsed {@link java.net.URI}, which
    * already rejects malformed escape sequences; passing malformed sequences results in an
    * {@link IllegalArgumentException} that does not include the input.
    */
   public static String decode(String raw) {
      if (raw == null || raw.indexOf('%') < 0) {
         return raw;
      }
      return URLDecoder.decode(raw.replace("+", "%2B"), StandardCharsets.UTF_8);
   }

   /**
    * Percent-decodes each element of a raw URI component array.
    *
    * @see #decode(String)
    */
   public static String[] decode(String[] raw) {
      String[] decoded = new String[raw.length];
      for (int i = 0; i < raw.length; i++) {
         decoded[i] = decode(raw[i]);
      }
      return decoded;
   }
}
