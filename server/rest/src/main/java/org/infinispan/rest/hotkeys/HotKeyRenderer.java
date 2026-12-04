package org.infinispan.rest.hotkeys;

import java.nio.charset.Charset;

import org.infinispan.commons.dataconversion.Base16Codec;
import org.infinispan.commons.dataconversion.MediaType;
import org.infinispan.commons.dataconversion.internal.Json;
import org.infinispan.encoding.DataConversion;
import org.infinispan.rest.logging.Log;
import org.infinispan.rest.stream.CacheChunkedStream;

/**
 * Turns a key, in the form the cache stores it, into the text that the hot key endpoints return.
 *
 * @since 16.4
 */
final class HotKeyRenderer {

   private final String cacheName;
   private final DataConversion keyConversion;
   private final Charset charset;
   private boolean loggedFailure;

   /**
    * Creates a renderer that converts keys with a cache's key conversion.
    *
    * @param keyConversion the key conversion of the cache, from its storage media type to the media type to render
    */
   public HotKeyRenderer(String cacheName, DataConversion keyConversion) {
      this.cacheName = cacheName;
      this.keyConversion = keyConversion;
      this.charset = keyConversion.getRequestMediaType().getCharset();
   }

   /**
    * Renders a key for the response.
    *
    * <p>
    * A key whose conversion fails is rendered as hex. Use the stored bytes when the cache stores keys as bytes, otherwise,
    * of the UTF-8 bytes of its {@code toString()}.
    * </p>
    *
    * @param storageKey the key in the form the cache stores it
    * @return the key as a JSON value. The converted document when keys convert to JSON, a string holding the converted
    *         text otherwise, or a string holding the hex fallback when the conversion fails
    */
   public Json render(Object storageKey) {
      try {
         return convert(storageKey);
      } catch (Exception e) {
         if (!loggedFailure) {
            loggedFailure = true;
            Log.REST.hotKeyConversionFailed(cacheName, e);
         }
         // Fallback to hex display.
         return Json.make(Base16Codec.encode(CacheChunkedStream.readContentAsBytes(storageKey)));
      }
   }

   private Json convert(Object storageKey) {
      Object converted = keyConversion.fromStorage(storageKey);
      String text = converted instanceof byte[] bytes
            ? new String(bytes, charset)
            : String.valueOf(converted);

      // A JSON key is embedded as the value it holds.
      if (MediaType.APPLICATION_JSON.match(keyConversion.getRequestMediaType()))
         return Json.read(text);

      return Json.make(text);
   }
}
