package org.infinispan.core.test.jupiter;

import org.infinispan.commons.jdkspecific.CallerId;

/**
 * Generates keys and values which are unique to the test method that requests them.
 * <p>
 * Tests sharing a cache manager would otherwise be able to see each other's entries, e.g. when a test only shares the
 * cluster with other tests but defines its own caches, or when it uses a cache defined by the configuration file.
 * Including the name of the calling method makes the entries of one test invisible to the others.
 * <p>
 * Example:
 * <pre>{@code
 * cache.put(key(), value());              // "k0-myTest" / "v0-myTest"
 * cache.put(key(1), value(1));            // "k1-myTest" / "v1-myTest"
 * cache.put(key(1, "pre"), value(1, "x")); // "pre-k1-myTest" / "x-v1-myTest"
 * }</pre>
 *
 * @since 16.2
 */
public final class TestData {

   private TestData() {
   }

   /**
    * Returns a key for the calling test method.
    */
   public static String key() {
      return build("k", 0, null);
   }

   /**
    * Returns the key with the given index for the calling test method.
    */
   public static String key(int index) {
      return build("k", index, null);
   }

   /**
    * Returns the key with the given index and prefix for the calling test method.
    */
   public static String key(int index, String prefix) {
      return build("k", index, prefix);
   }

   /**
    * Returns a value for the calling test method.
    */
   public static String value() {
      return build("v", 0, null);
   }

   /**
    * Returns the value with the given index for the calling test method.
    */
   public static String value(int index) {
      return build("v", index, null);
   }

   /**
    * Returns the value with the given index and prefix for the calling test method.
    */
   public static String value(int index, String prefix) {
      return build("v", index, prefix);
   }

   private static String build(String kind, int index, String prefix) {
      // Every public method above calls this one directly, so the frames are always:
      // CallerId.getCallerMethodName, build, key/value, test method
      String name = kind + index + "-" + CallerId.getCallerMethodName(3);
      return prefix == null ? name : prefix + "-" + name;
   }
}
