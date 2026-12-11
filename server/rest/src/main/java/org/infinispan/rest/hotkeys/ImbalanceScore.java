package org.infinispan.rest.hotkeys;

/**
 * Measures how unevenly traffic spreads over the entities of one level of the hot key hierarchy, such as the segments
 * of a cache or the nodes of a cluster.
 * <p>
 * The score is the coefficient of variation of the entities' access counts, normalized to the range 0..1: 0 when
 * every entity received the same number of accesses, 1 when a single entity received all of them.
 * </p>
 *
 * @since 16.4
 */
final class ImbalanceScore {

   private ImbalanceScore() { }

   /**
    * Computes the imbalance score of a set of access counts.
    *
    * @param counts the access count of every entity of the level, including the entities with no access
    * @return a value between 0 and 1; 0 when there are fewer than two entities or no access at all
    */
   public static double of(long ... counts) {
      int n = counts.length;
      if (n < 2)
         return 0;

      double sum = 0;
      for (long count : counts) {
         sum += count;
      }

      if (sum == 0)
         return 0;

      double mean = sum / n;
      double squares = 0;
      for (long count : counts) {
         double deviation = count - mean;
         squares += deviation * deviation;
      }
      double coeffVar = Math.sqrt(squares / n) / mean;

      // With n entities the coefficient of variation peaks at sqrt(n - 1), when one entity takes every access.
      // The cap only absorbs floating point rounding past that peak.
      return Math.min(1.0, coeffVar / Math.sqrt(n - 1));
   }
}
