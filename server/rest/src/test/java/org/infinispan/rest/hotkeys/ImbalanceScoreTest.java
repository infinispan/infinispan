package org.infinispan.rest.hotkeys;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import org.testng.annotations.Test;

/**
 * Tests the edge cases of {@link ImbalanceScore}. Full imbalance, one entity taking every access, is covered through
 * REST by {@code HotKeysResourceTest}.
 *
 * @since 16.4
 */
@Test(groups = "unit", testName = "rest.hotkeys.ImbalanceScoreTest")
public class ImbalanceScoreTest {

   public void testUniformTrafficScoresZero() {
      assertThat(ImbalanceScore.of(5, 5, 5, 5)).as("same count on every entity").isCloseTo(0.0, within(1e-9));
   }

   public void testNoTrafficScoresZero() {
      assertThat(ImbalanceScore.of(0, 0, 0)).as("no access on any entity").isZero();
   }

   public void testFewerThanTwoEntitiesScoreZero() {
      assertThat(ImbalanceScore.of(7)).as("a single entity").isZero();
      assertThat(ImbalanceScore.of()).as("no entity").isZero();
   }

   public void testPartialImbalance() {
      // Counts 3 and 1: mean 2, population standard deviation 1, coefficient of variation 0.5.
      // With two entities the maximum is sqrt(2 - 1) = 1, so the score is 0.5.
      assertThat(ImbalanceScore.of(3, 1)).as("counts 3 and 1").isCloseTo(0.5, within(1e-9));
   }
}
