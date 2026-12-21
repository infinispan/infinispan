package org.infinispan.query.functions.builtin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.NORM;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.boxed;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.call;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.dimension;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.floats;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.referenceDot;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.widen;

import org.infinispan.testing.jupiter.tags.Fuzz;

import com.code_intelligence.jazzer.api.FuzzedDataProvider;
import com.code_intelligence.jazzer.junit.FuzzTest;

/**
 * Jazzer fuzz test for {@code vectorNorm}: vectors of fuzzer-chosen dimensions in every supported representation
 * ({@code float[]}, {@code double[]} and collections of numbers), checked against a straightforward reference
 * computation. Deterministic edge cases live in {@link VectorFunctionsTest}.
 */
@Fuzz
public class VectorNormFuzzTest {

   @FuzzTest(maxDuration = "5m")
   void fuzzNorm(FuzzedDataProvider data) {
      int dim = dimension(data);
      float[] f = floats(data, dim);
      double[] d = widen(f);
      double expected = Math.sqrt(referenceDot(d, d));
      double tolerance = 1e-9 * Math.max(1, expected);

      assertThat((Double) call(NORM, (Object) f)).as("float[] dim=%d", dim).isEqualTo(expected, within(tolerance));
      assertThat((Double) call(NORM, (Object) d)).as("double[] dim=%d", dim).isEqualTo(expected, within(tolerance));
      assertThat((Double) call(NORM, boxed(d))).as("collection dim=%d", dim).isEqualTo(expected, within(tolerance));

      // non-negative, and scaling the vector scales the norm
      assertThat(expected).isGreaterThanOrEqualTo(0);
      double[] scaled = new double[dim];
      for (int i = 0; i < dim; i++) {
         scaled[i] = d[i] * 2;
      }
      assertThat((Double) call(NORM, (Object) scaled)).isEqualTo(expected * 2, within(2 * tolerance));
   }
}
