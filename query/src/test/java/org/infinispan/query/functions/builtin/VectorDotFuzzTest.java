package org.infinispan.query.functions.builtin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.DOT;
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
 * Jazzer fuzz test for {@code vectorDot}: vectors of fuzzer-chosen dimensions in every supported representation
 * ({@code float[]}, {@code double[]} and collections of numbers, including mixed representations), checked
 * against a straightforward reference computation. Deterministic edge cases live in
 * {@link VectorFunctionsTest}.
 */
@Fuzz
public class VectorDotFuzzTest {

   @FuzzTest(maxDuration = "5m")
   void fuzzDot(FuzzedDataProvider data) {
      int dim = dimension(data);
      float[] a = floats(data, dim);
      float[] b = floats(data, dim);
      double expected = referenceDot(widen(a), widen(b));
      double tolerance = 1e-9 * Math.max(1, Math.abs(expected));

      assertThat((Double) call(DOT, a, b)).as("float[] dim=%d", dim).isEqualTo(expected, within(tolerance));
      assertThat((Double) call(DOT, widen(a), widen(b))).as("double[] dim=%d", dim).isEqualTo(expected, within(tolerance));
      // representations can be mixed, typically a stored value against a bound parameter
      assertThat((Double) call(DOT, boxed(widen(a)), b)).as("mixed dim=%d", dim).isEqualTo(expected, within(tolerance));
      assertThat((Double) call(DOT, a, widen(b))).as("mixed dim=%d", dim).isEqualTo(expected, within(tolerance));

      // commutative, and the dot product of a vector with itself is the squared norm
      assertThat(call(DOT, a, b)).isEqualTo(call(DOT, b, a));
      double norm = (Double) call(NORM, (Object) a);
      assertThat((Double) call(DOT, a, a)).isEqualTo(norm * norm, within(1e-9 * Math.max(1, norm * norm)));
   }
}
