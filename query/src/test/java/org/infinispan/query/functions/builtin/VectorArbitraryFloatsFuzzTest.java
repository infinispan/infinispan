package org.infinispan.query.functions.builtin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.DIM;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.DOT;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.NORM;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.call;

import org.infinispan.testing.jupiter.tags.Fuzz;

import com.code_intelligence.jazzer.api.FuzzedDataProvider;
import com.code_intelligence.jazzer.junit.FuzzTest;

/**
 * Jazzer fuzz test checking that arbitrary floats, including NaN and infinities, are accepted as valid vectors
 * by {@code vectorDim}, {@code vectorNorm} and {@code vectorDot} and never fail unexpectedly.
 */
@Fuzz
public class VectorArbitraryFloatsFuzzTest {

   @FuzzTest(maxDuration = "5m")
   void fuzzArbitraryFloatsAreAccepted(FuzzedDataProvider data) {
      int dim = data.consumeInt(0, 64);
      float[] a = new float[dim];
      float[] b = new float[dim];
      for (int i = 0; i < dim; i++) {
         a[i] = data.consumeFloat();
         b[i] = data.consumeFloat();
      }
      assertThat(call(DIM, (Object) a)).isEqualTo(dim);
      assertThat(call(NORM, (Object) a)).isInstanceOf(Double.class);
      assertThat(call(DOT, a, b)).isInstanceOf(Double.class);
   }
}
