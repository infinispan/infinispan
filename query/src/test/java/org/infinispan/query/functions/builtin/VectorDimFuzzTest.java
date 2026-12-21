package org.infinispan.query.functions.builtin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.DIM;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.boxed;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.call;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.dimension;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.floats;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.widen;

import org.infinispan.testing.jupiter.tags.Fuzz;

import com.code_intelligence.jazzer.api.FuzzedDataProvider;
import com.code_intelligence.jazzer.junit.FuzzTest;

/**
 * Jazzer fuzz test for {@code vectorDim}: vectors of fuzzer-chosen dimensions (including 0, 1, odd sizes and
 * typical embedding sizes) in every supported representation ({@code float[]}, {@code double[]} and collections
 * of numbers). Deterministic edge cases live in {@link VectorFunctionsTest}.
 */
@Fuzz
public class VectorDimFuzzTest {

   @FuzzTest(maxDuration = "5m")
   void fuzzDim(FuzzedDataProvider data) {
      int dim = dimension(data);
      float[] f = floats(data, dim);
      assertThat(call(DIM, (Object) f)).isEqualTo(dim);
      assertThat(call(DIM, (Object) widen(f))).isEqualTo(dim);
      assertThat(call(DIM, boxed(widen(f)))).isEqualTo(dim);
   }
}
