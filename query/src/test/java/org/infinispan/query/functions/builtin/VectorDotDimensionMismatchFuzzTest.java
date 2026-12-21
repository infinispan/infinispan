package org.infinispan.query.functions.builtin;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.DOT;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.call;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.dimension;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.floats;

import org.infinispan.testing.jupiter.tags.Fuzz;

import com.code_intelligence.jazzer.api.FuzzedDataProvider;
import com.code_intelligence.jazzer.junit.FuzzTest;

/**
 * Jazzer fuzz test checking that {@code vectorDot} rejects vectors of different dimensions, in either argument
 * order.
 */
@Fuzz
public class VectorDotDimensionMismatchFuzzTest {

   @FuzzTest(maxDuration = "5m")
   void fuzzDotDimensionMismatch(FuzzedDataProvider data) {
      int dimA = dimension(data);
      int dimB = dimA + data.consumeInt(1, 5);
      float[] a = floats(data, dimA);
      float[] b = floats(data, dimB);
      assertThatThrownBy(() -> call(DOT, a, b))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("dimension");
      assertThatThrownBy(() -> call(DOT, b, a))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("dimension");
   }
}
