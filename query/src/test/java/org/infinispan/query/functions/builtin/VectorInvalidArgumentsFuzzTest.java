package org.infinispan.query.functions.builtin;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.DIM;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.DOT;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.NORM;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.call;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.invalidValue;

import org.infinispan.testing.jupiter.tags.Fuzz;

import com.code_intelligence.jazzer.api.FuzzedDataProvider;
import com.code_intelligence.jazzer.junit.FuzzTest;

/**
 * Jazzer fuzz test checking that {@code vectorDim}, {@code vectorNorm} and {@code vectorDot} (in either
 * argument position) reject values that are not vectors.
 */
@Fuzz
public class VectorInvalidArgumentsFuzzTest {

   @FuzzTest(maxDuration = "5m")
   void fuzzInvalidArgumentsAreRejected(FuzzedDataProvider data) {
      Object invalid = invalidValue(data);
      assertThatThrownBy(() -> call(DIM, invalid)).as("vectorDim(%s)", invalid).isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> call(NORM, invalid)).as("vectorNorm(%s)", invalid).isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> call(DOT, invalid, new float[]{1f})).as("vectorDot(%s, ..)", invalid).isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> call(DOT, new float[]{1f}, invalid)).as("vectorDot(.., %s)", invalid).isInstanceOf(IllegalArgumentException.class);
   }
}
