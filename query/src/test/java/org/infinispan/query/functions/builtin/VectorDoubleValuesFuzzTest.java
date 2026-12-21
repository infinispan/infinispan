package org.infinispan.query.functions.builtin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.DOT;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.NORM;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.call;
import static org.infinispan.query.functions.builtin.VectorFunctionsFuzzSupport.referenceDot;

import org.infinispan.testing.jupiter.tags.Fuzz;

import com.code_intelligence.jazzer.api.FuzzedDataProvider;
import com.code_intelligence.jazzer.junit.FuzzTest;

/**
 * Jazzer fuzz test checking that {@code double[]} values are not narrowed to {@code float} by
 * {@code vectorNorm} and {@code vectorDot}, and that {@code vectorNorm} neither overflows nor underflows when the
 * components are scaled to extreme magnitudes: squaring a component above 1e154 overflows and squaring one
 * below 1e-162 underflows, although the norm itself is representable.
 */
@Fuzz
public class VectorDoubleValuesFuzzTest {

   // the squares of the components are exact reference values only inside [-1, 1] (scale 2^0), and the largest
   // scaled norm, 2^900 * sqrt(32), is far from overflowing
   private static final int MAX_EXPONENT = 900;

   @FuzzTest(maxDuration = "5m")
   void fuzzDoubleValuesAreNotNarrowed(FuzzedDataProvider data) {
      double[] v = new double[data.consumeInt(1, 32)];
      for (int i = 0; i < v.length; i++) {
         v[i] = data.consumeRegularDouble(-1, 1);
      }
      assertNorm(v);
      assertThat(call(DOT, v, v)).isEqualTo(referenceDot(v, v));

      // the same vector scaled by a power of two, which is exact, up to magnitudes whose squares are not finite
      int exponent = data.consumeInt(-MAX_EXPONENT, MAX_EXPONENT);
      double[] scaled = new double[v.length];
      for (int i = 0; i < v.length; i++) {
         scaled[i] = Math.scalb(v[i], exponent);
      }
      assertNorm(scaled);
   }

   private static void assertNorm(double[] v) {
      double expected = referenceNorm(v);
      double tolerance = 1e-12 * expected + 4 * Double.MIN_VALUE;
      assertThat((Double) call(NORM, (Object) v)).isFinite().isEqualTo(expected, within(tolerance));
   }

   /** The norm computed on the vector normalized by its largest component, where squaring is always safe. */
   private static double referenceNorm(double[] v) {
      double max = 0;
      for (double d : v) {
         max = Math.max(max, Math.abs(d));
      }
      if (max == 0) {
         return 0;
      }
      int exponent = Math.getExponent(max);
      double[] normalized = new double[v.length];
      for (int i = 0; i < v.length; i++) {
         normalized[i] = Math.scalb(v[i], -exponent);
      }
      return Math.scalb(Math.sqrt(referenceDot(normalized, normalized)), exponent);
   }
}
