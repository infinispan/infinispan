package org.infinispan.query.functions.builtin;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.infinispan.query.functions.QueryFunction;

import com.code_intelligence.jazzer.api.FuzzedDataProvider;

/**
 * Shared helpers for the vector function fuzz tests. Jazzer only runs one {@code @FuzzTest} method per test class,
 * so each fuzz method lives in its own class ({@link VectorDimFuzzTest}, {@link VectorNormFuzzTest},
 * {@link VectorDotFuzzTest}, {@link VectorDoubleValuesFuzzTest}, {@link VectorArbitraryFloatsFuzzTest},
 * {@link VectorDotDimensionMismatchFuzzTest} and {@link VectorInvalidArgumentsFuzzTest}) and they all delegate
 * the input generation and reference computations to this class.
 */
final class VectorFunctionsFuzzSupport {

   static final int[] DIMENSIONS = {0, 1, 2, 3, 7, 8, 15, 16, 17, 64, 100, 255, 768, 1536, 3072};
   static final int MAX_ARBITRARY_DIMENSION = 300;

   static final QueryFunction DIM = new VectorFunctions.VectorDim();
   static final QueryFunction NORM = new VectorFunctions.VectorNorm();
   static final QueryFunction DOT = new VectorFunctions.VectorDot();

   private VectorFunctionsFuzzSupport() {
   }

   static Object invalidValue(FuzzedDataProvider data) {
      return switch (data.consumeInt(0, 12)) {
         case 0 -> data.consumeString(16);
         case 1 -> data.consumeInt();
         case 2 -> data.consumeDouble();
         case 3 -> data.consumeBoolean();
         case 4 -> data.consumeChar();
         case 5 -> new int[]{data.consumeInt(), data.consumeInt()};
         case 6 -> new long[]{data.consumeLong(), data.consumeLong()};
         case 7 -> new String[]{data.consumeString(8)};
         case 8 -> new Object[]{data.consumeFloat()};
         case 9 -> List.of(data.consumeString(8), data.consumeString(8));
         case 10 -> Arrays.asList(data.consumeFloat(), null);
         case 11 -> List.of(data.consumeFloat(), data.consumeString(8));
         default -> new Object();
      };
   }

   /**
    * Either one of the interesting dimensions or an arbitrary small one, so the fuzzer can also find its own sizes.
    */
   static int dimension(FuzzedDataProvider data) {
      return data.consumeBoolean() ? data.pickValue(DIMENSIONS) : data.consumeInt(0, MAX_ARBITRARY_DIMENSION);
   }

   static Object call(QueryFunction f, Object... args) {
      return f.evaluate(Arrays.asList(args), null);
   }

   static float[] floats(FuzzedDataProvider data, int dim) {
      float[] v = new float[dim];
      for (int i = 0; i < dim; i++) {
         v[i] = data.consumeRegularFloat(-100f, 100f);
      }
      return v;
   }

   static double[] widen(float[] v) {
      double[] d = new double[v.length];
      for (int i = 0; i < v.length; i++) {
         d[i] = v[i];
      }
      return d;
   }

   static List<Number> boxed(double[] v) {
      List<Number> l = new ArrayList<>(v.length);
      for (double d : v) {
         l.add(d);
      }
      return l;
   }

   static double referenceDot(double[] a, double[] b) {
      double sum = 0;
      for (int i = 0; i < a.length; i++) {
         sum += a[i] * b[i];
      }
      return sum;
   }
}
