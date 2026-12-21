package org.infinispan.query.functions.builtin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.infinispan.query.functions.QueryFunction;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Deterministic tests for {@code vectorDim}, {@code vectorNorm} and {@code vectorDot}: the fixed dimension sweep and
 * the edge cases that need exact inputs (special floating point values, nulls, wrong arity), which a fuzzer would
 * only hit by chance. Randomised coverage lives in the {@code Vector*FuzzTest} classes (one per fuzz method, as Jazzer only runs one
 * {@code @FuzzTest} per class), which only run with the
 * {@code fuzz} profile.
 */
@Tag("unit")
public class VectorFunctionsTest {

   private static final int[] DIMENSIONS = {0, 1, 2, 3, 7, 8, 15, 16, 17, 64, 100, 255, 768, 1536, 3072};

   private static final QueryFunction DIM = new VectorFunctions.VectorDim();
   private static final QueryFunction NORM = new VectorFunctions.VectorNorm();
   private static final QueryFunction DOT = new VectorFunctions.VectorDot();

   private static Object call(QueryFunction f, Object... args) {
      return f.evaluate(Arrays.asList(args), null);
   }

   private static float[] vector(int dim, int salt) {
      float[] v = new float[dim];
      for (int i = 0; i < dim; i++) {
         v[i] = (float) (Math.sin(i * 0.37 + salt) * 50);
      }
      return v;
   }

   private static double[] widen(float[] v) {
      double[] d = new double[v.length];
      for (int i = 0; i < v.length; i++) {
         d[i] = v[i];
      }
      return d;
   }

   private static List<Number> boxed(double[] v) {
      List<Number> l = new ArrayList<>(v.length);
      for (double d : v) {
         l.add(d);
      }
      return l;
   }

   private static double referenceDot(double[] a, double[] b) {
      double sum = 0;
      for (int i = 0; i < a.length; i++) {
         sum += a[i] * b[i];
      }
      return sum;
   }

   @Test
   public void testDimensionSweep() {
      for (int dim : DIMENSIONS) {
         float[] a = vector(dim, 1);
         float[] b = vector(dim, 2);
         double[] da = widen(a);
         double[] db = widen(b);
         double norm = Math.sqrt(referenceDot(da, da));
         double dot = referenceDot(da, db);
         double normTolerance = 1e-9 * Math.max(1, norm);
         double dotTolerance = 1e-9 * Math.max(1, Math.abs(dot));

         assertThat(call(DIM, (Object) a)).as("dim float[] %d", dim).isEqualTo(dim);
         assertThat(call(DIM, (Object) da)).as("dim double[] %d", dim).isEqualTo(dim);
         assertThat(call(DIM, boxed(da))).as("dim collection %d", dim).isEqualTo(dim);

         assertThat((Double) call(NORM, (Object) a)).as("norm float[] %d", dim).isEqualTo(norm, within(normTolerance));
         assertThat((Double) call(NORM, (Object) da)).as("norm double[] %d", dim).isEqualTo(norm, within(normTolerance));
         assertThat((Double) call(NORM, boxed(da))).as("norm collection %d", dim).isEqualTo(norm, within(normTolerance));

         assertThat((Double) call(DOT, a, b)).as("dot float[] %d", dim).isEqualTo(dot, within(dotTolerance));
         assertThat((Double) call(DOT, da, db)).as("dot double[] %d", dim).isEqualTo(dot, within(dotTolerance));
         // representations can be mixed, typically a stored value against a bound parameter
         assertThat((Double) call(DOT, boxed(da), b)).as("dot mixed %d", dim).isEqualTo(dot, within(dotTolerance));
         assertThat((Double) call(DOT, a, db)).as("dot mixed %d", dim).isEqualTo(dot, within(dotTolerance));
      }
   }

   @Test
   public void testZeroAndEmptyVectors() {
      assertThat(call(NORM, (Object) new float[0])).isEqualTo(0.0);
      assertThat(call(NORM, (Object) new float[]{0f, 0f, 0f})).isEqualTo(0.0);
      assertThat(call(DOT, new float[0], new float[0])).isEqualTo(0.0);
   }

   @Test
   public void testDoubleValuesAreNotNarrowed() {
      double[] v = {0.1, 0.2, 0.30000000000000004, 1e-12};
      assertThat(call(NORM, (Object) v)).isEqualTo(Math.sqrt(referenceDot(v, v)));
      assertThat(call(DOT, v, v)).isEqualTo(referenceDot(v, v));
   }

   @Test
   public void testNormDoesNotOverflowOrUnderflow() {
      // squaring 1e200 overflows to Infinity and squaring 1e-200 underflows to 0.0, but the norms are representable
      double sqrt2 = Math.sqrt(2);
      assertThat((Double) call(NORM, (Object) new double[]{1e200, 1e200}))
            .isFinite().isEqualTo(1e200 * sqrt2, within(1e186));
      assertThat((Double) call(NORM, (Object) new double[]{1e-200, 1e-200}))
            .isPositive().isEqualTo(1e-200 * sqrt2, within(1e-214));
      assertThat((Double) call(NORM, (Object) new double[]{3e200, 4e200})).isEqualTo(5e200, within(1e186));
      assertThat((Double) call(NORM, (Object) new double[]{3e-200, 4e-200})).isEqualTo(5e-200, within(1e-214));
      assertThat((Double) call(NORM, boxed(new double[]{3e200, -4e200}))).isEqualTo(5e200, within(1e186));
      // a single component keeps its magnitude, and mixed scales are dominated by the largest component
      assertThat(call(NORM, (Object) new double[]{-1e300})).isEqualTo(1e300);
      assertThat(call(NORM, (Object) new double[]{1e200, 1e-200})).isEqualTo(1e200);
      assertThat(call(NORM, (Object) new double[]{Double.MIN_VALUE, 0})).isEqualTo(Double.MIN_VALUE);
      // a norm that is really too large for a double is still Infinity
      assertThat(call(NORM, (Object) new double[]{Double.MAX_VALUE, Double.MAX_VALUE})).isEqualTo(Double.POSITIVE_INFINITY);
   }

   @Test
   public void testDotDimensionMismatch() {
      for (int dim : DIMENSIONS) {
         float[] a = vector(dim, 1);
         float[] b = vector(dim + 1, 2);
         assertThatThrownBy(() -> call(DOT, a, b))
               .isInstanceOf(IllegalArgumentException.class)
               .hasMessageContaining("dimension");
         assertThatThrownBy(() -> call(DOT, b, a))
               .isInstanceOf(IllegalArgumentException.class)
               .hasMessageContaining("dimension");
      }
   }

   @Test
   public void testSpecialFloatingPointValues() {
      float[] nan = {1f, Float.NaN};
      float[] inf = {1f, Float.POSITIVE_INFINITY};
      assertThat((Double) call(NORM, (Object) nan)).isNaN();
      assertThat((Double) call(NORM, (Object) inf)).isInfinite();
      assertThat((Double) call(DOT, nan, new float[]{1f, 1f})).isNaN();
      assertThat((Double) call(DOT, inf, new float[]{1f, 1f})).isInfinite();
      // large components do not overflow, as the computation is done in double precision
      float[] big = {Float.MAX_VALUE, Float.MAX_VALUE};
      assertThat((Double) call(NORM, (Object) big)).isFinite().isGreaterThan(Float.MAX_VALUE);
      assertThat(call(DIM, (Object) nan)).isEqualTo(2);
   }

   @Test
   public void testNullArguments() {
      for (int dim : DIMENSIONS) {
         float[] v = vector(dim, 1);
         assertThat(call(DOT, v, null)).isNull();
         assertThat(call(DOT, null, v)).isNull();
      }
      assertThat(call(DIM, (Object) null)).isNull();
      assertThat(call(NORM, (Object) null)).isNull();
      assertThat(call(DOT, null, null)).isNull();
   }

   @Test
   public void testInvalidArgumentTypes() {
      Object[] invalid = {"text", 42, 4.2d, true, 'c', new int[]{1, 2}, new long[]{1, 2}, new String[]{"a"}, new Object[]{1f},
            List.of("a", "b"), Arrays.asList(1f, null), List.of(1f, "b"), new Object()};
      for (Object o : invalid) {
         assertThatThrownBy(() -> call(DIM, o)).as("vectorDim(%s)", o.getClass()).isInstanceOf(IllegalArgumentException.class);
         assertThatThrownBy(() -> call(NORM, o)).as("vectorNorm(%s)", o.getClass()).isInstanceOf(IllegalArgumentException.class);
         assertThatThrownBy(() -> call(DOT, o, new float[]{1f})).as("vectorDot(%s, ..)", o.getClass()).isInstanceOf(IllegalArgumentException.class);
         assertThatThrownBy(() -> call(DOT, new float[]{1f}, o)).as("vectorDot(.., %s)", o.getClass()).isInstanceOf(IllegalArgumentException.class);
      }
   }

   @Test
   public void testWrongArity() {
      float[] v = {1f, 2f};
      assertThatThrownBy(() -> call(DIM)).isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> call(DIM, v, v)).isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> call(NORM)).isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> call(NORM, v, v)).isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> call(DOT)).isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> call(DOT, v)).isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> call(DOT, v, v, v)).isInstanceOf(IllegalArgumentException.class);
   }
}
