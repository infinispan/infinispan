package org.infinispan.query.functions.builtin;

import static org.infinispan.query.functions.builtin.FunctionArgs.requireArity;

import java.lang.invoke.MethodHandles;
import java.util.Collection;
import java.util.List;

import org.infinispan.query.functions.QueryFunction;
import org.infinispan.query.functions.QueryFunctionContext;
import org.infinispan.query.functions.QueryFunctionSignature;
import org.infinispan.query.objectfilter.impl.logging.Log;
import org.jboss.logging.Logger;

/**
 * Built-in functions operating on vectors, i.e. {@code float[]} or {@code double[]} values, as well as
 * collections of numbers (which is how repeated protobuf fields are read). {@code float[]} and
 * {@code double[]} arguments are read in place, without being copied, while the numbers of a collection
 * are copied into a temporary {@code double[]} (except for {@code vectorDim}, which only needs the size
 * of the collection). The values are never narrowed to {@code float}, but the numbers of a collection are
 * converted to {@code double}, which can lose precision for some {@link Number} types (for example a
 * {@code long} above 2^53). All of them return {@code null} if any argument is {@code null}.
 * <p>
 * The implementations are plain scalar loops, deliberately avoiding any dependency on
 * {@code jdk.incubator.vector}, which is not available to the embeddable query module.
 *
 * @since 16.4
 */
public final class VectorFunctions {

   private static final Log log = Logger.getMessageLogger(MethodHandles.lookup(), Log.class,
         VectorFunctions.class.getName());

   private VectorFunctions() {
   }

   /** {@code vectorDim(v)}: the number of dimensions of the vector. */
   public static final class VectorDim implements QueryFunction {
      @QueryFunctionSignature(args = Object.class, returns = Integer.class, category = QueryFunctionSignature.MATH)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         requireArity("vectorDim", args, 1);
         Object v = args.get(0);
         return v == null ? null : dimension("vectorDim", v);
      }
   }

   /** {@code vectorNorm(v)}: the Euclidean (L2) norm of the vector. */
   public static final class VectorNorm implements QueryFunction {
      @QueryFunctionSignature(args = Object.class, returns = Double.class, category = QueryFunctionSignature.MATH)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         requireArity("vectorNorm", args, 1);
         Object v = args.get(0);
         if (v == null) {
            return null;
         }
         Vector x = toVector("vectorNorm", v);
         // hypot avoids the overflow and underflow of squaring each component
         double norm = 0;
         for (int i = 0; i < x.length(); i++) {
            norm = Math.hypot(norm, x.get(i));
         }
         return norm;
      }
   }

   /** {@code vectorDot(a, b)}: the dot product of two vectors of the same dimension. */
   public static final class VectorDot implements QueryFunction {
      @QueryFunctionSignature(args = {Object.class, Object.class}, returns = Double.class, category = QueryFunctionSignature.MATH)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         requireArity("vectorDot", args, 2);
         Object a = args.get(0);
         Object b = args.get(1);
         if (a == null || b == null) {
            return null;
         }
         Vector x = toVector("vectorDot", a);
         Vector y = toVector("vectorDot", b);
         if (x.length() != y.length()) {
            throw log.functionVectorDimensionMismatchException("vectorDot", x.length(), y.length());
         }
         double sum = 0;
         for (int i = 0; i < x.length(); i++) {
            sum += x.get(i) * y.get(i);
         }
         return sum;
      }
   }

   /** A read-only view over the supported vector representations; arrays are not copied. */
   private interface Vector {
      int length();

      double get(int i);
   }

   /**
    * The number of dimensions of a vector, accepting and rejecting exactly the same values as
    * {@link #toVector(String, Object)} but without converting the vector, as only its length is needed.
    */
   private static int dimension(String name, Object value) {
      if (value instanceof float[] f) {
         return f.length;
      }
      if (value instanceof double[] d) {
         return d.length;
      }
      if (value instanceof Collection<?> c) {
         requireNumbers(name, c);
         return c.size();
      }
      throw log.functionVectorArgException(name, value.getClass().getSimpleName());
   }

   private static void requireNumbers(String name, Collection<?> c) {
      for (Object o : c) {
         if (!(o instanceof Number)) {
            throw log.functionVectorArgException(name, "Collection containing " + (o == null ? "null" : o.getClass().getSimpleName()));
         }
      }
   }

   private static Vector toVector(String name, Object value) {
      if (value instanceof float[] f) {
         return new Vector() {
            public int length() {
               return f.length;
            }

            public double get(int i) {
               return f[i];
            }
         };
      }
      if (value instanceof double[] d) {
         return new Vector() {
            public int length() {
               return d.length;
            }

            public double get(int i) {
               return d[i];
            }
         };
      }
      if (value instanceof Collection<?> c) {
         // repeated protobuf fields are read as a list of boxed numbers
         // validate every element first, so nothing is allocated for an invalid argument
         requireNumbers(name, c);
         double[] d = new double[c.size()];
         int i = 0;
         for (Object o : c) {
            d[i++] = ((Number) o).doubleValue();
         }
         return toVector(name, d);
      }
      throw log.functionVectorArgException(name, value.getClass().getSimpleName());
   }
}
