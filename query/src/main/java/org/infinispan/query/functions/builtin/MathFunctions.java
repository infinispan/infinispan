package org.infinispan.query.functions.builtin;

import static org.infinispan.query.functions.builtin.FunctionArgs.isIntegral;
import static org.infinispan.query.functions.builtin.FunctionArgs.requireArity;
import static org.infinispan.query.functions.builtin.FunctionArgs.singleNumber;

import java.lang.invoke.MethodHandles;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.util.List;

import org.infinispan.query.functions.QueryFunction;
import org.infinispan.query.functions.QueryFunctionContext;
import org.infinispan.query.functions.QueryFunctionSignature;
import org.jboss.logging.Logger;

public final class MathFunctions {

   private static final org.infinispan.query.objectfilter.impl.logging.Log log = Logger.getMessageLogger(
         MethodHandles.lookup(), org.infinispan.query.objectfilter.impl.logging.Log.class,
         MathFunctions.class.getName());
   private static final double LN_2 = Math.log(2.0d);
   private static final double LN_10 = Math.log(10.0d);
   private static final BigDecimal HALF = BigDecimal.valueOf(5, 1);
   private static final BigDecimal ONE_AND_HALF = BigDecimal.valueOf(15, 1);
   private static final BigDecimal TINY_ONE_EPSILON = new BigDecimal("1e-20");
   private static final BigDecimal TINY_ONE_LOWER_BOUND = BigDecimal.ONE.subtract(TINY_ONE_EPSILON);
   private static final BigDecimal TINY_ONE_UPPER_BOUND = BigDecimal.ONE.add(TINY_ONE_EPSILON);

   private MathFunctions() {
   }

   public static final class Abs implements QueryFunction {
      @QueryFunctionSignature(args = Number.class, returns = Number.class, category = QueryFunctionSignature.MATH)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         Number n = singleNumber("abs", args);
         if (n == null) {
            return null;
         }
         if (isIntegral(n)) {
            return Math.abs(n.longValue());
         }
         return Math.abs(n.doubleValue());
      }
   }

   public static final class Round implements QueryFunction {
      @QueryFunctionSignature(args = Number.class, returns = Number.class, category = QueryFunctionSignature.MATH)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         Number n = singleNumber("round", args);
         if (n == null) {
            return null;
         }
         return isIntegral(n) ? n.longValue() : Math.round(n.doubleValue());
      }
   }

   public static final class Floor implements QueryFunction {
      @QueryFunctionSignature(args = Number.class, returns = Number.class, category = QueryFunctionSignature.MATH)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         Number n = singleNumber("floor", args);
         if (n == null) {
            return null;
         }
         if (isIntegral(n)) {
            return n.longValue();
         }
         return Math.floor(n.doubleValue());
      }
   }

   public static final class Ceil implements QueryFunction {
      @QueryFunctionSignature(args = Number.class, returns = Number.class, category = QueryFunctionSignature.MATH)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         Number n = singleNumber("ceil", args);
         if (n == null) {
            return null;
         }
         if (isIntegral(n)) {
            return n.longValue();
         }
         return Math.ceil(n.doubleValue());
      }
   }

   public static final class Min implements QueryFunction {
      @QueryFunctionSignature(args = {Number.class, Number.class}, returns = Number.class, category = QueryFunctionSignature.MATH)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         return minMax("min", args, true);
      }
   }

   public static final class Max implements QueryFunction {
      @QueryFunctionSignature(args = {Number.class, Number.class}, returns = Number.class, category = QueryFunctionSignature.MATH)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         return minMax("max", args, false);
      }
   }

   /**
    * Divides one number by another, with the exact semantics of the {@code /}
    * operator: truncating {@code long} math when both operands are integral,
    * {@code double} math otherwise, null propagation and an error on a zero
    * divisor. Being a function call rather than an operator, it is not subject
    * to the lexer conflict between {@code /} and regular expression literals,
    * so it is how an expression performs more than one division.
    */
   public static final class Divide implements QueryFunction {
      @QueryFunctionSignature(args = {Number.class, Number.class}, returns = Number.class, category = QueryFunctionSignature.MATH)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         requireArity("divide", args, 2);
         Object a = args.get(0);
         Object b = args.get(1);
         if (a == null || b == null) {
            return null;
         }
         if (!(a instanceof Number na) || !(b instanceof Number nb)) {
            throw log.functionNumericArgsException("divide");
         }
         if (isIntegral(na) && isIntegral(nb)) {
            long dividend = na.longValue();
            long divisor = nb.longValue();
            if (divisor == 0) {
               throw log.divisionByZeroException();
            }
            return dividend / divisor;
         }
         double dividend = na.doubleValue();
         double divisor = nb.doubleValue();
         if (divisor == 0.0d) {
            throw log.divisionByZeroException();
         }
         return dividend / divisor;
      }
   }

   public static final class Power implements QueryFunction {
      @QueryFunctionSignature(args = {Number.class, Number.class}, returns = Number.class, category = QueryFunctionSignature.MATH)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         requireArity("power", args, 2);
         Object a = args.get(0);
         Object b = args.get(1);
         if (a == null || b == null) {
            return null;
         }
         if (!(a instanceof Number na) || !(b instanceof Number nb)) {
            throw log.functionNumericArgsException("power");
         }
         if (isIntegral(na) && isIntegral(nb)) {
            return (long) Math.pow(na.longValue(), nb.longValue());
         }
         return Math.pow(na.doubleValue(), nb.doubleValue());
      }
   }

   public static final class Sqrt implements QueryFunction {
      @QueryFunctionSignature(args = Number.class, returns = Double.class, category = QueryFunctionSignature.MATH)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         Number n = singleNumber("sqrt", args);
         return n == null ? null : Math.sqrt(n.doubleValue());
      }
   }

   public static final class Sign implements QueryFunction {
      @QueryFunctionSignature(args = Number.class, returns = Number.class, category = QueryFunctionSignature.MATH)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         Number n = singleNumber("sign", args);
         if (n == null) {
            return null;
         }
         if (isIntegral(n)) {
            return (long) Long.signum(n.longValue());
         }
         if (n instanceof BigInteger bi) {
            return (long) bi.signum();
         }
         if (n instanceof BigDecimal bd) {
            return (double) bd.signum();
         }
         double v = n.doubleValue();
         return v == 0.0d ? 0.0d : Math.signum(v);
      }
   }

   public static final class Exp implements QueryFunction {
      @QueryFunctionSignature(args = Number.class, returns = Double.class, category = QueryFunctionSignature.MATH)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         Number n = singleNumber("exp", args);
         return n == null ? null : Math.exp(n.doubleValue());
      }
   }

   public static final class Ln implements QueryFunction {
      @QueryFunctionSignature(args = Number.class, returns = Double.class, category = QueryFunctionSignature.MATH)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         Number n = singleNumber("ln", args);
         if (n == null) {
            return null;
         }
         requirePositive("ln", n);
         return lnNumber(n);
      }
   }

   public static final class Log implements QueryFunction {
      @QueryFunctionSignature(args = {Number.class, Number.class}, returns = Double.class, category = QueryFunctionSignature.MATH)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         requireArity("log", args, 2);
         Object a = args.get(0);
         Object b = args.get(1);
         if (a == null || b == null) {
            return null;
         }
         if (!(a instanceof Number na) || !(b instanceof Number nb)) {
            throw log.functionNumericArgsException("log");
         }
         requireValidLogBase(na);
         requirePositive("log", nb);
         boolean tinyBase = isWithinTinyOneEpsilon(na);
         boolean tinyArg = isWithinTinyOneEpsilon(nb);
         if (tinyBase || tinyArg) {
            double baseLn = lnNumber(na);
            double argLn = lnNumber(nb);
            if (Double.isFinite(baseLn) && Double.isFinite(argLn)) {
               BigDecimal denominator = tinyBase ? asBigDecimal(na).subtract(BigDecimal.ONE) : BigDecimal.valueOf(baseLn);
               BigDecimal numerator = tinyArg ? asBigDecimal(nb).subtract(BigDecimal.ONE) : BigDecimal.valueOf(argLn);
               return numerator.divide(denominator, MathContext.DECIMAL128).doubleValue();
            }
            return isBaseTen(na) ? log10Number(nb) : argLn / baseLn;
         }
         return isBaseTen(na) ? log10Number(nb) : lnNumber(nb) / lnNumber(na);
      }
   }

   private static BigDecimal asBigDecimal(Number n) {
      if (n instanceof BigDecimal bd) {
         return bd;
      }
      if (n instanceof BigInteger bi) {
         return new BigDecimal(bi);
      }
      if (isIntegral(n)) {
         return BigDecimal.valueOf(n.longValue());
      }
      return BigDecimal.valueOf(n.doubleValue());
   }

   private static boolean isWithinTinyOneEpsilon(Number n) {
      if (n instanceof Double || n instanceof Float) {
         double d = n.doubleValue();
         return Double.isFinite(d) && Math.abs(d - 1.0d) <= 1e-20d;
      }
      BigDecimal bd = asBigDecimal(n);
      return bd.compareTo(TINY_ONE_LOWER_BOUND) >= 0 && bd.compareTo(TINY_ONE_UPPER_BOUND) <= 0;
   }

   private static boolean isPositive(Number n) {
      if (n instanceof BigDecimal bd) {
         return bd.signum() > 0;
      }
      if (n instanceof BigInteger bi) {
         return bi.signum() > 0;
      }
      return n.doubleValue() > 0.0d;
   }

   private static boolean isOne(Number n) {
      if (n instanceof BigDecimal bd) {
         return bd.compareTo(BigDecimal.ONE) == 0;
      }
      if (n instanceof BigInteger bi) {
         return bi.equals(BigInteger.ONE);
      }
      return n.doubleValue() == 1.0d;
   }

   private static void requirePositive(String name, Number n) {
      if (!isPositive(n)) {
         throw log.functionPositiveArgException(name, n);
      }
   }

   private static void requireValidLogBase(Number base) {
      if (!isPositive(base) || isOne(base)) {
         throw log.logInvalidBaseException(base);
      }
   }

   private static boolean isBaseTen(Number n) {
      if (n instanceof BigDecimal bd) {
         return bd.compareTo(BigDecimal.TEN) == 0;
      }
      if (n instanceof BigInteger bi) {
         return bi.equals(BigInteger.TEN);
      }
      return n.doubleValue() == 10.0d;
   }

   private static boolean isNearOne(BigDecimal bd) {
      return bd.compareTo(HALF) >= 0 && bd.compareTo(ONE_AND_HALF) <= 0;
   }

   private static double lnNearOne(BigDecimal bd) {
      return Math.log1p(bd.subtract(BigDecimal.ONE).doubleValue());
   }

   private static double lnNumber(Number n) {
      if (n instanceof BigDecimal bd) {
         if (isNearOne(bd)) {
            return lnNearOne(bd);
         }
         return lnBigInteger(bd.unscaledValue()) - bd.scale() * LN_10;
      }
      if (n instanceof BigInteger bi) {
         return lnBigInteger(bi);
      }
      return Math.log(n.doubleValue());
   }

   private static double log10Number(Number n) {
      if (n instanceof BigDecimal bd) {
         if (isNearOne(bd)) {
            return lnNearOne(bd) / LN_10;
         }
         return log10BigInteger(bd.unscaledValue()) - bd.scale();
      }
      if (n instanceof BigInteger bi) {
         return log10BigInteger(bi);
      }
      return Math.log10(n.doubleValue());
   }

   private static double lnBigInteger(BigInteger u) {
      int bitLength = u.bitLength();
      if (bitLength < 1024) {
         return Math.log(u.doubleValue());
      }
      int shift = bitLength - 53;
      return Math.log(u.shiftRight(shift).doubleValue()) + shift * LN_2;
   }

   private static double log10BigInteger(BigInteger u) {
      if (u.equals(BigInteger.ONE)) {
         return 0.0d;
      }
      int bitLength = u.bitLength();
      if (bitLength < 1024) {
         return Math.log10(u.doubleValue());
      }
      return lnBigInteger(u) / LN_10;
   }

   private static Object minMax(String name, List<Object> args, boolean min) {
      requireArity(name, args, 2);
      Object a = args.get(0);
      Object b = args.get(1);
      if (a == null || b == null) {
         return null;
      }
      if (!(a instanceof Number na) || !(b instanceof Number nb)) {
         throw log.functionNumericArgsException(name);
      }
      if (isIntegral(na) && isIntegral(nb)) {
         return min ? Math.min(na.longValue(), nb.longValue()) : Math.max(na.longValue(), nb.longValue());
      }
      return min ? Math.min(na.doubleValue(), nb.doubleValue()) : Math.max(na.doubleValue(), nb.doubleValue());
   }
}
