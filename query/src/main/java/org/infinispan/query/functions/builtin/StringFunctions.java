package org.infinispan.query.functions.builtin;

import static org.infinispan.query.functions.builtin.FunctionArgs.requireArity;
import static org.infinispan.query.functions.builtin.FunctionArgs.singleValue;
import static org.infinispan.query.functions.builtin.FunctionArgs.toInt;
import static org.infinispan.query.functions.builtin.FunctionArgs.toLong;

import java.lang.invoke.MethodHandles;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.List;
import java.util.Locale;

import org.infinispan.query.functions.QueryFunction;
import org.infinispan.query.functions.QueryFunctionContext;
import org.infinispan.query.functions.QueryFunctionSignature;
import org.infinispan.query.objectfilter.impl.logging.Log;
import org.jboss.logging.Logger;

public final class StringFunctions {

   private static final Log log = Logger.getMessageLogger(MethodHandles.lookup(), Log.class,
         StringFunctions.class.getName());

   // Bound the result of a single call to at most 2 MiB of UTF-16 data.
   private static final int MAX_PAD_LENGTH = 1 << 20;

   private StringFunctions() {
   }

   public static final class Concat implements QueryFunction {
      @QueryFunctionSignature(args = Object.class, returns = String.class, category = QueryFunctionSignature.STRING)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         requireArity("concat", args, 1, Integer.MAX_VALUE);
         StringBuilder sb = new StringBuilder();
         for (Object arg : args) {
            if (arg == null) {
               return null;
            }
            sb.append(arg);
         }
         return sb.toString();
      }
   }

   public static final class Upper implements QueryFunction {
      @QueryFunctionSignature(args = Object.class, returns = String.class, category = QueryFunctionSignature.STRING)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         Object s = singleValue("upper", args);
         return s == null ? null : String.valueOf(s).toUpperCase(Locale.ROOT);
      }
   }

   public static final class Lower implements QueryFunction {
      @QueryFunctionSignature(args = Object.class, returns = String.class, category = QueryFunctionSignature.STRING)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         Object s = singleValue("lower", args);
         return s == null ? null : String.valueOf(s).toLowerCase(Locale.ROOT);
      }
   }

   public static final class Trim implements QueryFunction {
      @QueryFunctionSignature(args = Object.class, returns = String.class, category = QueryFunctionSignature.STRING)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         Object s = singleValue("trim", args);
         return s == null ? null : String.valueOf(s).trim();
      }
   }

   public static final class Length implements QueryFunction {
      @QueryFunctionSignature(args = Object.class, returns = Integer.class, category = QueryFunctionSignature.STRING)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         Object s = singleValue("length", args);
         return s == null ? null : String.valueOf(s).length();
      }
   }

   public static final class Substring implements QueryFunction {
      @QueryFunctionSignature(args = {Object.class, Number.class}, returns = String.class, category = QueryFunctionSignature.STRING)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         requireArity("substring", args, 2, 3);
         Object s = args.get(0);
         if (s == null) {
            return null;
         }
         String str = String.valueOf(s);
         int begin = toInt("substring", args.get(1), 1);
         int end = args.size() == 3 ? toInt("substring", args.get(2), 2) : str.length() + 1;
         try {
            return str.substring(begin - 1, end - 1);
         } catch (StringIndexOutOfBoundsException e) {
            throw log.substringRangeException(begin, end, str.length());
         }
      }
   }

   public static final class LPad implements QueryFunction {
      @QueryFunctionSignature(args = {Object.class, Number.class}, returns = String.class, category = QueryFunctionSignature.STRING)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         return pad("lpad", args, true);
      }
   }

   public static final class RPad implements QueryFunction {
      @QueryFunctionSignature(args = {Object.class, Number.class}, returns = String.class, category = QueryFunctionSignature.STRING)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         return pad("rpad", args, false);
      }
   }

   private static String pad(String name, List<Object> args, boolean left) {
      requireArity(name, args, 2, 3);
      Object value = args.get(0);
      Object length = args.get(1);
      Object fill = args.size() == 3 ? args.get(2) : " ";
      if (value == null || length == null || fill == null) {
         return null;
      }

      long target = padLength(name, length);
      if (target <= 0) {
         return "";
      }

      String str = String.valueOf(value);
      String pattern = String.valueOf(fill);
      int size = str.codePointCount(0, str.length());
      if (target <= size || pattern.isEmpty()) {
         int end = target < size ? str.offsetByCodePoints(0, (int) target) : str.length();
         checkPadLength(name, end);
         return str.substring(0, end);
      }

      // Each code point needs at least one UTF-16 unit. Check before narrowing.
      checkPadLength(name, target);
      int missing = (int) target - size;
      int patternSize = pattern.codePointCount(0, pattern.length());
      int copies = missing / patternSize;
      int end = pattern.offsetByCodePoints(0, missing % patternSize);
      checkPadLength(name, str.length() + (long) copies * pattern.length() + end);
      String padding = pattern.repeat(copies).concat(pattern.substring(0, end));
      return left ? padding.concat(str) : str.concat(padding);
   }

   private static long padLength(String name, Object length) {
      // NaN would silently truncate the value to an empty string.
      if (length instanceof Double d && !Double.isFinite(d) || length instanceof Float f && !Float.isFinite(f)) {
         throw log.functionArgumentNotNumberException(name, 2, length.toString());
      }
      // Clamp before conversion because BigInteger and BigDecimal can wrap around in longValue().
      if (length instanceof BigInteger n) {
         length = new BigDecimal(n);
      }
      if (length instanceof BigDecimal n) {
         length = n.max(BigDecimal.ZERO).min(BigDecimal.valueOf(Long.MAX_VALUE));
      }
      return toLong(name, length, 1);
   }

   private static void checkPadLength(String name, long length) {
      if (length > MAX_PAD_LENGTH) {
         throw log.paddingLengthExceededException(name, MAX_PAD_LENGTH);
      }
   }

   public static final class Replace implements QueryFunction {
      @QueryFunctionSignature(args = {Object.class, Object.class, Object.class}, returns = String.class, category = QueryFunctionSignature.STRING)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         requireArity("replace", args, 3);
         Object s = args.get(0);
         Object from = args.get(1);
         Object to = args.get(2);
         if (s == null || from == null || to == null) {
            return null;
         }
         return String.valueOf(s).replace(String.valueOf(from), String.valueOf(to));
      }
   }
}
