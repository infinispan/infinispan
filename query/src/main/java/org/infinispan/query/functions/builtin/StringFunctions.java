package org.infinispan.query.functions.builtin;

import static org.infinispan.query.functions.builtin.FunctionArgs.requireArity;
import static org.infinispan.query.functions.builtin.FunctionArgs.singleValue;
import static org.infinispan.query.functions.builtin.FunctionArgs.toInt;
import static org.infinispan.query.functions.builtin.FunctionArgs.toLong;

import java.lang.invoke.MethodHandles;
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

   static final int MAX_REPEAT_LENGTH = 1 << 20;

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

   public static final class Strpos implements QueryFunction {
      @QueryFunctionSignature(args = {Object.class, Object.class}, returns = Integer.class, category = QueryFunctionSignature.STRING)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         requireArity("strpos", args, 2);
         Object s = args.get(0);
         Object sub = args.get(1);
         if (s == null || sub == null) {
            return null;
         }
         int index = String.valueOf(s).indexOf(String.valueOf(sub));
         return index < 0 ? 0 : index + 1;
      }
   }

   public static final class Left implements QueryFunction {
      @QueryFunctionSignature(args = {Object.class, Number.class}, returns = String.class, category = QueryFunctionSignature.STRING)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         requireArity("left", args, 2);
         Object s = args.get(0);
         Object count = args.get(1);
         if (s == null || count == null) {
            return null;
         }
         long n = toLong("left", count, 1);
         if (n == 0) {
            return "";
         }
         String str = String.valueOf(s);
         int len = str.length();
         if (n > 0) {
            return n >= len ? str : str.substring(0, (int) n);
         }
         long keep = len + n;
         return keep <= 0 ? "" : str.substring(0, (int) keep);
      }
   }

   public static final class Right implements QueryFunction {
      @QueryFunctionSignature(args = {Object.class, Number.class}, returns = String.class, category = QueryFunctionSignature.STRING)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         requireArity("right", args, 2);
         Object s = args.get(0);
         Object count = args.get(1);
         if (s == null || count == null) {
            return null;
         }
         long n = toLong("right", count, 1);
         if (n == 0) {
            return "";
         }
         String str = String.valueOf(s);
         int len = str.length();
         if (n > 0) {
            return n >= len ? str : str.substring(len - (int) n);
         }
         long keep = len + n;
         return keep <= 0 ? "" : str.substring(len - (int) keep);
      }
   }

   public static final class SplitPart implements QueryFunction {
      @QueryFunctionSignature(args = {Object.class, Object.class, Number.class}, returns = String.class, category = QueryFunctionSignature.STRING)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         requireArity("split_part", args, 3);
         Object s = args.get(0);
         Object delimiter = args.get(1);
         Object position = args.get(2);
         if (s == null || delimiter == null || position == null) {
            return null;
         }
         long field = toLong("split_part", position, 2);
         if (field == 0) {
            throw log.splitPartFieldPositionZeroException();
         }
         String str = String.valueOf(s);
         String delim = String.valueOf(delimiter);
         if (delim.isEmpty()) {
            return (field == 1 || field == -1) ? str : "";
         }
         int delimLen = delim.length();
         if (field < 0) {
            int totalParts = 1;
            int pos = 0;
            int idx;
            while ((idx = str.indexOf(delim, pos)) >= 0) {
               totalParts++;
               pos = idx + delimLen;
            }
            long target = totalParts + field;
            if (target < 0) {
               return "";
            }
            field = target + 1;
         }
         int start = 0;
         long current = 1;
         while (current < field) {
            int idx = str.indexOf(delim, start);
            if (idx < 0) {
               return "";
            }
            start = idx + delimLen;
            current++;
         }
         int end = str.indexOf(delim, start);
         return end < 0 ? str.substring(start) : str.substring(start, end);
      }
   }

   public static final class Repeat implements QueryFunction {
      @QueryFunctionSignature(args = {Object.class, Number.class}, returns = String.class, category = QueryFunctionSignature.STRING)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         requireArity("repeat", args, 2);
         Object s = args.get(0);
         Object count = args.get(1);
         if (s == null || count == null) {
            return null;
         }
         long n = toLong("repeat", count, 1);
         String str = String.valueOf(s);
         if (n <= 0 || str.isEmpty()) {
            return "";
         }
         int len = str.length();
         if (n > MAX_REPEAT_LENGTH / len) {
            long requested = n > Long.MAX_VALUE / len ? Long.MAX_VALUE : n * len;
            throw log.repeatResultTooLargeException(requested, MAX_REPEAT_LENGTH);
         }
         return n == 1 ? str : str.repeat((int) n);
      }
   }

   public static final class Reverse implements QueryFunction {
      @QueryFunctionSignature(args = Object.class, returns = String.class, category = QueryFunctionSignature.STRING)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         Object s = singleValue("reverse", args);
         return s == null ? null : new StringBuilder(String.valueOf(s)).reverse().toString();
      }
   }
}
