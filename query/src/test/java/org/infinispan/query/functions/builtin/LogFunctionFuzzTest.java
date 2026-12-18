package org.infinispan.query.functions.builtin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.infinispan.query.functions.QueryFunctionContext;
import org.infinispan.query.objectfilter.impl.syntax.update.QueryFunctionRegistry;
import org.infinispan.testing.jupiter.tags.Fuzz;

import com.code_intelligence.jazzer.api.FuzzedDataProvider;
import com.code_intelligence.jazzer.junit.FuzzTest;

@Fuzz
public class LogFunctionFuzzTest {

   private static final QueryFunctionContext CTX =
         new QueryFunctionContext(null, path -> null, Map.of(), QueryFunctionRegistry.standard());

   private static final MathFunctions.Log LOG = new MathFunctions.Log();

   private static Number consumeNumber(FuzzedDataProvider data) {
      return switch (data.consumeInt(0, 5)) {
         case 0 -> data.consumeLong();
         case 1 -> data.consumeInt();
         case 2 -> data.consumeDouble();
         case 3 -> data.consumeFloat();
         case 4 -> BigInteger.valueOf(data.consumeLong()).multiply(BigInteger.TEN.pow(data.consumeInt(0, 40)));
         default -> BigDecimal.valueOf(data.consumeLong(), data.consumeInt(-40, 40));
      };
   }

   private static boolean isExpectedPositive(Number n) {
      if (n instanceof BigDecimal bd) {
         return bd.signum() > 0;
      }
      if (n instanceof BigInteger bi) {
         return bi.signum() > 0;
      }
      return n.doubleValue() > 0.0d;
   }

   private static int compareToOne(Number n) {
      if (n instanceof BigDecimal bd) {
         return bd.compareTo(BigDecimal.ONE);
      }
      if (n instanceof BigInteger bi) {
         return bi.compareTo(BigInteger.ONE);
      }
      return Double.compare(n.doubleValue(), 1.0d);
   }

   private static boolean isFiniteNumber(Number n) {
      return n instanceof BigDecimal || n instanceof BigInteger || n instanceof Long || n instanceof Integer
            || Double.isFinite(n.doubleValue());
   }

   @FuzzTest(maxDuration = "5m")
   void fuzzLog(FuzzedDataProvider data) {
      if (data.consumeBoolean()) {
         Number other = consumeNumber(data);
         assertThat(LOG.evaluate(Arrays.asList(null, other), CTX)).isNull();
         assertThat(LOG.evaluate(Arrays.asList(other, null), CTX)).isNull();
         return;
      }
      Number base = consumeNumber(data);
      Number arg = consumeNumber(data);
      int baseCmp1 = compareToOne(base);
      if (!isExpectedPositive(base) || baseCmp1 == 0 || !isExpectedPositive(arg)) {
         assertThatThrownBy(() -> LOG.evaluate(List.of(base, arg), CTX))
               .isInstanceOf(IllegalArgumentException.class);
         return;
      }
      Double result = (Double) LOG.evaluate(List.of(base, arg), CTX);
      assertThat(result).isNotNull();

      int argCmp1 = compareToOne(arg);
      if (isFiniteNumber(base) && isFiniteNumber(arg)) {
         assertThat(result).isNotNaN();
         if (argCmp1 == 0) {
            if (Double.isFinite(result)) {
               assertThat(result).isCloseTo(0.0d, within(0.0d));
            }
         } else if (baseCmp1 * argCmp1 > 0) {
            assertThat(result).isNotNegative();
         } else {
            assertThat(result).isNotPositive();
         }

         if (argCmp1 != 0 && Double.isFinite(result)) {
            Double reciprocal = (Double) LOG.evaluate(List.of(arg, base), CTX);
            if (Double.isFinite(reciprocal)
                  && Math.abs(result) > 1e-290 && Math.abs(result) < 1e290
                  && Math.abs(reciprocal) > 1e-290 && Math.abs(reciprocal) < 1e290) {
               assertThat(result * reciprocal).isCloseTo(1.0d, within(1e-9));
            }
         }
      }

      if ((base instanceof Long || base instanceof Integer || base instanceof Double || base instanceof Float)
            && (arg instanceof Long || arg instanceof Integer || arg instanceof Double || arg instanceof Float)
            && Double.isFinite(base.doubleValue()) && Double.isFinite(arg.doubleValue())) {
         double expected = Math.log(arg.doubleValue()) / Math.log(base.doubleValue());
         if (Double.isFinite(expected) && Math.abs(Math.log(base.doubleValue())) > 1e-12) {
            assertThat(result).isCloseTo(expected, within(Math.max(1e-12, Math.abs(expected) * 1e-9)));
         }
      }

      double baseDouble = base.doubleValue();
      if (Double.isFinite(baseDouble) && baseDouble > 0.0d && baseDouble != 1.0d) {
         Double selfLog = (Double) LOG.evaluate(List.of(baseDouble, baseDouble), CTX);
         assertThat(selfLog).isCloseTo(1.0d, within(1e-12));
         Double unitLog = (Double) LOG.evaluate(List.of(baseDouble, 1.0d), CTX);
         assertThat(unitLog).isCloseTo(0.0d, within(1e-15));
      }
   }
}
