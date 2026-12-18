package org.infinispan.query.functions.builtin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.infinispan.query.functions.QueryFunctionContext;
import org.infinispan.query.objectfilter.impl.syntax.update.QueryFunctionRegistry;
import org.infinispan.testing.jupiter.tags.Fuzz;

import com.code_intelligence.jazzer.api.FuzzedDataProvider;
import com.code_intelligence.jazzer.junit.FuzzTest;

@Fuzz
public class ExpLnFunctionFuzzTest {

   private static final QueryFunctionContext CTX =
         new QueryFunctionContext(null, path -> null, Map.of(), QueryFunctionRegistry.standard());

   private static final MathFunctions.Exp EXP = new MathFunctions.Exp();
   private static final MathFunctions.Ln LN = new MathFunctions.Ln();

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

   @FuzzTest(maxDuration = "5m")
   void fuzzExpAndLn(FuzzedDataProvider data) {
      if (data.consumeBoolean()) {
         assertThat(EXP.evaluate(Collections.singletonList(null), CTX)).isNull();
         assertThat(LN.evaluate(Collections.singletonList(null), CTX)).isNull();
         return;
      }
      Number n = consumeNumber(data);
      Double expResult = (Double) EXP.evaluate(List.of(n), CTX);
      if (Double.isNaN(n.doubleValue())) {
         assertThat(expResult).isNaN();
      } else {
         assertThat(expResult).isNotNegative();
      }

      if (!isExpectedPositive(n)) {
         assertThatThrownBy(() -> LN.evaluate(List.of(n), CTX))
               .isInstanceOf(IllegalArgumentException.class);
      } else {
         Double lnResult = (Double) LN.evaluate(List.of(n), CTX);
         assertThat(lnResult).isNotNaN();
      }

      double d = n.doubleValue();
      if (Double.isFinite(d) && Math.abs(d) <= 700.0d) {
         Object roundTrip = LN.evaluate(List.of(EXP.evaluate(List.of(d), CTX)), CTX);
         assertThat((Double) roundTrip).isCloseTo(d, within(1e-9));
      }
   }
}
