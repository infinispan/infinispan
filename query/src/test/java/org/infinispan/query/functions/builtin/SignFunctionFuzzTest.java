package org.infinispan.query.functions.builtin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
public class SignFunctionFuzzTest {

   private static final QueryFunctionContext CTX =
         new QueryFunctionContext(null, path -> null, Map.of(), QueryFunctionRegistry.standard());

   private static final MathFunctions.Sign SIGN = new MathFunctions.Sign();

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

   @FuzzTest(maxDuration = "5m")
   void fuzzSign(FuzzedDataProvider data) {
      if (data.consumeBoolean()) {
         assertThat(SIGN.evaluate(Collections.singletonList(null), CTX)).isNull();
         return;
      }
      if (data.remainingBytes() < 2) {
         String invalid = data.consumeRemainingAsString();
         assertThatThrownBy(() -> SIGN.evaluate(List.of(invalid), CTX))
               .isInstanceOf(IllegalArgumentException.class);
         return;
      }
      Number n = consumeNumber(data);
      Object res = SIGN.evaluate(List.of(n), CTX);
      if (n instanceof Long || n instanceof Integer) {
         assertThat(res).isEqualTo((long) Long.signum(n.longValue()));
      } else if (n instanceof BigInteger bi) {
         assertThat(res).isEqualTo((long) bi.signum());
      } else if (n instanceof BigDecimal bd) {
         assertThat(res).isEqualTo((double) bd.signum());
      } else {
         double v = n.doubleValue();
         if (Double.isNaN(v)) {
            assertThat((Double) res).isNaN();
         } else {
            double expected = v == 0.0d ? 0.0d : Math.signum(v);
            assertThat(res).isEqualTo(expected);
         }
      }
   }
}
