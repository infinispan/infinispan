package org.infinispan.query.functions.builtin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import org.infinispan.query.functions.QueryFunctionContext;
import org.infinispan.query.objectfilter.impl.syntax.update.QueryFunctionRegistry;
import org.infinispan.testing.jupiter.tags.Fuzz;

import com.code_intelligence.jazzer.api.FuzzedDataProvider;
import com.code_intelligence.jazzer.junit.FuzzTest;

@Fuzz
public class LnNearOneFuzzTest {

   private static final QueryFunctionContext CTX =
         new QueryFunctionContext(null, path -> null, Map.of(), QueryFunctionRegistry.standard());

   private static final MathFunctions.Ln LN = new MathFunctions.Ln();
   private static final MathFunctions.Log LOG = new MathFunctions.Log();

   @FuzzTest(maxDuration = "5m")
   void fuzzLnBigDecimalNearOne(FuzzedDataProvider data) {
      long mantissaOffset = data.consumeLong(-1_000_000L, 1_000_000L);
      int scale = data.consumeInt(6, 20);
      BigDecimal delta = BigDecimal.valueOf(mantissaOffset, scale);
      BigDecimal bd = BigDecimal.ONE.add(delta);
      if (bd.signum() <= 0) {
         return;
      }
      boolean nearOne = bd.compareTo(BigDecimal.valueOf(5, 1)) >= 0
            && bd.compareTo(BigDecimal.valueOf(15, 1)) <= 0;
      double expectedLn = nearOne ? Math.log1p(delta.doubleValue()) : Math.log(bd.doubleValue());
      double tolerance = nearOne ? 1e-15 : 1e-12;
      Double lnResult = (Double) LN.evaluate(List.of(bd), CTX);
      Double log10Result = (Double) LOG.evaluate(List.of(BigDecimal.TEN, bd), CTX);
      assertThat(lnResult).isCloseTo(expectedLn, within(tolerance));
      assertThat(log10Result).isCloseTo(expectedLn / Math.log(10.0d), within(tolerance));
   }
}
