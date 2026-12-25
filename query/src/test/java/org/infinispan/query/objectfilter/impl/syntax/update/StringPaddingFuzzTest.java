package org.infinispan.query.objectfilter.impl.syntax.update;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.Map;

import org.infinispan.query.functions.QueryFunctionContext;
import org.infinispan.testing.jupiter.tags.Fuzz;

import com.code_intelligence.jazzer.api.FuzzedDataProvider;
import com.code_intelligence.jazzer.junit.FuzzTest;

@Fuzz
public class StringPaddingFuzzTest {

   private final QueryFunctionContext context = new QueryFunctionContext(null, null, Map.of(), QueryFunctionRegistry.standard());

   @FuzzTest(maxDuration = "5m")
   void fuzzPadding(FuzzedDataProvider data) {
      int width = data.consumeInt(-2, 64);
      boolean defaultFill = data.consumeBoolean();
      String text = data.consumeString(data.consumeInt(0, 24));
      String fill = defaultFill ? " " : data.consumeString(12);
      List<?> args = defaultFill ? List.of(text, width) : List.of(text, width, fill);

      // Build the expected result one code point at a time, without UTF-16 offsets.
      int[] input = text.codePoints().toArray();
      int[] pattern = fill.codePoints().toArray();
      String prefix = new String(input, 0, Math.min(input.length, Math.max(0, width)));
      StringBuilder padding = new StringBuilder();
      for (int i = 0; pattern.length > 0 && i < width - input.length; i++) {
         padding.appendCodePoint(pattern[i % pattern.length]);
      }

      assertEquals(padding + prefix, new FunctionCallUpdateValueExpr("lpad", args).evaluate(context));
      assertEquals(prefix + padding, new FunctionCallUpdateValueExpr("rpad", args).evaluate(context));
   }
}
