package org.infinispan.query.objectfilter.impl.syntax.update;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;

import org.infinispan.query.functions.QueryFunctionContext;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("unit")
public class StringPaddingTest {

   private final QueryFunctionContext context = new QueryFunctionContext(null, null, Map.of(), QueryFunctionRegistry.standard());

   private String evaluate(String name, Object... args) {
      return (String) new FunctionCallUpdateValueExpr(name, Arrays.asList(args)).evaluate(context);
   }

   @Test
   public void testDefaultAndRepeatedFill() {
      assertThat(evaluate("LPAD", "hi", 4)).isEqualTo("  hi");
      assertThat(evaluate("rPad", "hi", 4)).isEqualTo("hi  ");
      assertThat(evaluate("lpad", "hi", 5, "xy")).isEqualTo("xyxhi");
      assertThat(evaluate("rpad", "hi", 5, "xy")).isEqualTo("hixyx");
      assertThat(evaluate("lpad", 42, " 5 ", 0)).isEqualTo("00042");
      assertThat(evaluate("rpad", "", 3, "ab")).isEqualTo("aba");
      assertThat(evaluate("rpad", "x", 3.9, ".")).isEqualTo("x..");
   }

   @Test
   public void testShorterWidthsAndEmptyFill() {
      for (String name : List.of("lpad", "rpad")) {
         assertThat(evaluate(name, "abc", 3)).isEqualTo("abc");
         assertThat(evaluate(name, "abc", 2)).isEqualTo("ab");
         assertThat(evaluate(name, "abc", 0)).isEmpty();
         assertThat(evaluate(name, "abc", Long.MIN_VALUE)).isEmpty();
         assertThat(evaluate(name, "abc", 2, "")).isEqualTo("ab");
         assertThat(evaluate(name, "abc", Long.MAX_VALUE, "")).isEqualTo("abc");
      }
   }

   @Test
   public void testCodePointBoundaries() {
      assertThat(evaluate("lpad", "😃ab", 1)).isEqualTo("😃");
      assertThat(evaluate("rpad", "a😃b", 2)).isEqualTo("a😃");
      assertThat(evaluate("lpad", "😃", 4, "🚀x")).isEqualTo("🚀x🚀😃");
      assertThat(evaluate("rpad", "😃", 2, "🚀x")).isEqualTo("😃🚀");
   }

   @Test
   public void testNullArguments() {
      for (String name : List.of("lpad", "rpad")) {
         assertThat(evaluate(name, null, 4)).isNull();
         assertThat(evaluate(name, "abc", null)).isNull();
         assertThat(evaluate(name, "abc", 1, null)).isNull();
      }
   }

   @Test
   public void testInvalidArguments() {
      assertThatThrownBy(() -> evaluate("lpad", "x")).isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("ISPN028549").hasMessageContaining("lpad");
      assertThatThrownBy(() -> evaluate("rpad", "x", 2, "y", "z")).isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("ISPN028549").hasMessageContaining("rpad");
      assertThatThrownBy(() -> evaluate("rpad", "x", "many")).isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("ISPN028551").hasMessageContaining("argument 2");
      for (Number width : List.of(Double.NaN, Float.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY)) {
         assertThatThrownBy(() -> evaluate("lpad", "x", width))
               .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("ISPN028551");
      }
   }

   @Test
   public void testOutputLimitInUtf16Units() {
      int limit = 1 << 20;
      assertThat(evaluate("lpad", "x", limit)).hasSize(limit);
      assertThat(evaluate("rpad", "", limit / 2, "🚀")).hasSize(limit);
      assertThatThrownBy(() -> evaluate("rpad", "x", limit / 2 + 1, "🚀"))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("ISPN028563");
      String large = "a".repeat(limit + 1);
      assertThat(evaluate("lpad", large, 2)).isEqualTo("aa");
      assertThatThrownBy(() -> evaluate("lpad", large, limit + 1))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("ISPN028563");
      String supplementary = "🚀".repeat(limit / 2 + 2);
      assertThatThrownBy(() -> evaluate("rpad", supplementary, limit / 2 + 1))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("ISPN028563");
   }

   @Test
   public void testPartialFillAtOutputLimit() {
      int limit = 1 << 20;
      // Only the first code point of the fill is needed. It occupies two UTF-16 units.
      String text = "a".repeat(limit - 2);
      assertThat(evaluate("rpad", text, limit - 1, "🚀x")).isEqualTo(text + "🚀");
      assertThatThrownBy(() -> evaluate("lpad", text + "a", limit, "🚀x"))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("ISPN028563");
   }

   @Test
   public void testWidthCannotWrap() {
      BigInteger wide = BigInteger.ONE.shiftLeft(64).add(BigInteger.TWO);
      BigInteger negative = BigInteger.TWO.subtract(BigInteger.ONE.shiftLeft(64));
      assertThat(evaluate("lpad", "abc", negative)).isEmpty();
      assertThat(evaluate("rpad", "abc", new BigDecimal(negative))).isEmpty();
      for (Number width : List.of(4_294_967_298L, Long.MAX_VALUE, wide, new BigDecimal(wide))) {
         assertThatThrownBy(() -> evaluate("lpad", "x", width))
               .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("ISPN028563");
      }
   }

   @Test
   public void testRandomPaddingAgainstCodePointArrays() {
      Random random = new Random(18626);
      int[] alphabet = "abé漢😃🚀".codePoints().toArray();
      for (int i = 0; i < 500; i++) {
         int[] input = random.ints(random.nextInt(12), 0, alphabet.length).map(j -> alphabet[j]).toArray();
         int[] fill = random.ints(random.nextInt(6), 0, alphabet.length).map(j -> alphabet[j]).toArray();
         int width = random.nextInt(20);
         String text = new String(input, 0, input.length);
         String pattern = new String(fill, 0, fill.length);
         String prefix = new String(input, 0, Math.min(width, input.length));
         StringBuilder padding = new StringBuilder();
         for (int j = 0; fill.length > 0 && j < width - input.length; j++) {
            padding.appendCodePoint(fill[j % fill.length]);
         }
         assertThat(evaluate("lpad", text, width, pattern)).as("lpad iteration %d", i).isEqualTo(padding + prefix);
         assertThat(evaluate("rpad", text, width, pattern)).as("rpad iteration %d", i).isEqualTo(prefix + padding);
      }
   }
}
