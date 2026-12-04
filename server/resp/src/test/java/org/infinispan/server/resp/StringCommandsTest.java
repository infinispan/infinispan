package org.infinispan.server.resp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.withPrecision;
import static org.infinispan.server.resp.test.RespTestingUtil.ADMIN;
import static org.infinispan.server.resp.test.RespTestingUtil.assertWrongType;
import static org.infinispan.test.TestingUtil.extractInterceptorChain;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import org.infinispan.AdvancedCache;
import org.infinispan.commands.write.RemoveCommand;
import org.infinispan.commons.dataconversion.MediaType;
import org.infinispan.commons.time.ControlledTimeService;
import org.infinispan.configuration.cache.ConfigurationBuilder;
import org.infinispan.context.InvocationContext;
import org.infinispan.interceptors.DDAsyncInterceptor;
import org.infinispan.security.Security;
import org.infinispan.testing.Exceptions;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import io.lettuce.core.CopyArgs;
import io.lettuce.core.GetExArgs;
import io.lettuce.core.KeyValue;
import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.SetArgs;
import io.lettuce.core.StrAlgoArgs;
import io.lettuce.core.StringMatchResult;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.output.IntegerOutput;
import io.lettuce.core.output.ValueOutput;
import io.lettuce.core.protocol.CommandArgs;
import io.lettuce.core.protocol.ProtocolKeyword;

@Test(groups = "functional", testName = "server.resp.StringCommandsTest")
public class StringCommandsTest extends SingleNodeRespBaseTest {

   @Override
   public Object[] factory() {
      return new Object[]{
            new StringCommandsTest(),
            new StringCommandsTest().withAuthorization()
      };
   }

   @Test
   public void testIncrNotPresent() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String nonPresentKey = "incr-notpresent";
      Long newValue = redis.incr(nonPresentKey);
      assertThat(newValue.longValue()).isEqualTo(1L);

      Long nextValue = redis.incr(nonPresentKey);
      assertThat(nextValue.longValue()).isEqualTo(2L);
   }

   @Test
   public void testIncrPresent() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "incr";
      redis.set(key, "12");

      Long newValue = redis.incr(key);
      assertThat(newValue.longValue()).isEqualTo(13L);

      Long nextValue = redis.incr(key);
      assertThat(nextValue.longValue()).isEqualTo(14L);
   }

   @Test
   public void testIncrPresentNotInteger() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "incr-string";
      redis.set(key, "foo");

      assertThatThrownBy(() -> redis.incr(key))
            .isInstanceOf(RedisCommandExecutionException.class)
            .hasMessageContaining("value is not an integer or out of range");
   }

   @Test
   public void testDecrNotPresent() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String nonPresentKey = "decr-notpresent";
      Long newValue = redis.decr(nonPresentKey);
      assertThat(newValue.longValue()).isEqualTo(-1L);

      Long nextValue = redis.decr(nonPresentKey);
      assertThat(nextValue.longValue()).isEqualTo(-2L);
   }

   @Test
   public void testDecrPresent() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "decr";
      redis.set(key, "12");

      Long newValue = redis.decr(key);
      assertThat(newValue.longValue()).isEqualTo(11L);

      Long nextValue = redis.decr(key);
      assertThat(nextValue.longValue()).isEqualTo(10L);
   }

   @Test
   public void testIncrResultsNan() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "incr-to-nan";

      redis.set(key, "inf");
      assertThatThrownBy(() -> redis.incrbyfloat(key, -100))
            .isInstanceOf(RedisCommandExecutionException.class)
            .hasMessage("ERR increment would produce NaN or Infinity");

      redis.set(key, "1");
      assertThatThrownBy(() -> redis.incrbyfloat(key, Double.POSITIVE_INFINITY))
            .isInstanceOf(RedisCommandExecutionException.class)
            .hasMessage("ERR increment would produce NaN or Infinity");
   }

   @Test
   public void testIncrbyNotPresent() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String nonPresentKey = "incrby-notpresent";
      Long newValue = redis.incrby(nonPresentKey, 42);
      assertThat(newValue.longValue()).isEqualTo(42L);

      Long nextValue = redis.incrby(nonPresentKey, 2);
      assertThat(nextValue.longValue()).isEqualTo(44L);
   }

   @Test
   public void testIncrbyPresent() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "incrby";
      redis.set(key, "12");

      Long newValue = redis.incrby(key, 23);
      assertThat(newValue.longValue()).isEqualTo(35L);

      Long nextValue = redis.incrby(key, 23);
      assertThat(nextValue.longValue()).isEqualTo(58L);
   }

   @Test
   public void testIncrbyPresentNotInteger() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "incrby-string";
      redis.set(key, "foo");
      assertThatThrownBy(() -> redis.incrby(key, 1), "")
            .isInstanceOf(RedisCommandExecutionException.class)
            .hasMessageContaining("value is not an integer or out of range");
   }

   @Test
   public void testDecrbyNotPresent() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String nonPresentKey = "decrby-notpresent";
      Long newValue = redis.decrby(nonPresentKey, 42);
      assertThat(newValue.longValue()).isEqualTo(-42L);

      Long nextValue = redis.decrby(nonPresentKey, 2);
      assertThat(nextValue.longValue()).isEqualTo(-44L);
   }

   @Test
   public void testDecrbyPresent() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "decrby";
      redis.set(key, "12");

      Long newValue = redis.decrby(key, 10);
      assertThat(newValue.longValue()).isEqualTo(2L);

      Long nextValue = redis.decrby(key, 10);
      assertThat(nextValue.longValue()).isEqualTo(-8L);
   }

   @Test
   public void testIncrbyFloatNotPresent() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String nonPresentKey = "incrbyfloat-notpresent";
      Double newValue = redis.incrbyfloat(nonPresentKey, 0.42);
      assertThat(newValue.doubleValue()).isEqualTo(0.42, withPrecision(2d));

      Double nextValue = redis.incrbyfloat(nonPresentKey, 0.2);
      assertThat(nextValue.doubleValue()).isEqualTo(0.62, withPrecision(2d));
   }

   @Test
   public void testIncrbyFloatPresent() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "incrbyfloat";
      redis.set(key, "0.12");

      Double newValue = redis.incrbyfloat(key, 0.23);
      assertThat(newValue.doubleValue()).isEqualTo(0.35, withPrecision(2d));

      Double nextValue = redis.incrbyfloat(key, -0.23);
      assertThat(nextValue.doubleValue()).isEqualTo(0.12, withPrecision(2d));
   }

   @Test
   public void testIncrbyFloatPresentNotFloat() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "incrbyfloat-string";
      redis.set(key, "foo");
      assertThatThrownBy(() -> redis.incrbyfloat(key, 0.1), "")
            .isInstanceOf(RedisCommandExecutionException.class)
            .hasMessageContaining("value is not a valid float");
   }

   @Test
   public void testAppend() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "append";
      String val = "Hello";
      String app = " World";
      String expect = val + app;
      redis.set(key, val);
      long retVal = redis.append(key, app);
      assertThat(retVal).isEqualTo(expect.length());
      assertThat(redis.get(key)).isEqualTo(expect);
   }

   @Test
   public void testAppendNotPresent() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "append";
      String app = " World";
      String expect = app;
      long retVal = redis.append(key, app);
      assertThat(retVal).isEqualTo(expect.length());
      String val = redis.get(key);
      assertThat(val).isEqualTo(expect);
   }

   @Test
   public void testGetdel() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "getdel";
      redis.set(key, "value");
      String retval = redis.getdel(key);
      assertThat(retval).isEqualTo("value");
      assertThat(redis.get(key)).isNull();
   }

   @Test
   public void testGetdelNotPresent() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "getdel-notpresent";
      assertThat(redis.getdel(key)).isNull();
   }

   @Test
   public void testStrlen() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "strlen";
      String val = "Hello";
      String app = " World";
      redis.set(key, val);
      assertThat(redis.strlen(key)).isEqualTo(5);
      long retVal = redis.append(key, app);
      assertThat(redis.strlen(key)).isEqualTo(retVal);
   }

   @Test
   public void testStrlenUTF8() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "strlen-nonascii";
      String val = "Euro is €";
      String app = " yen is ¥";
      redis.set(key, val);
      assertThat(redis.strlen(key)).isEqualTo(11);
      // See if append and strlen are consistent
      long retVal = redis.append(key, app);
      assertThat(redis.strlen(key)).isEqualTo(retVal);
   }

   @Test
   public void testStrlenNotPresent() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "strlen-notpresent";
      assertThat(redis.strlen(key)).isEqualTo(0);
   }

   @Test
   public void testLcsCommand() {
      String key1 = "lcs-test-k1";
      String key2 = "lcs-test-k2";

      RedisCommands<String, String> redis = redisConnection.sync();
      redis.set(key1, "ohmytext");
      redis.set(key2, "mynewtext");

      CustomStringCommands commands = CustomStringCommands.instance(redisConnection);

      byte[] k1 = key1.getBytes(StandardCharsets.US_ASCII);
      byte[] k2 = key2.getBytes(StandardCharsets.US_ASCII);

      byte[] match = commands.lcs(k1, k2);
      assertThat(new String(match, StandardCharsets.US_ASCII)).isEqualTo("mytext");
      assertThat(commands.lcsLen(k1, k2)).isEqualTo(6);
   }

   @Test(dataProvider = "lcsCases")
   public void testLcs(String v1, String v2, String resp, int[][] idx) {
      String key1 = "lcs-base-1";
      String key2 = "lcs-base-2";
      RedisCommands<String, String> redis = redisConnection.sync();
      redis.set(key1, v1);
      redis.set(key2, v2);
      StrAlgoArgs args = StrAlgoArgs.Builder.keys(key1, key2);
      StringMatchResult res = redis.stralgoLcs(args);
      assertThat(res.getMatchString()).isEqualTo(resp);
      assertThat(res.getLen()).isZero();
   }

   @Test(dataProvider = "lcsCases")
   public void testLcsLen(String v1, String v2, String resp, int[][] idx) {
      String key1 = "lcs-base-1";
      String key2 = "lcs-base-2";
      RedisCommands<String, String> redis = redisConnection.sync();
      redis.set(key1, v1);
      redis.set(key2, v2);
      StrAlgoArgs args = StrAlgoArgs.Builder.keys(key1, key2).justLen();
      StringMatchResult res = redis.stralgoLcs(args);
      assertThat(res.getLen()).isEqualTo(resp.length());
      assertThat(res.getMatchString()).isNull();
   }

   @Test(dataProvider = "lcsCases")
   public void testLcsIdx(String v1, String v2, String resp, int[][] idx) {
      String key1 = "lcs-base-1";
      String key2 = "lcs-base-2";
      RedisCommands<String, String> redis = redisConnection.sync();
      redis.set(key1, v1);
      redis.set(key2, v2);
      StrAlgoArgs args = StrAlgoArgs.Builder.keys(key1, key2).withIdx();
      StringMatchResult res = redis.stralgoLcs(args);
      checkIdx(resp, idx, res, false);
   }

   @Test(dataProvider = "lcsCases")
   public void testLcsIdxWithLen(String v1, String v2, String resp, int[][] idx) {
      String key1 = "lcs-base-1";
      String key2 = "lcs-base-2";
      RedisCommands<String, String> redis = redisConnection.sync();
      redis.set(key1, v1);
      redis.set(key2, v2);
      StrAlgoArgs args = StrAlgoArgs.Builder.keys(key1, key2).withIdx().withMatchLen();
      StringMatchResult res = redis.stralgoLcs(args);
      checkIdx(resp, idx, res, true);
   }

   @Test(dataProvider = "lcsCasesWithMinLen")
   public void testLcsIdxWithMinLen(String v1, String v2, String resp, int[][] idxs, int minLen) {
      String key1 = "lcs-base-1";
      String key2 = "lcs-base-2";
      RedisCommands<String, String> redis = redisConnection.sync();
      redis.set(key1, v1);
      redis.set(key2, v2);
      StrAlgoArgs args = StrAlgoArgs.Builder.keys(key1, key2).withIdx().minMatchLen(minLen);
      int[][] idx = Arrays.stream(idxs).filter(pos -> pos.length == 1 || pos[1] - pos[0] >= minLen - 1)
            .toArray(int[][]::new);
      StringMatchResult res = redis.stralgoLcs(args);
      checkIdx(resp, idx, res, false);
   }

   @DataProvider
   public Object[][] lcsCases() {
      return new Object[][]{
            {"GAC", "AGCAT", "AC", new int[][]{{2, 2, 2, 2}, {1, 1, 0, 0}, {2}}},
            {"XMJYAUZ", "MZJAWXU", "MJAU",
                  new int[][]{{5, 5, 6, 6}, {4, 4, 3, 3}, {2, 2, 2, 2}, {1, 1, 0, 0}, {4}}},
            {"ohmytext", "mynewtext", "mytext", new int[][]{{4, 7, 5, 8}, {2, 3, 0, 1}, {6}}},
            {"ABCBDAB", "BDCABA", "BDAB", new int[][]{{5, 6, 3, 4}, {3, 4, 0, 1}, {4}}},
            {"ABCEZ12 21AAZ", "12ABZ 21AZAZ", "ABZ 21AAZ",
                  new int[][]{{11, 12, 10, 11}, {7, 10, 5, 8}, {4, 4, 4, 4}, {0, 1, 2, 3}, {9}}}
      };
   }

   @DataProvider
   public Object[][] lcsCasesWithMinLen() {
      List<Object[]> testCases = new ArrayList<>();
      var minLengths = new Object[][]{{1}, {2}, {4}, {10}};
      var lcsCases = this.lcsCases();
      for (Object[] len : minLengths) {
         for (Object[] lcsCase : lcsCases) {
            testCases.add(Stream.concat(Arrays.stream(lcsCase), Arrays.stream(len)).toArray());
         }
      }
      return testCases.toArray(new Object[0][]);
   }

   private void checkIdx(String resp, int[][] idx, StringMatchResult res, boolean withLen) {
      var matches = res.getMatches();
      assertThat(matches.size()).isEqualTo(idx.length - 1);
      for (int i = 0; i < matches.size(); i++) {
         assertThat(matches.get(i).getA().getStart()).isEqualTo(idx[i][0]);
         assertThat(matches.get(i).getA().getEnd()).isEqualTo(idx[i][1]);
         assertThat(matches.get(i).getB().getStart()).isEqualTo(idx[i][2]);
         assertThat(matches.get(i).getB().getEnd()).isEqualTo(idx[i][3]);
         if (withLen) {
            assertThat(matches.get(i).getMatchLen()).isEqualTo(idx[i][1] - idx[i][0] + 1);
         }
      }
      assertThat(res.getLen()).isEqualTo(resp.length());
      assertThat(res.getMatchString()).isNull();
   }

   @Test
   void testGetRange() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "getrange";
      // SET mykey "A long string for testing"
      redis.set(key, "A long string for testing");
      assertThat(redis.getrange(key, 1, 7)).isEqualTo(" long s");
      // Check negative range
      assertThat(redis.getrange(key, 10, -2)).isEqualTo("ing for testin");
      // Test large range
      assertThat(redis.getrange(key, 0, Long.MAX_VALUE)).isEqualTo("A long string for testing");
      assertThat(redis.getrange(key, Long.MIN_VALUE, Long.MAX_VALUE)).isEqualTo("A long string for testing");
      assertThat(redis.getrange(key, 0, -Long.MAX_VALUE)).isEqualTo("");
      assertThat(redis.getrange(key, Long.MAX_VALUE, -Long.MAX_VALUE)).isEqualTo("");
      // Test single character
      // GETRANGE mykey 0 0
      assertThat(redis.getrange(key, 0, 0)).isEqualTo("A");
      // GETRANGE mykey -1 -1
      assertThat(redis.getrange(key, -1, -1)).isEqualTo("g");
      // GETRANGE mykey 4 4
      assertThat(redis.getrange(key, 4, 4)).isEqualTo("n");
      // GETRANGE mykey -5 -5
      assertThat(redis.getrange(key, -5, -5)).isEqualTo("s");
      // End before beginning
      assertThat(redis.getrange(key, 3, 2)).isEqualTo("");
      // Non-existent entry
      assertThat(redis.getrange("something", 0, 10)).isEqualTo("");
   }

   @Test
   void testGetRangeMultibyte() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "getrange";
      redis.set(key, "Testing with € char");
      var g = redis.getrange(key, 13, 20);
      assertThat(g).isEqualTo("€ char");
      // Check negative range
      assertThat(redis.getrange(key, 10, -2)).isEqualTo("th € cha");
   }

   @Test
   public void testSetrange() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "setrange";
      redis.set(key, "A long string for testing");
      assertThat(redis.setrange(key, 2, "tiny")).isEqualTo(25);
      assertThat(redis.get(key)).isEqualTo("A tiny string for testing");
      // SETRANGE setrange 0 ""
      assertThat(redis.setrange("setrange", 0, "")).isEqualTo(25);
      // EXISTS setrange
      assertThat(redis.exists("setrange")).isEqualTo(1);
      // SETRANGE unkexisting 0 ""
      assertThat(redis.setrange("unkexisting", 0, "")).isEqualTo(0);
      // EXISTS unkexisting
      assertThat(redis.exists("unkexisting")).isEqualTo(0);
   }

   @Test
   public void testSetrangePatchOverflowsLength() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "setrange";
      redis.set(key, "A long string for testing");
      assertThat(redis.setrange(key, 18, "setrange testing")).isEqualTo(34);
      assertThat(redis.get(key)).isEqualTo("A long string for setrange testing");
   }

   @Test
   public void testSetrangeOffsetGreaterThanLength() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "setrange";
      redis.set(key, "A long string for testing");
      assertThat(redis.setrange(key, 30, "my setrange")).isEqualTo(41);
      assertThat(redis.get(key)).isEqualTo("A long string for testing\u0000\u0000\u0000\u0000\u0000my setrange");
   }

   @Test
   public void testSetrangeNotPresent() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "setrange-notpresent";
      assertThat(redis.setrange(key, 5, "my setrange")).isEqualTo(16);
      assertThat(redis.get(key)).isEqualTo("\u0000\u0000\u0000\u0000\u0000my setrange");
   }

   @Test
   public void testGetexWithEX() throws InterruptedException {
      RedisCommands<String, String> redis = redisConnection.sync();
      GetExArgs args = GetExArgs.Builder.ex(1);
      String key = "getexex";
      String value = "getex-value";
      redis.set(key, value);
      redis.getex(key, args);
      assertThat(redis.get(key)).isEqualTo(value);
      ((ControlledTimeService) this.timeService).advance(2000);
      assertThat(redis.get(key)).isNull();
   }

   @Test
   public void testGetexWithPEX() throws InterruptedException {
      RedisCommands<String, String> redis = redisConnection.sync();
      GetExArgs args = GetExArgs.Builder.px(500);
      String key = "getexpex";
      String value = "getexpex-value";
      redis.set(key, value);
      redis.getex(key, args);
      assertThat(redis.get(key)).isEqualTo(value);
      ((ControlledTimeService) this.timeService).advance(1000);
      assertThat(redis.get(key)).isNull();
   }

   @Test
   public void testGetexWithPERSIST() throws InterruptedException {
      RedisCommands<String, String> redis = redisConnection.sync();
      GetExArgs args = GetExArgs.Builder.ex(2);
      String key = "getexpersist";
      String value = "getexpersist-value";
      redis.set(key, value);
      redis.getex(key, args);
      assertThat(redis.get(key)).isEqualTo(value);
      ((ControlledTimeService) this.timeService).advance(1000);
      args = GetExArgs.Builder.persist();
      redis.getex(key, args);
      ((ControlledTimeService) this.timeService).advance(1500);
      assertThat(redis.get(key)).isEqualTo(value);
   }

   @Test
   public void testGetexWithEXNotPresent() throws InterruptedException {
      RedisCommands<String, String> redis = redisConnection.sync();
      GetExArgs args = GetExArgs.Builder.ex(2);
      String key = "getexex";
      redis.getex(key, args);
      assertThat(redis.get(key)).isNull();
   }

   @Test
   public void testSetWithEX() throws InterruptedException {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "setex";
      String value = "getex-value";
      var args = new SetArgs().ex(1);
      redis.set(key, value, args);
      assertThat(redis.get(key)).isEqualTo(value);
      ((ControlledTimeService) this.timeService).advance(2000);
      assertThat(redis.get(key)).isNull();
   }

   @Test
   public void testSetWithXX() throws InterruptedException {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "setxx";
      String value = "getex-value";
      var args = new SetArgs().xx();
      assertThat(redis.set(key, value, args)).isNull();
      redis.set(key, value);
      assertThat(redis.set(key, value, args)).isEqualTo("OK");
   }

   @Test
   public void testSetWithXXWithTTL() throws InterruptedException {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "setxx";
      String value = "getex-value";
      redis.set(key, value);
      var args = new SetArgs().xx().px(10000);
      assertThat(redis.set(key, value, args)).isEqualTo("OK");
      assertThat(redis.ttl(key)).isEqualTo(10);
   }

   @Test
   public void testMsetnx() {
      RedisCommands<String, String> redis = redisConnection.sync();
      Map<String, String> values = new HashMap<String, String>();
      values.put("k1", "v1");
      values.put("k3", "v3");
      values.put("k4", "v4");
      assertThat(redis.msetnx(values)).isEqualTo(true);

      List<KeyValue<String, String>> expected = new ArrayList<>(4);
      expected.add(KeyValue.just("k1", "v1"));
      expected.add(KeyValue.empty("k2"));
      expected.add(KeyValue.just("k3", "v3"));
      expected.add(KeyValue.just("k4", "v4"));

      List<KeyValue<String, String>> results = redis.mget("k1", "k2", "k3", "k4");
      assertThat(results).containsExactlyElementsOf(expected);

      values.clear();
      values.put("k4", "v4");
      values.put("k5", "v5");
      values.put("k6", "v6");
      assertThat(redis.msetnx(values)).isEqualTo(false);

      expected.clear();
      expected.add(KeyValue.just("k4", "v4"));
      expected.add(KeyValue.empty("k5"));
      expected.add(KeyValue.empty("k6"));

      results = redis.mget("k4", "k5", "k6");
      assertThat(results).containsExactlyElementsOf(expected);
   }

   @Test
   public void testMsetnxSameKey() {
      // Needs custom command to allow byte[] args
      CustomStringCommands commands = CustomStringCommands.instance(redisConnection);
      Long l = commands.msetnxSameKey(new byte[]{'k', '1'}, new byte[]{'v', '1'}, new byte[]{'v', '2'}, new byte[]{'v', '3'}, new byte[]{'v', '4'});
      assertThat(l).isEqualTo(1);
      String actual = redisConnection.sync().get("k1");
      assertThat(actual).isEqualTo("v4");
   }

   @Test
   public void testSetex() {
      RedisCommands<String, String> redis = redisConnection.sync();

      assertThatThrownBy(() -> redis.setex("key", -30, "value"))
            .isInstanceOf(RedisCommandExecutionException.class)
            .hasMessage("ERR invalid expire time in 'SETEX' command");

      assertThat(redisConnection.isOpen()).isTrue();

      assertThat(redis.setex("key", 1, "value")).isEqualTo("OK");
      assertThat(redis.ttl("key")).isEqualTo(1);

      ((ControlledTimeService) timeService).advance(2_000);
      assertThat(redis.get("key")).isNull();
   }

   @Test
   public void testSetnx() {
      RedisCommands<String, String> redis = redisConnection.sync();

      assertThat(redis.setnx("key", "value")).isTrue();
      assertThat(redis.setnx("key", "another-value")).isFalse();

      assertThat(redis.get("key")).isEqualTo("value");
   }

   @Test
   public void testGetset() {
      RedisCommands<String, String> redis = redisConnection.sync();

      assertThat(redis.getset("key", "value")).isNull();
      assertThat(redis.getset("key", "another")).isEqualTo("value");
      assertThat(redis.get("key")).isEqualTo("another");
   }

   @Test
   public void testGetsetWrongType() {
      RedisCommands<String, String> redis = redisConnection.sync();
      assertWrongType(() -> redis.lpush("key", "value"), () -> redis.getset("key", "shouldfail"));
      assertWrongType(() -> {
      }, () -> redis.get("key"));
      assertThat(redis.lrange("key", 0, -1)).containsExactly("value");
   }

   @Test
   public void testGetsetCounter() {
      RedisCommands<String, String> redis = redisConnection.sync();

      assertThat(redis.incr("counter")).isEqualTo(1);
      assertThat(redis.getset("counter", "0")).isEqualTo("1");
      assertThat(redis.get("counter")).isEqualTo("0");
   }

   @Test
   public void testPsetex() {
      RedisCommands<String, String> redis = redisConnection.sync();

      assertThat(redis.psetex("key", 1000, "value")).isEqualTo("OK");
      assertThat(redis.pttl("key")).isEqualTo(1000);

      ((ControlledTimeService) timeService).advance(1001);
      assertThat(redis.get("key")).isNull();
   }

   @Test
   public void testMget() {
      RedisCommands<String, String> redis = redisConnection.sync();
      redis.set("k1", "v1");
      redis.sadd("k2", "s1", "s2", "s3");
      redis.set("k3", "v3");
      redis.set("k4", "v4");
      var results = redis.mget("k1", "k2", "k3", "k4", "k5");
      List<KeyValue<String, String>> expected = new ArrayList<>(5);
      expected.add(KeyValue.just("k1", "v1"));
      expected.add(KeyValue.empty("k2"));
      expected.add(KeyValue.just("k3", "v3"));
      expected.add(KeyValue.just("k4", "v4"));
      expected.add(KeyValue.empty("k5"));
      assertThat(results).containsExactlyElementsOf(expected);
   }

   @Test
   public void testDigest() {
      RedisCommands<String, String> redis = redisConnection.sync();

      // Test with existing key
      redis.set("digest-key", "Hello world");
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8).addKey("digest-key");
      String result = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), args);
      assertThat(result).isNotNull();
      assertThat(result).hasSize(16); // 64-bit hash = 16 hex characters
      assertThat(result).matches("[0-9a-f]{16}");

      // Test with non-existing key
      args = new CommandArgs<>(StringCodec.UTF8).addKey("nonexistent-key");
      result = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), args);
      assertThat(result).isNull();

      // Test same value produces same hash
      redis.set("digest-key2", "Hello world");
      args = new CommandArgs<>(StringCodec.UTF8).addKey("digest-key2");
      String result2 = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), args);
      args = new CommandArgs<>(StringCodec.UTF8).addKey("digest-key");
      String result1 = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), args);
      assertThat(result1).isEqualTo(result2);

      // Test different values produce different hashes
      redis.set("digest-key3", "Different value");
      args = new CommandArgs<>(StringCodec.UTF8).addKey("digest-key3");
      String result3 = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), args);
      assertThat(result3).isNotEqualTo(result1);
   }

   /**
    * Clients compute XXH3-64 digests locally, so DIGEST, DELEX and SET must agree with digests known in advance, not
    * just with each other. The value and digest are the test vector from redis/redis#14496.
    */
   @Test
   public void testDigestMatchesClientComputedDigest() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String value = "v8lf0c11xh8ymlqztfd3eeq16kfn4sspw7fqmnuuq3k3t75em5wdizgcdw7uc26nnf961u2jkfzkjytls2kwlj7626sd";
      String digest = "00006c38adf31777";

      redis.set("digest-known", value);
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8).addKey("digest-known");
      assertThat(redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), args)).isEqualTo(digest);

      redis.set("digest-empty", "");
      args = new CommandArgs<>(StringCodec.UTF8).addKey("digest-empty");
      assertThat(redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), args)).isEqualTo("2d06800538d394c2");

      args = new CommandArgs<>(StringCodec.UTF8).addKey("digest-known").add("newvalue").add("IFDEQ").add(digest);
      assertThat(redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args)).isEqualTo("OK");
      assertThat(redis.get("digest-known")).isEqualTo("newvalue");

      redis.set("digest-known", value);
      args = new CommandArgs<>(StringCodec.UTF8).addKey("digest-known").add("IFDNE").add(digest);
      assertThat(redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args)).isEqualTo(0L);
      assertThat(redis.get("digest-known")).isEqualTo(value);

      args = new CommandArgs<>(StringCodec.UTF8).addKey("digest-known").add("IFDEQ").add(digest);
      assertThat(redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args)).isEqualTo(1L);
      assertThat(redis.get("digest-known")).isNull();
   }

   @Test
   public void testDelex() {
      RedisCommands<String, String> redis = redisConnection.sync();

      // Test unconditional delete
      redis.set("delex-key1", "value1");
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8).addKey("delex-key1");
      Long result = redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo(1L);
      assertThat(redis.get("delex-key1")).isNull();

      // Test delete non-existing key
      args = new CommandArgs<>(StringCodec.UTF8).addKey("nonexistent");
      result = redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo(0L);
   }

   @Test
   public void testDelexIfeq() {
      RedisCommands<String, String> redis = redisConnection.sync();

      // Test IFEQ - value matches
      redis.set("delex-ifeq", "matchme");
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("delex-ifeq").add("IFEQ").add("matchme");
      Long result = redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo(1L);
      assertThat(redis.get("delex-ifeq")).isNull();

      // Test IFEQ - value doesn't match
      redis.set("delex-ifeq2", "actualvalue");
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("delex-ifeq2").add("IFEQ").add("differentvalue");
      result = redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo(0L);
      assertThat(redis.get("delex-ifeq2")).isEqualTo("actualvalue");
   }

   @Test
   public void testDelexIfne() {
      RedisCommands<String, String> redis = redisConnection.sync();

      // Test IFNE - value doesn't match (should delete)
      redis.set("delex-ifne", "currentvalue");
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("delex-ifne").add("IFNE").add("othervalue");
      Long result = redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo(1L);
      assertThat(redis.get("delex-ifne")).isNull();

      // Test IFNE - value matches (should not delete)
      redis.set("delex-ifne2", "samevalue");
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("delex-ifne2").add("IFNE").add("samevalue");
      result = redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo(0L);
      assertThat(redis.get("delex-ifne2")).isEqualTo("samevalue");
   }

   @Test
   public void testDelexIfdeq() {
      RedisCommands<String, String> redis = redisConnection.sync();

      // First get the digest of a value
      redis.set("delex-ifdeq", "Hello world");
      CommandArgs<String, String> digestArgs = new CommandArgs<>(StringCodec.UTF8).addKey("delex-ifdeq");
      String digest = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), digestArgs);

      // Test IFDEQ - digest matches (should delete)
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("delex-ifdeq").add("IFDEQ").add(digest);
      Long result = redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo(1L);
      assertThat(redis.get("delex-ifdeq")).isNull();

      // Test IFDEQ - digest doesn't match (should not delete)
      redis.set("delex-ifdeq2", "Different value");
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("delex-ifdeq2").add("IFDEQ").add(digest);
      result = redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo(0L);
      assertThat(redis.get("delex-ifdeq2")).isEqualTo("Different value");
   }

   @Test
   public void testDelexIfdne() {
      RedisCommands<String, String> redis = redisConnection.sync();

      // First get the digest of a value
      redis.set("delex-ifdne", "Hello world");
      CommandArgs<String, String> digestArgs = new CommandArgs<>(StringCodec.UTF8).addKey("delex-ifdne");
      String digest = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), digestArgs);

      // Test IFDNE - digest matches (should NOT delete)
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("delex-ifdne").add("IFDNE").add(digest);
      Long result = redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo(0L);
      assertThat(redis.get("delex-ifdne")).isEqualTo("Hello world");

      // Test IFDNE - digest doesn't match (should delete)
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("delex-ifdne").add("IFDNE").add("0000000000000000");
      result = redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo(1L);
      assertThat(redis.get("delex-ifdne")).isNull();
   }

   @Test
   public void testDelexReevaluatesConditionWhenValueChangesConcurrently() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "delex-concurrent";
      ReplaceBeforeConditionalRemove interceptor = Security.doAs(ADMIN, () -> {
         AdvancedCache<Object, Object> octetCache = cache.getAdvancedCache()
               .withMediaType(MediaType.APPLICATION_OCTET_STREAM, MediaType.APPLICATION_OCTET_STREAM);
         ReplaceBeforeConditionalRemove i = new ReplaceBeforeConditionalRemove(octetCache);
         extractInterceptorChain(cache).addInterceptor(i, 0);
         return i;
      });
      try {
         // The value changes between the read and the remove, but the new value also satisfies IFNE: delete it
         redis.set(key, "a");
         interceptor.replaceOnce(key, "b");
         assertThat(delex(redis, key, "IFNE", "forbidden")).isEqualTo(1L);
         assertThat(interceptor.fired()).isTrue();
         assertThat(redis.get(key)).isNull();

         // The new value no longer satisfies IFNE: keep it
         redis.set(key, "a");
         interceptor.replaceOnce(key, "forbidden");
         assertThat(delex(redis, key, "IFNE", "forbidden")).isEqualTo(0L);
         assertThat(interceptor.fired()).isTrue();
         assertThat(redis.get(key)).isEqualTo("forbidden");

         // Same for IFDNE when both values differ from the digest
         redis.set(key, "a");
         interceptor.replaceOnce(key, "b");
         assertThat(delex(redis, key, "IFDNE", "0000000000000000")).isEqualTo(1L);
         assertThat(interceptor.fired()).isTrue();
         assertThat(redis.get(key)).isNull();
      } finally {
         Security.doAs(ADMIN, () -> extractInterceptorChain(cache).removeInterceptor(ReplaceBeforeConditionalRemove.class));
      }
   }

   private static Long delex(RedisCommands<String, String> redis, String key, String condition, String value) {
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8).addKey(key).add(condition).add(value);
      return redis.dispatch(new SimpleCommand("DELEX"), new IntegerOutput<>(StringCodec.UTF8), args);
   }

   @Test
   public void testSetIfeq() {
      RedisCommands<String, String> redis = redisConnection.sync();

      // Test IFEQ - value matches, should set
      redis.set("set-ifeq", "oldvalue");
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifeq").add("newvalue").add("IFEQ").add("oldvalue");
      String result = redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo("OK");
      assertThat(redis.get("set-ifeq")).isEqualTo("newvalue");

      // Test IFEQ - value doesn't match, should not set
      redis.set("set-ifeq2", "actualvalue");
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifeq2").add("newvalue").add("IFEQ").add("wrongvalue");
      result = redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args);
      assertThat(result).isNull();
      assertThat(redis.get("set-ifeq2")).isEqualTo("actualvalue");

      // Test IFEQ - key doesn't exist, should not create
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifeq-nonexistent").add("newvalue").add("IFEQ").add("anyvalue");
      result = redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args);
      assertThat(result).isNull();
      assertThat(redis.get("set-ifeq-nonexistent")).isNull();
   }

   @Test
   public void testSetIfne() {
      RedisCommands<String, String> redis = redisConnection.sync();

      // Test IFNE - value doesn't match, should set
      redis.set("set-ifne", "currentvalue");
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifne").add("newvalue").add("IFNE").add("othervalue");
      String result = redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo("OK");
      assertThat(redis.get("set-ifne")).isEqualTo("newvalue");

      // Test IFNE - value matches, should not set
      redis.set("set-ifne2", "samevalue");
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifne2").add("newvalue").add("IFNE").add("samevalue");
      result = redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args);
      assertThat(result).isNull();
      assertThat(redis.get("set-ifne2")).isEqualTo("samevalue");

      // Test IFNE - key doesn't exist, should create
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifne-new").add("newvalue").add("IFNE").add("anyvalue");
      result = redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo("OK");
      assertThat(redis.get("set-ifne-new")).isEqualTo("newvalue");
   }

   @Test
   public void testSetIfdeq() {
      RedisCommands<String, String> redis = redisConnection.sync();

      // First get the digest of a value
      redis.set("set-ifdeq", "Hello world");
      CommandArgs<String, String> digestArgs = new CommandArgs<>(StringCodec.UTF8).addKey("set-ifdeq");
      String digest = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), digestArgs);

      // Test IFDEQ - digest matches, should set
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifdeq").add("newvalue").add("IFDEQ").add(digest);
      String result = redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo("OK");
      assertThat(redis.get("set-ifdeq")).isEqualTo("newvalue");

      // Test IFDEQ - digest doesn't match, should not set
      redis.set("set-ifdeq2", "Different value");
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifdeq2").add("newvalue").add("IFDEQ").add(digest);
      result = redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args);
      assertThat(result).isNull();
      assertThat(redis.get("set-ifdeq2")).isEqualTo("Different value");

      // Test IFDEQ - key doesn't exist, should not create
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifdeq-nonexistent").add("newvalue").add("IFDEQ").add(digest);
      result = redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args);
      assertThat(result).isNull();
      assertThat(redis.get("set-ifdeq-nonexistent")).isNull();
   }

   @Test
   public void testSetIfdne() {
      RedisCommands<String, String> redis = redisConnection.sync();

      // First get the digest of a value
      redis.set("set-ifdne", "Hello world");
      CommandArgs<String, String> digestArgs = new CommandArgs<>(StringCodec.UTF8).addKey("set-ifdne");
      String digest = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), digestArgs);

      // Test IFDNE - digest matches, should NOT set
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifdne").add("newvalue").add("IFDNE").add(digest);
      String result = redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args);
      assertThat(result).isNull();
      assertThat(redis.get("set-ifdne")).isEqualTo("Hello world");

      // Test IFDNE - digest doesn't match, should set
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifdne").add("newvalue").add("IFDNE").add("0000000000000000");
      result = redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo("OK");
      assertThat(redis.get("set-ifdne")).isEqualTo("newvalue");

      // Test IFDNE - key doesn't exist, should create
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifdne-new").add("newvalue").add("IFDNE").add(digest);
      result = redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo("OK");
      assertThat(redis.get("set-ifdne-new")).isEqualTo("newvalue");
   }

   @Test
   public void testSetIfeqWithGet() {
      RedisCommands<String, String> redis = redisConnection.sync();

      // Test IFEQ with GET - value matches, should set and return old value
      redis.set("set-ifeq-get", "oldvalue");
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifeq-get").add("newvalue").add("IFEQ").add("oldvalue").add("GET");
      String result = redis.dispatch(new SimpleCommand("SET"), new ValueOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo("oldvalue");
      assertThat(redis.get("set-ifeq-get")).isEqualTo("newvalue");

      // Test IFEQ with GET - value doesn't match, should not set but still return old value
      redis.set("set-ifeq-get2", "actualvalue");
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifeq-get2").add("newvalue").add("IFEQ").add("wrongvalue").add("GET");
      result = redis.dispatch(new SimpleCommand("SET"), new ValueOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo("actualvalue");
      assertThat(redis.get("set-ifeq-get2")).isEqualTo("actualvalue");
   }

   // ======== DIGEST additional tests ========

   @Test
   public void testDigestEmptyString() {
      RedisCommands<String, String> redis = redisConnection.sync();
      redis.set("digest-empty", "");
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8).addKey("digest-empty");
      String result = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), args);
      assertThat(result).isNotNull().hasSize(16).matches("[0-9a-f]{16}");
   }

   @Test
   public void testDigestVeryLongString() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String longStr = "Lorem ipsum dolor sit amet. ".repeat(1000);
      redis.set("digest-long", longStr);
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8).addKey("digest-long");
      String result = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), args);
      assertThat(result).isNotNull().hasSize(16).matches("[0-9a-f]{16}");
   }

   @Test
   public void testDigestConsistencyAcrossSetOperations() {
      RedisCommands<String, String> redis = redisConnection.sync();
      redis.set("digest-cons", "original");
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8).addKey("digest-cons");
      String digest1 = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), args);

      redis.set("digest-cons", "changed");
      args = new CommandArgs<>(StringCodec.UTF8).addKey("digest-cons");
      String digest2 = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), args);
      assertThat(digest1).isNotEqualTo(digest2);

      redis.set("digest-cons", "original");
      args = new CommandArgs<>(StringCodec.UTF8).addKey("digest-cons");
      String digest3 = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), args);
      assertThat(digest1).isEqualTo(digest3);
   }

   @Test
   public void testDigestAlways16HexChars() {
      RedisCommands<String, String> redis = redisConnection.sync();
      // Verify the digest always returns exactly 16 hex characters (including leading zeros)
      for (int i = 0; i < 100; i++) {
         redis.set("digest-lz", "test-value-" + i);
         CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8).addKey("digest-lz");
         String result = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), args);
         assertThat(result).hasSize(16).matches("[0-9a-f]{16}");
      }
   }

   // ======== DELEX additional tests ========

   @Test
   public void testDelexNonExistingKeyWithConditions() {
      RedisCommands<String, String> redis = redisConnection.sync();
      redis.del("delex-nokey");

      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("delex-nokey").add("IFEQ").add("hello");
      assertThat(redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args)).isEqualTo(0L);

      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("delex-nokey").add("IFNE").add("hello");
      assertThat(redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args)).isEqualTo(0L);

      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("delex-nokey").add("IFDEQ").add("0000000000000000");
      assertThat(redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args)).isEqualTo(0L);

      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("delex-nokey").add("IFDNE").add("0000000000000000");
      assertThat(redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args)).isEqualTo(0L);
   }

   @Test
   public void testDelexEmptyStringIfeq() {
      RedisCommands<String, String> redis = redisConnection.sync();

      redis.set("delex-empty", "");
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("delex-empty").add("IFEQ").add("");
      assertThat(redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args)).isEqualTo(1L);
      assertThat(redis.exists("delex-empty")).isEqualTo(0);

      redis.set("delex-empty2", "");
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("delex-empty2").add("IFEQ").add("notempty");
      assertThat(redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args)).isEqualTo(0L);
      assertThat(redis.exists("delex-empty2")).isEqualTo(1);
   }

   @Test
   public void testDelexDigestConsistencySameContent() {
      RedisCommands<String, String> redis = redisConnection.sync();

      redis.set("delex-dc1", "identical");
      redis.set("delex-dc2", "identical");

      CommandArgs<String, String> digestArgs = new CommandArgs<>(StringCodec.UTF8).addKey("delex-dc1");
      String digest1 = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), digestArgs);
      digestArgs = new CommandArgs<>(StringCodec.UTF8).addKey("delex-dc2");
      String digest2 = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), digestArgs);
      assertThat(digest1).isEqualTo(digest2);

      // Cross-key: use digest of key2 to delete key1 and vice versa
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("delex-dc1").add("IFDEQ").add(digest2);
      assertThat(redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args)).isEqualTo(1L);

      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("delex-dc2").add("IFDEQ").add(digest1);
      assertThat(redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args)).isEqualTo(1L);
   }

   @Test
   public void testDelexDigestDifferentContent() {
      RedisCommands<String, String> redis = redisConnection.sync();

      redis.set("delex-dd1", "value1");
      redis.set("delex-dd2", "value2");

      CommandArgs<String, String> digestArgs = new CommandArgs<>(StringCodec.UTF8).addKey("delex-dd1");
      String digest1 = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), digestArgs);
      digestArgs = new CommandArgs<>(StringCodec.UTF8).addKey("delex-dd2");
      String digest2 = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), digestArgs);
      assertThat(digest1).isNotEqualTo(digest2);

      // Wrong digest should not delete
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("delex-dd1").add("IFDEQ").add(digest2);
      assertThat(redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args)).isEqualTo(0L);
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("delex-dd2").add("IFDEQ").add(digest1);
      assertThat(redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args)).isEqualTo(0L);

      // Correct digest should delete
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("delex-dd1").add("IFDEQ").add(digest1);
      assertThat(redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args)).isEqualTo(1L);
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("delex-dd2").add("IFDEQ").add(digest2);
      assertThat(redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args)).isEqualTo(1L);
   }

   // ======== SET + GET combination tests ========

   @Test
   public void testSetIfeqWithGetKeyMissing() {
      RedisCommands<String, String> redis = redisConnection.sync();
      redis.del("set-ifeq-get-miss");

      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifeq-get-miss").add("newvalue").add("IFEQ").add("hello").add("GET");
      String result = redis.dispatch(new SimpleCommand("SET"), new ValueOutput<>(StringCodec.UTF8), args);
      assertThat(result).isNull();
      assertThat(redis.exists("set-ifeq-get-miss")).isEqualTo(0);
   }

   @Test
   public void testSetIfneWithGet() {
      RedisCommands<String, String> redis = redisConnection.sync();

      // IFNE + GET - value doesn't match, should set, return old value
      redis.set("set-ifne-get1", "hello");
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifne-get1").add("world").add("IFNE").add("different").add("GET");
      String result = redis.dispatch(new SimpleCommand("SET"), new ValueOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo("hello");
      assertThat(redis.get("set-ifne-get1")).isEqualTo("world");

      // IFNE + GET - value matches, should not set, return old value
      redis.set("set-ifne-get2", "hello");
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifne-get2").add("world").add("IFNE").add("hello").add("GET");
      result = redis.dispatch(new SimpleCommand("SET"), new ValueOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo("hello");
      assertThat(redis.get("set-ifne-get2")).isEqualTo("hello");

      // IFNE + GET - key doesn't exist, should create, return nil
      redis.del("set-ifne-get3");
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifne-get3").add("world").add("IFNE").add("hello").add("GET");
      result = redis.dispatch(new SimpleCommand("SET"), new ValueOutput<>(StringCodec.UTF8), args);
      assertThat(result).isNull();
      assertThat(redis.get("set-ifne-get3")).isEqualTo("world");
   }

   @Test
   public void testSetIfdeqWithGet() {
      RedisCommands<String, String> redis = redisConnection.sync();

      // IFDEQ + GET - digest matches, should set, return old value
      redis.set("set-ifdeq-get1", "hello");
      CommandArgs<String, String> digestArgs = new CommandArgs<>(StringCodec.UTF8).addKey("set-ifdeq-get1");
      String digest = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), digestArgs);

      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifdeq-get1").add("world").add("IFDEQ").add(digest).add("GET");
      String result = redis.dispatch(new SimpleCommand("SET"), new ValueOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo("hello");
      assertThat(redis.get("set-ifdeq-get1")).isEqualTo("world");

      // IFDEQ + GET - digest doesn't match, should not set, return old value
      redis.set("set-ifdeq-get2", "hello");
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifdeq-get2").add("world").add("IFDEQ").add("0000000000000000").add("GET");
      result = redis.dispatch(new SimpleCommand("SET"), new ValueOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo("hello");
      assertThat(redis.get("set-ifdeq-get2")).isEqualTo("hello");

      // IFDEQ + GET - key doesn't exist, should not create, return nil
      redis.del("set-ifdeq-get3");
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifdeq-get3").add("world").add("IFDEQ").add(digest).add("GET");
      result = redis.dispatch(new SimpleCommand("SET"), new ValueOutput<>(StringCodec.UTF8), args);
      assertThat(result).isNull();
      assertThat(redis.exists("set-ifdeq-get3")).isEqualTo(0);
   }

   @Test
   public void testSetIfdneWithGet() {
      RedisCommands<String, String> redis = redisConnection.sync();

      // IFDNE + GET - digest doesn't match, should set, return old value
      redis.set("set-ifdne-get1", "hello");
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifdne-get1").add("world").add("IFDNE").add("0000000000000000").add("GET");
      String result = redis.dispatch(new SimpleCommand("SET"), new ValueOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo("hello");
      assertThat(redis.get("set-ifdne-get1")).isEqualTo("world");

      // IFDNE + GET - digest matches, should not set, return old value
      redis.set("set-ifdne-get2", "hello");
      CommandArgs<String, String> digestArgs = new CommandArgs<>(StringCodec.UTF8).addKey("set-ifdne-get2");
      String digest = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), digestArgs);
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifdne-get2").add("world").add("IFDNE").add(digest).add("GET");
      result = redis.dispatch(new SimpleCommand("SET"), new ValueOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo("hello");
      assertThat(redis.get("set-ifdne-get2")).isEqualTo("hello");

      // IFDNE + GET - key doesn't exist, should create, return nil
      redis.del("set-ifdne-get3");
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifdne-get3").add("world").add("IFDNE").add("0000000000000000").add("GET");
      result = redis.dispatch(new SimpleCommand("SET"), new ValueOutput<>(StringCodec.UTF8), args);
      assertThat(result).isNull();
      assertThat(redis.get("set-ifdne-get3")).isEqualTo("world");
   }

   // ======== SET + expiration tests ========

   @Test
   public void testSetIfeqWithExpiration() {
      RedisCommands<String, String> redis = redisConnection.sync();

      redis.set("set-ifeq-ex", "hello");
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifeq-ex").add("world").add("IFEQ").add("hello").add("EX").add("10");
      String result = redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo("OK");
      assertThat(redis.get("set-ifeq-ex")).isEqualTo("world");
      assertThat(redis.ttl("set-ifeq-ex")).isEqualTo(10);
   }

   @Test
   public void testSetIfneWithExpiration() {
      RedisCommands<String, String> redis = redisConnection.sync();

      redis.set("set-ifne-ex", "hello");
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifne-ex").add("world").add("IFNE").add("different").add("EX").add("10");
      String result = redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo("OK");
      assertThat(redis.get("set-ifne-ex")).isEqualTo("world");
      assertThat(redis.ttl("set-ifne-ex")).isEqualTo(10);
   }

   @Test
   public void testSetIfdeqWithExpiration() {
      RedisCommands<String, String> redis = redisConnection.sync();

      redis.set("set-ifdeq-ex", "hello");
      CommandArgs<String, String> digestArgs = new CommandArgs<>(StringCodec.UTF8).addKey("set-ifdeq-ex");
      String digest = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), digestArgs);

      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifdeq-ex").add("world").add("IFDEQ").add(digest).add("EX").add("10");
      String result = redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo("OK");
      assertThat(redis.get("set-ifdeq-ex")).isEqualTo("world");
      assertThat(redis.ttl("set-ifdeq-ex")).isEqualTo(10);
   }

   @Test
   public void testSetIfdneWithExpiration() {
      RedisCommands<String, String> redis = redisConnection.sync();

      redis.set("set-ifdne-ex", "hello");
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifdne-ex").add("world").add("IFDNE").add("0000000000000000").add("EX").add("10");
      String result = redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo("OK");
      assertThat(redis.get("set-ifdne-ex")).isEqualTo("world");
      assertThat(redis.ttl("set-ifdne-ex")).isEqualTo(10);
   }

   // ======== SET edge case tests ========

   @Test
   public void testSetIfeqEmptyString() {
      RedisCommands<String, String> redis = redisConnection.sync();

      redis.set("set-ifeq-empty", "");
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifeq-empty").add("world").add("IFEQ").add("");
      String result = redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo("OK");
      assertThat(redis.get("set-ifeq-empty")).isEqualTo("world");
   }

   @Test
   public void testSetIfneEmptyString() {
      RedisCommands<String, String> redis = redisConnection.sync();

      redis.set("set-ifne-empty", "");
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-ifne-empty").add("world").add("IFNE").add("");
      String result = redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args);
      assertThat(result).isNull();
      assertThat(redis.get("set-ifne-empty")).isEqualTo("");
   }

   @Test
   public void testSetConditionCaseInsensitive() {
      RedisCommands<String, String> redis = redisConnection.sync();

      redis.set("set-case", "hello");
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-case").add("world1").add("ifeq").add("hello");
      String result = redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo("OK");
      assertThat(redis.get("set-case")).isEqualTo("world1");
   }

   @Test
   public void testSetDigestUppercaseHex() {
      RedisCommands<String, String> redis = redisConnection.sync();

      // IFDEQ should accept uppercase hex digest
      redis.set("set-upper", "hello");
      CommandArgs<String, String> digestArgs = new CommandArgs<>(StringCodec.UTF8).addKey("set-upper");
      String digest = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), digestArgs);
      String upperDigest = digest.toUpperCase();

      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-upper").add("world").add("IFDEQ").add(upperDigest);
      String result = redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args);
      assertThat(result).isEqualTo("OK");
      assertThat(redis.get("set-upper")).isEqualTo("world");

      // IFDNE with matching uppercase digest should NOT set
      redis.set("set-upper2", "hello");
      digestArgs = new CommandArgs<>(StringCodec.UTF8).addKey("set-upper2");
      digest = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), digestArgs);
      upperDigest = digest.toUpperCase();

      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-upper2").add("world").add("IFDNE").add(upperDigest);
      result = redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args);
      assertThat(result).isNull();
      assertThat(redis.get("set-upper2")).isEqualTo("hello");
   }

   @Test
   public void testSetDigestConsistencyCrossKey() {
      RedisCommands<String, String> redis = redisConnection.sync();

      redis.set("set-dc1", "identical");
      redis.set("set-dc2", "identical");

      CommandArgs<String, String> digestArgs = new CommandArgs<>(StringCodec.UTF8).addKey("set-dc1");
      String digest1 = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), digestArgs);
      digestArgs = new CommandArgs<>(StringCodec.UTF8).addKey("set-dc2");
      String digest2 = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), digestArgs);
      assertThat(digest1).isEqualTo(digest2);

      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-dc1").add("new1").add("IFDEQ").add(digest1);
      assertThat(redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args)).isEqualTo("OK");
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-dc2").add("new2").add("IFDEQ").add(digest2);
      assertThat(redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args)).isEqualTo("OK");

      assertThat(redis.get("set-dc1")).isEqualTo("new1");
      assertThat(redis.get("set-dc2")).isEqualTo("new2");
   }

   @Test
   public void testSetDigestDifferentContent() {
      RedisCommands<String, String> redis = redisConnection.sync();

      redis.set("set-dd1", "value1");
      redis.set("set-dd2", "value2");

      CommandArgs<String, String> digestArgs = new CommandArgs<>(StringCodec.UTF8).addKey("set-dd1");
      String digest1 = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), digestArgs);
      digestArgs = new CommandArgs<>(StringCodec.UTF8).addKey("set-dd2");
      String digest2 = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), digestArgs);
      assertThat(digest1).isNotEqualTo(digest2);

      // Wrong digest should not set
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-dd1").add("new1").add("IFDEQ").add(digest2);
      assertThat(redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args)).isNull();
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-dd2").add("new2").add("IFDEQ").add(digest1);
      assertThat(redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args)).isNull();
      assertThat(redis.get("set-dd1")).isEqualTo("value1");
      assertThat(redis.get("set-dd2")).isEqualTo("value2");

      // Correct digest should set
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-dd1").add("new1").add("IFDEQ").add(digest1);
      assertThat(redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args)).isEqualTo("OK");
      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("set-dd2").add("new2").add("IFDEQ").add(digest2);
      assertThat(redis.dispatch(new SimpleCommand("SET"), new io.lettuce.core.output.StatusOutput<>(StringCodec.UTF8), args)).isEqualTo("OK");
      assertThat(redis.get("set-dd1")).isEqualTo("new1");
      assertThat(redis.get("set-dd2")).isEqualTo("new2");
   }

   @Test
   public void testDelexUppercaseHex() {
      RedisCommands<String, String> redis = redisConnection.sync();

      redis.set("delex-upper", "hello");
      CommandArgs<String, String> digestArgs = new CommandArgs<>(StringCodec.UTF8).addKey("delex-upper");
      String digest = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), digestArgs);
      String upperDigest = digest.toUpperCase();

      // IFDEQ with uppercase hex should match
      CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("delex-upper").add("IFDEQ").add(upperDigest);
      assertThat(redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args)).isEqualTo(1L);
      assertThat(redis.exists("delex-upper")).isEqualTo(0);

      // IFDNE with uppercase matching digest should NOT delete
      redis.set("delex-upper2", "hello");
      digestArgs = new CommandArgs<>(StringCodec.UTF8).addKey("delex-upper2");
      digest = redis.dispatch(new SimpleCommand("DIGEST"), new ValueOutput<>(StringCodec.UTF8), digestArgs);
      upperDigest = digest.toUpperCase();

      args = new CommandArgs<>(StringCodec.UTF8)
            .addKey("delex-upper2").add("IFDNE").add(upperDigest);
      assertThat(redis.dispatch(new SimpleCommand("DELEX"), new io.lettuce.core.output.IntegerOutput<>(StringCodec.UTF8), args)).isEqualTo(0L);
      assertThat(redis.exists("delex-upper2")).isEqualTo(1);
   }

   @Test
   public void testCopyNotPresent() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String nonPresentKey = "missingKey";
      String newKey = "newKey";
      Boolean returnValue = redis.copy(nonPresentKey, newKey);
      assertThat(returnValue.booleanValue()).isFalse();
   }

   @Test
   public void testCopy() {
      RedisCommands<String, String> redis = redisConnection.sync();
      //Prepare data
      String key = "key";
      String value = "value";
      String newKey = "newKey";
      redis.set(key, value);

      Boolean returnValue = redis.copy(key, newKey);
      assertThat(returnValue.booleanValue()).isTrue();
      assertThat(redis.get(newKey)).isEqualTo(value);
      assertThat(redis.expiretime(newKey)).isEqualTo(-1);
   }

   @Test
   public void testCopyWithExpiration() {
      RedisCommands<String, String> redis = redisConnection.sync();
      //Prepare data
      String key = "key";
      String value = "value";
      String nonExistingKey = "existingKey";
      SetArgs args = new SetArgs().ex(5000);
      redis.set(key, value, args);

      Boolean returnValue = redis.copy(key, nonExistingKey);

      assertThat(returnValue.booleanValue()).isTrue();
      assertThat(redis.get(nonExistingKey)).isEqualTo(value);
      assertThat(redis.expiretime(nonExistingKey)).isGreaterThan(0);
   }

   @Test
   public void testCopyToExistingKey() {
      RedisCommands<String, String> redis = redisConnection.sync();

      //Prepare data
      String key = "key";
      String value = "value";
      String existingKey = "existingKey";
      String existingValue = "existingValue";
      redis.set(key, value);
      redis.set(existingKey, existingValue);

      Boolean returnValue = redis.copy(key, existingKey);
      assertThat(returnValue.booleanValue()).isFalse();
      assertThat(redis.get(existingKey)).isEqualTo(existingValue);
   }

   @Test
   public void testCopyWithReplaceToNonExistingKey() {
      RedisCommands<String, String> redis = redisConnection.sync();
      //Prepare data
      String key = "key";
      String value = "value";
      String nonExistingKey = "existingKey";
      redis.set(key, value);

      var copyArgs = new CopyArgs().replace(true);
      Boolean returnValue = redis.copy(key, nonExistingKey, copyArgs);

      assertThat(returnValue.booleanValue()).isTrue();
      assertThat(redis.get(nonExistingKey)).isEqualTo(value);
   }

   @Test
   public void testCopyToExistingKeyWithExpirationAndReplace() {
      RedisCommands<String, String> redis = redisConnection.sync();

      //Prepare data
      String key = "key";
      String value = "value";
      String existingKey = "existingKey";
      String existingValue = "existingValue";
      SetArgs args = new SetArgs().ex(5000);
      redis.set(key, value, args);
      redis.set(existingKey, existingValue);
      //Check that no expiration is set
      assertThat(redis.expiretime(existingKey)).isEqualTo(-1);

      var copyArgs = new CopyArgs().replace(true);
      Boolean returnValue = redis.copy(key, existingKey, copyArgs);
      assertThat(returnValue.booleanValue()).isTrue();
      assertThat(redis.get(existingKey)).isEqualTo(value);
      assertThat(redis.expiretime(existingKey)).isGreaterThan(0);
   }

   @Test
   public void testCopyToExistingKeyWithReplace() {
      RedisCommands<String, String> redis = redisConnection.sync();
      //Prepare data
      String key = "key";
      String value = "value";
      String existingKey = "existingKey";
      String existingValue = "existingValue";
      redis.set(key, value);
      redis.set(existingKey, existingValue);

      CopyArgs copyArgs = new CopyArgs();
      copyArgs.replace(true);
      Boolean returnValue = redis.copy(key, existingKey, copyArgs);

      assertThat(returnValue.booleanValue()).isTrue();
      assertThat(redis.get(existingKey)).isEqualTo(value);
   }

   @Test
   public void testCopyToExistingKeyWithoutReplace() {
      RedisCommands<String, String> redis = redisConnection.sync();
      //Prepare data
      String key = "key";
      String value = "value";
      String existingKey = "existingKey";
      String existingValue = "existingValue";
      redis.set(key, value);
      redis.set(existingKey, existingValue);

      Boolean returnValue = redis.copy(key, existingKey);

      assertThat(returnValue.booleanValue()).isFalse();
      assertThat(redis.get(existingKey)).isEqualTo(existingValue);
   }

   @Test
   public void testCopyToNewDB() {
      RedisCommands<String, String> redis = redisConnection.sync();
      ConfigurationBuilder builder = defaultRespConfiguration();
      amendConfiguration(builder);

      //Creating the new DB
      if (isAuthorizationEnabled()) {
         Security.doAs(ADMIN, () -> {
            manager(0).createCache("1", builder.build());
         });
      } else {
         manager(0).createCache("1", builder.build());
      }
      //Prepare data
      String key = "key";
      String value = "value";
      String newKey = "newKey";
      redis.set(key, value);

      var copyArgs = new CopyArgs().destinationDb(1);
      Boolean returnValue = redis.copy(key, newKey, copyArgs);
      assertThat(returnValue.booleanValue()).isTrue();
      assertThat(redis.get(newKey)).isEqualTo(null);

      //switching DB
      redis.select(1);
      assertThat(redis.get(newKey)).isEqualTo(value);
      redis.select(0);
   }

   @Test
   public void testCopyToNewDBWithReplace() {
      RedisCommands<String, String> redis = redisConnection.sync();
      ConfigurationBuilder builder = defaultRespConfiguration();
      amendConfiguration(builder);

      //Prepare data
      String key = "key";
      String value = "value";
      String existingKey = "newKey";
      String existingValue = "newValue";
      redis.set(key, value);
      //Adding data to other db and switching back
      redis.select(1);
      redis.set(existingKey, existingValue);
      redis.select(0);

      var copyArgs = new CopyArgs().destinationDb(1).replace(true);
      Boolean returnValue = redis.copy(key, existingKey, copyArgs);
      assertThat(returnValue.booleanValue()).isTrue();
      assertThat(redis.get(existingKey)).isEqualTo(null);

      //switching DB
      redis.select(1);
      assertThat(redis.get(existingKey)).isEqualTo(value);
      redis.select(0);
   }

   @Test
   public void testCopyToNonExistentDB() {
      RedisCommands<String, String> redis = redisConnection.sync();
      //Prepare data
      String key = "key";
      String value = "value";
      String newKey = "newKey";
      redis.set(key, value);

      var copyArgs = new CopyArgs().destinationDb(5);
      Exceptions.expectException(RedisCommandExecutionException.class, "ERR DB index is out of range",
            () -> redis.copy(key, newKey, copyArgs));
   }

   @Test
   public void testCopyDataIndependence() {
      RedisCommands<String, String> redis = redisConnection.sync();
      redis.set("copy-ind-src", "original");

      assertThat(redis.copy("copy-ind-src", "copy-ind-dst")).isTrue();

      // Modifying original does not affect copy
      redis.set("copy-ind-src", "modified");
      assertThat(redis.get("copy-ind-dst")).isEqualTo("original");

      // Modifying copy does not affect original
      redis.set("copy-ind-dst", "changed");
      assertThat(redis.get("copy-ind-src")).isEqualTo("modified");

      // Deleting original does not affect copy
      redis.del("copy-ind-src");
      assertThat(redis.get("copy-ind-dst")).isEqualTo("changed");
   }

   @Test
   public void testCopySameKey() {
      RedisCommands<String, String> redis = redisConnection.sync();
      redis.set("copy-same", "value");

      assertThat(redis.copy("copy-same", "copy-same")).isFalse();
      assertThat(redis.get("copy-same")).isEqualTo("value");
   }

   @Test
   public void testCopyStringToExistingHashWithoutReplace() {
      RedisCommands<String, String> redis = redisConnection.sync();
      redis.set("copy-cross-str-src", "value");
      redis.hset("copy-cross-str-dst", Map.of("f1", "v1"));

      assertThat(redis.copy("copy-cross-str-src", "copy-cross-str-dst")).isFalse();
      assertThat(redis.hgetall("copy-cross-str-dst")).containsEntry("f1", "v1");
   }

   @Test
   public void testCopyStringToExistingHashWithReplace() {
      RedisCommands<String, String> redis = redisConnection.sync();
      redis.set("copy-cross-str-r-src", "value");
      redis.hset("copy-cross-str-r-dst", Map.of("f1", "v1"));

      var copyArgs = new CopyArgs().replace(true);
      assertThat(redis.copy("copy-cross-str-r-src", "copy-cross-str-r-dst", copyArgs)).isTrue();
      assertThat(redis.get("copy-cross-str-r-dst")).isEqualTo("value");
   }

   /**
    * Writes a new value for a key right before the next conditional remove runs, simulating a concurrent write that
    * lands between the read and the remove of a read/evaluate/remove sequence.
    */
   static class ReplaceBeforeConditionalRemove extends DDAsyncInterceptor {
      private final AdvancedCache<Object, Object> octetCache;
      private final AtomicReference<byte[][]> pending = new AtomicReference<>();
      private volatile boolean fired;

      ReplaceBeforeConditionalRemove(AdvancedCache<Object, Object> octetCache) {
         this.octetCache = octetCache;
      }

      void replaceOnce(String key, String value) {
         fired = false;
         pending.set(new byte[][]{key.getBytes(StandardCharsets.UTF_8), value.getBytes(StandardCharsets.UTF_8)});
      }

      boolean fired() {
         return fired;
      }

      @Override
      public Object visitRemoveCommand(InvocationContext ctx, RemoveCommand command) throws Throwable {
         byte[][] replacement = command.isConditional() ? pending.getAndSet(null) : null;
         if (replacement == null) {
            return invokeNext(ctx, command);
         }
         fired = true;
         CompletionStage<Object> put = Security.doAs(ADMIN, () -> octetCache.putAsync(replacement[0], replacement[1]));
         return asyncInvokeNext(ctx, command, put);
      }
   }

   private record SimpleCommand(String name) implements ProtocolKeyword {
      @Override
      public byte[] getBytes() {
         return name.getBytes(StandardCharsets.UTF_8);
      }
   }

   @Test
   public void testSetAndGetEmptyItem() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "empty-item";
      redis.set(key, "");
      assertThat(redis.get(key)).isEqualTo("");
      assertThat(redis.strlen(key)).isEqualTo(0);
   }

   @Test
   public void testSetNxOption() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "set-nx";

      // NX on non-existing key should succeed
      assertThat(redis.set(key, "value", new SetArgs().nx())).isEqualTo("OK");
      assertThat(redis.get(key)).isEqualTo("value");

      // NX on existing key should fail
      assertThat(redis.set(key, "new-value", new SetArgs().nx())).isNull();
      assertThat(redis.get(key)).isEqualTo("value");
   }

   @Test
   public void testSetGetOption() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "set-get";

      // SET with GET on non-existing key returns nil
      assertThat(redis.setGet(key, "value")).isNull();

      // SET with GET on existing key returns old value
      assertThat(redis.setGet(key, "new-value")).isEqualTo("value");
      assertThat(redis.get(key)).isEqualTo("new-value");
   }

   @Test
   public void testSetGetWithXX() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "set-get-xx";

      // SET GET XX on non-existing key returns nil and doesn't set
      assertThat(redis.setGet(key, "value", new SetArgs().xx())).isNull();
      assertThat(redis.get(key)).isNull();

      // Create the key, then SET GET XX should return old value
      redis.set(key, "first");
      assertThat(redis.setGet(key, "second", new SetArgs().xx())).isEqualTo("first");
      assertThat(redis.get(key)).isEqualTo("second");
   }

   @Test
   public void testSetGetWithNX() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "set-get-nx";

      // SET GET NX on non-existing key should set and return nil
      assertThat(redis.setGet(key, "value", new SetArgs().nx())).isNull();
      assertThat(redis.get(key)).isEqualTo("value");

      // SET GET NX on existing key should not set and return old value
      assertThat(redis.setGet(key, "new-value", new SetArgs().nx())).isEqualTo("value");
      assertThat(redis.get(key)).isEqualTo("value");
   }

   @Test
   public void testSetGetWrongType() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "set-get-wrongtype";
      redis.lpush(key, "listvalue");

      assertThatThrownBy(() -> redis.setGet(key, "value"))
            .isInstanceOf(RedisCommandExecutionException.class)
            .hasMessageContaining("WRONGTYPE");
   }

   @Test
   public void testSetWithPX() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "set-px";
      redis.set(key, "value", new SetArgs().px(500));
      assertThat(redis.get(key)).isEqualTo("value");
      ((ControlledTimeService) this.timeService).advance(1000);
      assertThat(redis.get(key)).isNull();
   }

   @Test
   public void testSetWithEXAT() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "set-exat";
      // Set with EXAT = current time + 2 seconds
      long exat = this.timeService.wallClockTime() / 1000 + 2;
      redis.set(key, "value", new SetArgs().exAt(exat));
      assertThat(redis.get(key)).isEqualTo("value");
      ((ControlledTimeService) this.timeService).advance(3000);
      assertThat(redis.get(key)).isNull();
   }

   @Test
   public void testSetWithPXAT() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "set-pxat";
      // Set with PXAT = current time + 2000 milliseconds
      long pxat = this.timeService.wallClockTime() + 2000;
      redis.set(key, "value", new SetArgs().pxAt(pxat));
      assertThat(redis.get(key)).isEqualTo("value");
      ((ControlledTimeService) this.timeService).advance(3000);
      assertThat(redis.get(key)).isNull();
   }

   @Test
   public void testGetexWithEXAT() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "getex-exat";
      redis.set(key, "value");
      long exat = this.timeService.wallClockTime() / 1000 + 2;
      redis.getex(key, GetExArgs.Builder.exAt(exat));
      assertThat(redis.get(key)).isEqualTo("value");
      ((ControlledTimeService) this.timeService).advance(3000);
      assertThat(redis.get(key)).isNull();
   }

   @Test
   public void testGetexWithPXAT() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "getex-pxat";
      redis.set(key, "value");
      long pxat = this.timeService.wallClockTime() + 2000;
      redis.getex(key, GetExArgs.Builder.pxAt(pxat));
      assertThat(redis.get(key)).isEqualTo("value");
      ((ControlledTimeService) this.timeService).advance(3000);
      assertThat(redis.get(key)).isNull();
   }

   @Test
   public void testGetexNoOption() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "getex-nooption";
      redis.set(key, "value");

      // GETEX with no option should return value without modifying TTL
      assertThat(redis.getex(key, new GetExArgs())).isEqualTo("value");
      assertThat(redis.get(key)).isEqualTo("value");
   }

   @Test
   public void testSetrangeWrongType() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "setrange-wrongtype";
      redis.lpush(key, "listvalue");

      assertThatThrownBy(() -> redis.setrange(key, 0, "value"))
            .isInstanceOf(RedisCommandExecutionException.class)
            .hasMessageContaining("WRONGTYPE");
   }

   @Test
   public void testGetrangeWrongType() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "getrange-wrongtype";
      redis.lpush(key, "listvalue");

      assertThatThrownBy(() -> redis.getrange(key, 0, -1))
            .isInstanceOf(RedisCommandExecutionException.class)
            .hasMessageContaining("WRONGTYPE");
   }

   @Test
   public void testSubstr() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "substr-test";
      redis.set(key, "Hello, World!");
      // SUBSTR is equivalent to GETRANGE
      assertThat(redis.getrange(key, 0, 4)).isEqualTo("Hello");
      assertThat(redis.getrange(key, 7, 11)).isEqualTo("World");
      // Verify SUBSTR command directly via dispatch
      io.lettuce.core.protocol.ProtocolKeyword substrCmd = new io.lettuce.core.protocol.ProtocolKeyword() {
         @Override
         public byte[] getBytes() {
            return "SUBSTR".getBytes();
         }

         @Override
         public String name() {
            return "SUBSTR";
         }
      };
      String result = redis.dispatch(substrCmd,
            new io.lettuce.core.output.StatusOutput<>(io.lettuce.core.codec.StringCodec.UTF8),
            new io.lettuce.core.protocol.CommandArgs<>(io.lettuce.core.codec.StringCodec.UTF8)
                  .addKey(key).add(0).add(4));
      assertThat(result).isEqualTo("Hello");
   }

   @Test
   public void testStrlenIntegerEncoded() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "strlen-integer";
      redis.set(key, "12345");
      assertThat(redis.strlen(key)).isEqualTo(5);
      redis.set(key, "-1");
      assertThat(redis.strlen(key)).isEqualTo(2);
   }

   @Test
   public void testSetnxAgainstExpiredKey() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "setnx-expired";

      // Set with TTL
      redis.setex(key, 1, "old-value");
      assertThat(redis.get(key)).isEqualTo("old-value");

      // Wait for expiration
      ((ControlledTimeService) this.timeService).advance(2000);
      assertThat(redis.get(key)).isNull();

      // SETNX on expired key should succeed
      assertThat(redis.setnx(key, "new-value")).isTrue();
      assertThat(redis.get(key)).isEqualTo("new-value");
   }

   @Test
   public void testSetnxAgainstNotExpiredVolatileKey() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "setnx-volatile";

      redis.setex(key, 100, "old-value");
      assertThat(redis.setnx(key, "new-value")).isFalse();
      assertThat(redis.get(key)).isEqualTo("old-value");
   }

   @Test
   public void testMsetBaseCase() {
      RedisCommands<String, String> redis = redisConnection.sync();
      Map<String, String> values = new HashMap<>();
      values.put("mset-k1", "v1");
      values.put("mset-k2", "v2");
      values.put("mset-k3", "v3");
      assertThat(redis.mset(values)).isEqualTo("OK");

      assertThat(redis.get("mset-k1")).isEqualTo("v1");
      assertThat(redis.get("mset-k2")).isEqualTo("v2");
      assertThat(redis.get("mset-k3")).isEqualTo("v3");
   }

   @Test
   public void testMsetSameKeyTwice() {
      RedisCommands<String, String> redis = redisConnection.sync();
      // When same key appears twice, last value wins
      redis.dispatch(io.lettuce.core.protocol.CommandType.MSET,
            new io.lettuce.core.output.StatusOutput<>(io.lettuce.core.codec.StringCodec.UTF8),
            new io.lettuce.core.protocol.CommandArgs<>(io.lettuce.core.codec.StringCodec.UTF8)
                  .addKey("mset-dup").addValue("first")
                  .addKey("mset-dup").addValue("second"));
      assertThat(redis.get("mset-dup")).isEqualTo("second");
   }

   @Test
   public void testMsetOverwritesExisting() {
      RedisCommands<String, String> redis = redisConnection.sync();
      redis.set("mset-ow", "old");
      Map<String, String> values = new HashMap<>();
      values.put("mset-ow", "new");
      redis.mset(values);
      assertThat(redis.get("mset-ow")).isEqualTo("new");
   }

   @Test
   public void testMgetNonExistingKey() {
      RedisCommands<String, String> redis = redisConnection.sync();
      redis.set("mget-k1", "v1");
      List<KeyValue<String, String>> results = redis.mget("mget-k1", "mget-nonexist", "mget-k1");
      assertThat(results).hasSize(3);
      assertThat(results.get(0).getValue()).isEqualTo("v1");
      assertThat(results.get(1).hasValue()).isFalse();
      assertThat(results.get(2).getValue()).isEqualTo("v1");
   }

   @Test
   public void testMgetAgainstNonStringKey() {
      RedisCommands<String, String> redis = redisConnection.sync();
      redis.set("mget-str", "v1");
      redis.lpush("mget-list", "item");
      // MGET returns empty for non-string keys
      List<KeyValue<String, String>> results = redis.mget("mget-str", "mget-list");
      assertThat(results).hasSize(2);
      assertThat(results.get(0).getValue()).isEqualTo("v1");
      assertThat(results.get(1).hasValue()).isFalse();
   }

   @Test
   public void testGetdelWrongType() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "getdel-wrongtype";
      assertWrongType(() -> redis.lpush(key, "list"), () -> redis.getdel(key));
   }

   @Test
   public void testSetrangeIntegerEncodedKey() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "setrange-int";
      redis.set(key, "12345");
      assertThat(redis.setrange(key, 1, "XX")).isEqualTo(5);
      assertThat(redis.get(key)).isEqualTo("1XX45");
   }

   @Test
   public void testGetrangeIntegerEncodedValue() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "getrange-int";
      redis.set(key, "12345");
      assertThat(redis.getrange(key, 0, 2)).isEqualTo("123");
      assertThat(redis.getrange(key, -3, -1)).isEqualTo("345");
   }

   @Test
   public void testSetMultipleOptionsAtOnce() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "set-multi-opts";
      // SET with NX and EX
      assertThat(redis.set(key, "value", new SetArgs().nx().ex(100))).isEqualTo("OK");
      assertThat(redis.get(key)).isEqualTo("value");
      assertThat(redis.ttl(key)).isEqualTo(100);

      // SET with XX and PX (update existing)
      assertThat(redis.set(key, "new-value", new SetArgs().xx().px(50000))).isEqualTo("OK");
      assertThat(redis.get(key)).isEqualTo("new-value");
      assertThat(redis.pttl(key)).isGreaterThan(0);
   }

   @Test
   public void testAppendCreatesKey() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "append-creates";
      // APPEND on non-existing key creates it
      assertThat(redis.append(key, "hello")).isEqualTo(5);
      assertThat(redis.get(key)).isEqualTo("hello");
   }

   @Test
   public void testAppendIntToRaw() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "append-int2raw";
      redis.set(key, "123");
      redis.append(key, "abc");
      assertThat(redis.get(key)).isEqualTo("123abc");
      assertThat(redis.strlen(key)).isEqualTo(6);
   }

   @Test
   public void testIncrOnLargeValue() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "incr-large";
      redis.set(key, "999999999999");
      assertThat(redis.incr(key)).isEqualTo(1000000000000L);
   }

   @Test
   public void testDecrOnLargeValue() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "decr-large";
      redis.set(key, "-999999999999");
      assertThat(redis.decr(key)).isEqualTo(-1000000000000L);
   }

   @Test
   public void testIncrWithSpacesInValue() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "incr-spaces";
      redis.set(key, " 10 ");
      assertThatThrownBy(() -> redis.incr(key))
            .isInstanceOf(RedisCommandExecutionException.class)
            .hasMessageContaining("value is not an integer or out of range");
   }

   @Test
   public void testStrlenWrongType() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "strlen-wrongtype";
      assertWrongType(() -> redis.lpush(key, "list"), () -> redis.strlen(key));
   }

   @Test
   public void testAppendWrongType() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "append-wrongtype";
      assertWrongType(() -> redis.lpush(key, "list"), () -> redis.append(key, "val"));
   }

   @Test
   public void testIncrWrongType() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "incr-wrongtype";
      assertWrongType(() -> redis.lpush(key, "list"), () -> redis.incr(key));
   }

   @Test
   public void testDecrWrongType() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "decr-wrongtype";
      assertWrongType(() -> redis.lpush(key, "list"), () -> redis.decr(key));
   }

   @Test
   public void testIncrbyWrongType() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "incrby-wrongtype";
      assertWrongType(() -> redis.lpush(key, "list"), () -> redis.incrby(key, 5));
   }

   @Test
   public void testDecrbyWrongType() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "decrby-wrongtype";
      assertWrongType(() -> redis.lpush(key, "list"), () -> redis.decrby(key, 5));
   }

   @Test
   public void testIncrbyFloatWrongType() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "incrbyfloat-wrongtype";
      assertWrongType(() -> redis.lpush(key, "list"), () -> redis.incrbyfloat(key, 1.5));
   }

   @Test
   public void testSetAndGetLargePayload() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "large-payload";
      // 1MB payload
      char[] chars = new char[1024 * 1024];
      Arrays.fill(chars, 'x');
      String largeValue = new String(chars);
      redis.set(key, largeValue);
      assertThat(redis.get(key)).isEqualTo(largeValue);
      assertThat(redis.strlen(key)).isEqualTo(1024 * 1024);
   }

   @Test
   public void testGetexOnExpiredKey() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "getex-expired";
      redis.setex(key, 1, "value");
      ((ControlledTimeService) this.timeService).advance(2000);
      // GETEX on expired key returns nil
      assertThat(redis.getex(key, new GetExArgs())).isNull();
   }

   @Test
   public void testSetGetWithExpiration() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "setget-expire";
      redis.set(key, "old-value");

      // SET GET with EX returns old value and sets new TTL
      assertThat(redis.setGet(key, "new-value", new SetArgs().ex(100))).isEqualTo("old-value");
      assertThat(redis.get(key)).isEqualTo("new-value");
      assertThat(redis.ttl(key)).isEqualTo(100);
   }

   @Test
   public void testIncrbyFloatScientificNotation() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "incrbyfloat-sci";
      redis.set(key, "10");
      // Redis supports scientific notation for INCRBYFLOAT
      Double result = redis.incrbyfloat(key, 1.0e2);
      assertThat(result).isEqualTo(110.0);
   }

   @Test
   public void testGetNonExistingKey() {
      RedisCommands<String, String> redis = redisConnection.sync();
      assertThat(redis.get("totally-nonexistent")).isNull();
   }

//   Commented out to remind us that this was changed in https://github.com/infinispan/infinispan/issues/17077
//   Due to performance we don't verify the value type
//   @Test
//   public void testSetWrongType() {
//      RedisCommands<String, String> redis = redisConnection.sync();
//      String key = "set-wrongtype";
//      redis.lpush(key, "item");
//      // Infinispan returns WRONGTYPE for SET on non-string keys
//      assertThatThrownBy(() -> redis.set(key, "value"))
//            .isInstanceOf(RedisCommandExecutionException.class)
//            .hasMessageContaining("WRONGTYPE");
//   }

   @Test
   public void testMsetnxWithExistentKey() {
      RedisCommands<String, String> redis = redisConnection.sync();
      redis.set("msetnx-exists", "existing");

      Map<String, String> values = new HashMap<>();
      values.put("msetnx-exists", "new");
      values.put("msetnx-new", "value");
      // MSETNX fails atomically - neither key should be set
      assertThat(redis.msetnx(values)).isFalse();
      assertThat(redis.get("msetnx-exists")).isEqualTo("existing");
      assertThat(redis.get("msetnx-new")).isNull();
   }

   @Test
   public void testDecrbyNegativeAmount() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "decrby-neg";
      redis.set(key, "10");
      // DECRBY with negative = effectively increment
      assertThat(redis.decrby(key, -5)).isEqualTo(15);
   }

   @Test
   public void testIncrbyNegativeAmount() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "incrby-neg";
      redis.set(key, "10");
      // INCRBY with negative = effectively decrement
      assertThat(redis.incrby(key, -3)).isEqualTo(7);
   }

   @Test
   public void testSetrangeEmptyValueOnNonExisting() {
      RedisCommands<String, String> redis = redisConnection.sync();
      String key = "setrange-empty-ne";
      // SETRANGE with empty value on non-existing key doesn't create it
      assertThat(redis.setrange(key, 0, "")).isEqualTo(0);
      assertThat(redis.exists(key)).isEqualTo(0);
   }

   @Test
   public void testGetrangeNonExistingKey() {
      RedisCommands<String, String> redis = redisConnection.sync();
      assertThat(redis.getrange("nonexist-getrange", 0, -1)).isEqualTo("");
   }
}
