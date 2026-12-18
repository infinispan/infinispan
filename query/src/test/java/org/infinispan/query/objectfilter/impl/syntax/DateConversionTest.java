package org.infinispan.query.objectfilter.impl.syntax;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.Map;
import java.util.TimeZone;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.infinispan.query.objectfilter.ParsingException;
import org.infinispan.query.objectfilter.impl.syntax.parser.ReflectionPropertyHelper;
import org.infinispan.query.objectfilter.impl.util.DateHelper;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("functional")
public class DateConversionTest {
   private static final ReflectionPropertyHelper PROPERTY_HELPER = new ReflectionPropertyHelper(name -> null);

   @Test
   public void dateConversions() {
      assertConversions("20130103000000000", Date.from(Instant.parse("2013-01-03T00:00:00Z")));
      assertConversions("20130215000000000", Date.from(Instant.parse("2013-02-15T00:00:00Z")));
      assertConversions("20130315000000000", Date.from(Instant.parse("2013-03-15T00:00:00Z")));
      assertConversions("20240229235958123", Date.from(Instant.parse("2024-02-29T23:59:58.123Z")));
      assertConversions("19691231235959999", new Date(-1));
   }

   @Test
   @SuppressWarnings("deprecation")
   public void legacyFormatterDoesNotAffectQueryConversions() {
      var formatter = DateHelper.JPA_DATE_FORMAT;
      var timeZone = formatter.getTimeZone();
      try {
         formatter.setTimeZone(TimeZone.getTimeZone("GMT+12"));
         assertConversions("20130103000000000", Date.from(Instant.parse("2013-01-03T00:00:00Z")));
      } finally {
         formatter.setTimeZone(timeZone);
      }
   }

   @Test
   public void invalidDate() {
      assertThrows(ParsingException.class, () -> PROPERTY_HELPER.convertToPropertyType(Date.class, "not a date"));
   }

   @Test
   public void concurrentDateConversions() throws Exception {
      String[] literals = {"20130103000000000", "20130215000000000", "20130315000000000", "20240229235958123"};
      Date[] dates = {Date.from(Instant.parse("2013-01-03T00:00:00Z")),
            Date.from(Instant.parse("2013-02-15T00:00:00Z")),
            Date.from(Instant.parse("2013-03-15T00:00:00Z")),
            Date.from(Instant.parse("2024-02-29T23:59:58.123Z"))};
      var executor = Executors.newFixedThreadPool(literals.length);
      var start = new CountDownLatch(1);
      var futures = new ArrayList<Future<?>>();
      try {
         for (int i = 0; i < literals.length; i++) {
            int index = i;
            futures.add(executor.submit(() -> {
               start.await();
               for (int iteration = 0; iteration < 1_000; iteration++) {
                  assertConversions(literals[index], dates[index]);
               }
               return null;
            }));
         }
         start.countDown();
         for (Future<?> future : futures) {
            future.get(30, TimeUnit.SECONDS);
         }
      } finally {
         executor.shutdownNow();
      }
   }

   private static void assertConversions(String literal, Date date) {
      assertEquals(date, PROPERTY_HELPER.convertToPropertyType(Date.class, literal));
      assertEquals(date, new ConstantValueExpr(literal).getConstantValueAs(Date.class, null));
      var parameter = new ConstantValueExpr(new ConstantValueExpr.ParamPlaceholder("date"));
      assertEquals(date, parameter.getConstantValueAs(Date.class, Map.of("date", literal)));
      var expression = new ConstantValueExpr(date);
      assertEquals("CONST(" + literal + ')', expression.toString());
      var query = new StringBuilder();
      expression.appendQueryString(query);
      assertEquals("'" + literal + "'", query.toString());
   }
}
