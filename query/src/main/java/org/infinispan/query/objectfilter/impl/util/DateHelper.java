package org.infinispan.query.objectfilter.impl.util;

import java.text.DateFormat;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.time.format.DateTimeFormatter;
import java.util.Date;
import java.util.Locale;
import java.util.TimeZone;

/**
 * @author anistor@redhat.com
 * @since 8.1
 */
public final class DateHelper {
   /**
    * @deprecated This mutable formatter is not thread-safe. Use {@link #parseDate(String)} and
    * {@link #formatDate(Date)} instead.
    */
   @Deprecated
   public static final DateFormat JPA_DATE_FORMAT;
   private static final DateFormat JPA_DATE_FORMAT_TEMPLATE;
   public static final DateTimeFormatter JPA_DATETIME_FORMATTER;

   static {
      JPA_DATE_FORMAT = new SimpleDateFormat("yyyyMMddHHmmssSSS");
      JPA_DATE_FORMAT.setTimeZone(TimeZone.getTimeZone("GMT"));
      // Query literals must use ASCII digits regardless of the JVM's default locale.
      JPA_DATE_FORMAT_TEMPLATE = new SimpleDateFormat("yyyyMMddHHmmssSSS", Locale.ROOT);
      JPA_DATE_FORMAT_TEMPLATE.setTimeZone(TimeZone.getTimeZone("GMT"));
      JPA_DATETIME_FORMATTER = DateTimeFormatter.ofPattern("yyyyMMddHHmmssSSS");
   }

   private DateHelper() {
   }

   public static Date parseDate(String value) throws ParseException {
      // DateFormat mutates its calendar and number format even when parsing or formatting.
      return ((DateFormat) JPA_DATE_FORMAT_TEMPLATE.clone()).parse(value);
   }

   public static String formatDate(Date value) {
      return ((DateFormat) JPA_DATE_FORMAT_TEMPLATE.clone()).format(value);
   }
}
