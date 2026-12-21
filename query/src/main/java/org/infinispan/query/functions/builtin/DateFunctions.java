package org.infinispan.query.functions.builtin;

import static org.infinispan.query.functions.builtin.FunctionArgs.requireArity;
import static org.infinispan.query.functions.builtin.FunctionArgs.toLong;

import java.lang.invoke.MethodHandles;
import java.time.DayOfWeek;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoField;
import java.time.temporal.ChronoUnit;
import java.time.temporal.Temporal;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TimeZone;

import org.infinispan.query.functions.QueryFunction;
import org.infinispan.query.functions.QueryFunctionContext;
import org.infinispan.query.functions.QueryFunctionSignature;
import org.infinispan.query.objectfilter.impl.logging.Log;
import org.jboss.logging.Logger;

public final class DateFunctions {

   private static final Log log = Logger.getMessageLogger(MethodHandles.lookup(), Log.class,
         DateFunctions.class.getName());

   private static final Map<String, ChronoUnit> DATE_UNITS = Map.of(
         "SECOND", ChronoUnit.SECONDS,
         "MINUTE", ChronoUnit.MINUTES,
         "HOUR", ChronoUnit.HOURS,
         "DAY", ChronoUnit.DAYS,
         "WEEK", ChronoUnit.WEEKS,
         "MONTH", ChronoUnit.MONTHS,
         "YEAR", ChronoUnit.YEARS);

   private static final Map<String, ChronoField> EXTRACT_FIELDS = Map.of(
         "SECOND", ChronoField.SECOND_OF_MINUTE,
         "MINUTE", ChronoField.MINUTE_OF_HOUR,
         "HOUR", ChronoField.HOUR_OF_DAY,
         "DAY", ChronoField.DAY_OF_MONTH,
         "MONTH", ChronoField.MONTH_OF_YEAR,
         "YEAR", ChronoField.YEAR);

   private DateFunctions() {
   }

   public static final class AddDays implements QueryFunction {
      @QueryFunctionSignature(args = {Object.class, Number.class}, returns = Object.class, category = QueryFunctionSignature.DATE)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         return addDateAmount("addDays", args, ChronoUnit.DAYS, false);
      }
   }

   public static final class AddHours implements QueryFunction {
      @QueryFunctionSignature(args = {Object.class, Number.class}, returns = Object.class, category = QueryFunctionSignature.DATE)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         return addDateAmount("addHours", args, ChronoUnit.HOURS, false);
      }
   }

   public static final class AddMinutes implements QueryFunction {
      @QueryFunctionSignature(args = {Object.class, Number.class}, returns = Object.class, category = QueryFunctionSignature.DATE)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         return addDateAmount("addMinutes", args, ChronoUnit.MINUTES, false);
      }
   }

   public static final class AddMonths implements QueryFunction {
      @QueryFunctionSignature(args = {Object.class, Number.class}, returns = Object.class, category = QueryFunctionSignature.DATE)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         return addDateAmount("addMonths", args, ChronoUnit.MONTHS, true);
      }
   }

   public static final class AddYears implements QueryFunction {
      @QueryFunctionSignature(args = {Object.class, Number.class}, returns = Object.class, category = QueryFunctionSignature.DATE)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         return addDateAmount("addYears", args, ChronoUnit.YEARS, true);
      }
   }

   public static final class DateAdd implements QueryFunction {
      @QueryFunctionSignature(args = {Object.class, Number.class, String.class}, returns = Object.class, category = QueryFunctionSignature.DATE)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         requireArity("dateAdd", args, 3);
         Object unit = args.get(2);
         if (unit == null) {
            return null;
         }
         ChronoUnit chronoUnit = DATE_UNITS.get(unitName(unit));
         if (chronoUnit == null) {
            throw log.dateAddUnknownUnitException(String.valueOf(unit), DATE_UNITS.keySet());
         }
         return addDateAmount("dateAdd", args, chronoUnit,
               chronoUnit == ChronoUnit.MONTHS || chronoUnit == ChronoUnit.YEARS);
      }
   }

   /**
    * {@code extract(field, ts)}: one field of a date/time value as a {@code long}, the function form of
    * PostgreSQL's {@code extract(field from ts)} and {@code date_part(field, ts)}. The field is one of
    * {@code 'YEAR'}, {@code 'MONTH'}, {@code 'DAY'}, {@code 'HOUR'}, {@code 'MINUTE'} or {@code 'SECOND'}
    * (whole seconds, unlike PostgreSQL, which adds the fraction).
    */
   public static final class Extract implements QueryFunction {
      @QueryFunctionSignature(args = {String.class, Object.class}, returns = Long.class, category = QueryFunctionSignature.DATE)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         requireArity("extract", args, 2);
         Object field = args.get(0);
         Object date = args.get(1);
         if (field == null || date == null) {
            return null;
         }
         String name = unitName(field);
         ChronoField chronoField = EXTRACT_FIELDS.get(name);
         if (chronoField == null) {
            throw log.functionUnknownUnitException("extract", String.valueOf(field), EXTRACT_FIELDS.keySet());
         }
         Temporal fields = calendarFields("extract", date);
         if (!fields.isSupported(chronoField)) {
            throw log.functionUnsupportedUnitException("extract", name, date.getClass().getSimpleName());
         }
         return fields.getLong(chronoField);
      }
   }

   /**
    * {@code date_trunc(unit, ts)}: a date/time value truncated to the start of its second, minute, hour, day,
    * week (Monday, as in ISO 8601 and PostgreSQL), month, quarter or year. The result has the type of the
    * argument.
    */
   public static final class DateTrunc implements QueryFunction {
      @QueryFunctionSignature(args = {String.class, Object.class}, returns = Object.class, category = QueryFunctionSignature.DATE)
      @Override
      public Object evaluate(List<Object> args, QueryFunctionContext ctx) {
         requireArity("date_trunc", args, 2);
         Object unit = args.get(0);
         Object date = args.get(1);
         if (unit == null || date == null) {
            return null;
         }
         String name = unitName(unit);
         TruncUnit truncUnit = TruncUnit.of(name);
         if (truncUnit == null) {
            throw log.functionUnknownUnitException("date_trunc", String.valueOf(unit), TruncUnit.NAMES);
         }
         Temporal fields = calendarFields("date_trunc", date);
         if (!fields.isSupported(truncUnit.field)) {
            throw log.functionUnsupportedUnitException("date_trunc", name, date.getClass().getSimpleName());
         }
         return sameTypeAs(date, truncUnit.truncate(fields));
      }
   }

   private enum TruncUnit {
      SECOND(ChronoField.SECOND_OF_MINUTE, 1),
      MINUTE(ChronoField.MINUTE_OF_HOUR, 2),
      HOUR(ChronoField.HOUR_OF_DAY, 3),
      DAY(ChronoField.DAY_OF_MONTH, 4),
      WEEK(ChronoField.DAY_OF_WEEK, 4),
      MONTH(ChronoField.MONTH_OF_YEAR, 5),
      QUARTER(ChronoField.MONTH_OF_YEAR, 5),
      YEAR(ChronoField.YEAR, 6);

      static final List<String> NAMES = Arrays.stream(values()).map(Enum::name).toList();

      // Fields from the finest to the coarsest; a unit resets the first `resets` of them to their minimum.
      private static final ChronoField[] FINER = {
            ChronoField.NANO_OF_SECOND,
            ChronoField.SECOND_OF_MINUTE,
            ChronoField.MINUTE_OF_HOUR,
            ChronoField.HOUR_OF_DAY,
            ChronoField.DAY_OF_MONTH,
            ChronoField.MONTH_OF_YEAR,
      };

      // The field the value must have for the unit to make sense: a LocalDate has no hour to truncate to.
      final ChronoField field;
      private final int resets;

      TruncUnit(ChronoField field, int resets) {
         this.field = field;
         this.resets = resets;
      }

      static TruncUnit of(String name) {
         for (TruncUnit unit : values()) {
            if (unit.name().equals(name)) {
               return unit;
            }
         }
         return null;
      }

      Temporal truncate(Temporal value) {
         Temporal result = value;
         for (int i = 0; i < resets; i++) {
            ChronoField f = FINER[i];
            // A field the value does not have, such as the time of a LocalDate, is already at its start.
            if (result.isSupported(f)) {
               result = result.with(f, f.range().getMinimum());
            }
         }
         if (this == WEEK) {
            result = result.with(ChronoField.DAY_OF_WEEK, DayOfWeek.MONDAY.getValue());
         } else if (this == QUARTER) {
            long month = result.getLong(ChronoField.MONTH_OF_YEAR);
            result = result.with(ChronoField.MONTH_OF_YEAR, (month - 1) / 3 * 3 + 1);
         }
         return result;
      }
   }

   /**
    * A date/time argument as a value with calendar fields. {@link Instant}, {@link Date} and epoch millis carry no
    * time zone and are read in UTC, as {@code addMonths} and {@code addYears} already do. A {@link Calendar} keeps
    * its own time zone, and every other {@code java.time} type is used as it is.
    */
   private static Temporal calendarFields(String name, Object date) {
      if (date instanceof Instant instant) {
         return instant.atOffset(ZoneOffset.UTC);
      }
      if (date instanceof Temporal temporal) {
         return temporal;
      }
      if (date instanceof Date d) {
         // getTime() rather than toInstant(): java.sql.Date throws on toInstant()
         return Instant.ofEpochMilli(d.getTime()).atOffset(ZoneOffset.UTC);
      }
      if (date instanceof Calendar cal) {
         return Instant.ofEpochMilli(cal.getTimeInMillis()).atZone(cal.getTimeZone().toZoneId());
      }
      if (date instanceof Number num) {
         return Instant.ofEpochMilli(num.longValue()).atOffset(ZoneOffset.UTC);
      }
      throw log.functionDateArgException(name, date.getClass().getSimpleName());
   }

   private static Object sameTypeAs(Object date, Temporal fields) {
      if (date instanceof Instant) {
         return Instant.from(fields);
      }
      if (date instanceof Temporal) {
         // with() keeps the concrete type, so this is already a LocalDateTime, ZonedDateTime, ...
         return fields;
      }
      long millis = Instant.from(fields).toEpochMilli();
      if (date instanceof Date) {
         return new Date(millis);
      }
      if (date instanceof Calendar cal) {
         Calendar c = (Calendar) cal.clone();
         c.setTimeInMillis(millis);
         return c;
      }
      return millis;
   }

   private static String unitName(Object unit) {
      String name = String.valueOf(unit).toUpperCase(Locale.ROOT);
      return name.endsWith("S") ? name.substring(0, name.length() - 1) : name;
   }

   static Object addDateAmount(String name, List<Object> args, ChronoUnit unit, boolean monthsOrYears) {
      Object date = args.get(0);
      Object amount = args.get(1);
      if (date == null || amount == null) {
         return null;
      }
      long n = toLong(name, amount, 1);
      if (date instanceof Temporal temporal) {
         // Covers all java.time types: Instant, LocalDateTime, LocalDate, LocalTime,
         // ZonedDateTime, OffsetDateTime, OffsetTime, Year, YearMonth. plus() is
         // calendar-aware (correct for months/years) and returns the same concrete type.
         return temporal.plus(n, unit);
      }
      if (date instanceof Date d) {
         if (!monthsOrYears) {
            return new Date(d.getTime() + unit.getDuration().toMillis() * n);
         }
         Calendar c = Calendar.getInstance(TimeZone.getTimeZone("GMT"));
         c.setTime(d);
         c.add(unit == ChronoUnit.MONTHS ? Calendar.MONTH : Calendar.YEAR, (int) n);
         return c.getTime();
      }
      if (date instanceof Calendar cal) {
         Calendar c = (Calendar) cal.clone();
         c.add(toCalendarField(unit), (int) n);
         return c;
      }
      if (date instanceof Number num) {
         long millis = num.longValue();
         if (!monthsOrYears) {
            return millis + unit.getDuration().toMillis() * n;
         }
         Calendar c = Calendar.getInstance(TimeZone.getTimeZone("GMT"));
         c.setTimeInMillis(millis);
         c.add(unit == ChronoUnit.MONTHS ? Calendar.MONTH : Calendar.YEAR, (int) n);
         return c.getTimeInMillis();
      }
      throw log.functionDateArgException(name, date.getClass().getSimpleName());
   }

   private static int toCalendarField(ChronoUnit unit) {
      return switch (unit) {
         case SECONDS -> Calendar.SECOND;
         case MINUTES -> Calendar.MINUTE;
         case HOURS -> Calendar.HOUR;
         case DAYS -> Calendar.DAY_OF_MONTH;
         case WEEKS -> Calendar.WEEK_OF_YEAR;
         case MONTHS -> Calendar.MONTH;
         case YEARS -> Calendar.YEAR;
         default -> throw new IllegalArgumentException("Unsupported date unit: " + unit);
      };
   }
}
