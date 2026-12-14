package net.snowflake.client.internal.core.arrow.converters;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import net.snowflake.client.api.resultset.SnowflakeType;
import net.snowflake.client.internal.core.arrow.TestHelper;
import net.snowflake.client.internal.core.arrow.vector.Column;
import net.snowflake.client.internal.core.arrow.vector.ColumnBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Unit tests for long-sized day-time interval conversion. */
public class IntervalDayTimeToDurationConverterTest extends BaseConverterTest {
  private static final long NANOS_IN_SECOND = 1_000_000_000L;

  private static Map<String, String> intervalFieldMeta() {
    Map<String, String> meta = new HashMap<>();
    meta.put("logicalType", SnowflakeType.INTERVAL_DAY_TIME.name());
    return meta;
  }

  private Column createVector(Long... nanos) {
    Column vector =
        ColumnBuilder.of("col_interval_day_time", Column.PhysicalKind.INT64, intervalFieldMeta());
    for (int i = 0; i < nanos.length; i++) {
      if (nanos[i] == null) {
        ColumnBuilder.setNull(vector, i);
      } else {
        ColumnBuilder.set(vector, i, nanos[i]);
      }
    }
    ColumnBuilder.setValueCount(vector, nanos.length);
    return vector;
  }

  @Test
  public void shouldConvertPositiveIntervalToDuration() throws Exception {
    // 1 day 2 hours 3 minutes 4.5 seconds expressed in nanoseconds.
    long totalNanos = (((24L + 2) * 3600) + (3 * 60) + 4) * NANOS_IN_SECOND + 500_000_000L;
    Column vector = createVector(totalNanos);
    try {
      IntervalDayTimeToDurationConverter converter =
          new IntervalDayTimeToDurationConverter(vector, 0, this);

      Duration expected = Duration.ofNanos(totalNanos);
      assertEquals(expected, converter.toDuration(0));
      assertEquals(expected, converter.toObject(0));
      assertEquals(expected.toString(), converter.toString(0));
    } finally {
      vector.close();
    }
  }

  @Test
  public void shouldConvertNegativeIntervalToDuration() throws Exception {
    long totalNanos = -(90L * NANOS_IN_SECOND + 250_000_000L); // -1 min 30.25 s
    Column vector = createVector(totalNanos);
    try {
      IntervalDayTimeToDurationConverter converter =
          new IntervalDayTimeToDurationConverter(vector, 0, this);

      Duration expected = Duration.ofNanos(totalNanos);
      assertEquals(expected, converter.toDuration(0));
      assertTrue(
          converter.toDuration(0).isNegative(), "negative interval must yield negative Duration");
      assertEquals("PT-1M-30.25S", converter.toString(0));
    } finally {
      vector.close();
    }
  }

  @Test
  public void shouldConvertZeroIntervalToZeroDuration() throws Exception {
    Column vector = createVector(0L);
    try {
      IntervalDayTimeToDurationConverter converter =
          new IntervalDayTimeToDurationConverter(vector, 0, this);

      assertEquals(Duration.ZERO, converter.toDuration(0));
      assertEquals("PT0S", converter.toString(0));
    } finally {
      vector.close();
    }
  }

  @Test
  public void shouldConvertSubSecondIntervalToDuration() throws Exception {
    // A value smaller than one second must not lose its nanosecond fraction.
    long totalNanos = 123_456_789L;
    Column vector = createVector(totalNanos);
    try {
      IntervalDayTimeToDurationConverter converter =
          new IntervalDayTimeToDurationConverter(vector, 0, this);

      Duration duration = converter.toDuration(0);
      assertEquals(0, duration.getSeconds());
      assertEquals(123_456_789, duration.getNano());
    } finally {
      vector.close();
    }
  }

  @Test
  public void shouldReturnNullForNullInterval() throws Exception {
    Column vector = createVector(NANOS_IN_SECOND, null);
    try {
      IntervalDayTimeToDurationConverter converter =
          new IntervalDayTimeToDurationConverter(vector, 0, this);

      assertNull(converter.toDuration(1));
      assertNull(converter.toObject(1));
      assertNull(converter.toString(1));
    } finally {
      vector.close();
    }
  }

  @Test
  public void shouldDispatchViaConverterUtil() throws Exception {
    Column vector = createVector(5L * NANOS_IN_SECOND);
    try {
      ArrowVectorConverter converter = ArrowVectorConverterUtil.initConverter(vector, this, 0);

      assertInstanceOf(IntervalDayTimeToDurationConverter.class, converter);
      assertEquals(Duration.ofSeconds(5), converter.toDuration(0));
    } finally {
      vector.close();
    }
  }

  @ParameterizedTest
  @ValueSource(longs = {Long.MIN_VALUE, Long.MAX_VALUE, -125_000_000L, -1_125_000_000L})
  void shouldConvertLongSizedSimpleIntervalDecimalsLikeInt64(long nanos) {
    Map<String, String> meta = intervalFieldMeta();
    meta.put("precision", "9");
    meta.put("scale", "9");
    try (Column ints = ColumnBuilder.of("c", Column.PhysicalKind.INT64, meta);
        Column decimals = ColumnBuilder.decimal("c", 38, 0, meta)) {
      ColumnBuilder.set(ints, 0, nanos);
      ColumnBuilder.set(decimals, 0, BigDecimal.valueOf(nanos));
      ColumnBuilder.setNull(ints, 1);
      ColumnBuilder.setNull(decimals, 1);

      Duration expected = Duration.ofNanos(nanos);
      for (Column column : new Column[] {ints, decimals}) {
        ArrowVectorConverter converter = ArrowVectorConverterUtil.initConverter(column, this, 0);
        assertEquals(expected, converter.toDuration(0));
        assertEquals(expected, converter.toObject(0));
        assertEquals(expected.toString(), converter.toString(0));
        assertNull(converter.toDuration(1));
        assertNull(converter.toObject(1));
        assertNull(converter.toString(1));
        TestHelper.assertSFException(invalidConversionErrorCode, () -> converter.toLong(0));
      }
    }
  }

  @Test
  void shouldUseScaledDecimalValueForSimpleInterval() throws Exception {
    Map<String, String> meta = intervalFieldMeta();
    meta.put("precision", "9");
    meta.put("scale", "9");
    try (Column decimals = ColumnBuilder.decimal("c", 38, 1, meta)) {
      ColumnBuilder.set(decimals, 0, new BigDecimal("123.0"));

      ArrowVectorConverter converter = ArrowVectorConverterUtil.initConverter(decimals, this, 0);
      assertEquals(Duration.ofNanos(123), converter.toDuration(0));
    }
  }

  @Test
  public void shouldReadReloadedNanosWithoutRebuildingConverter() throws Exception {
    Column vector = createVector(2L * NANOS_IN_SECOND);
    try {
      IntervalDayTimeToDurationConverter converter =
          new IntervalDayTimeToDurationConverter(vector, 0, this);
      assertEquals(Duration.ofSeconds(2), converter.toDuration(0));

      ColumnBuilder.set(vector, 0, -(5L * NANOS_IN_SECOND + 125_000_000L));
      assertEquals(
          Duration.ofSeconds(5, 125_000_000L).negated(),
          converter.toDuration(0),
          "interval day-time converter must observe in-place vector reloads between batches");
      assertEquals("PT-5.125S", converter.toString(0));
    } finally {
      vector.close();
    }
  }
}
