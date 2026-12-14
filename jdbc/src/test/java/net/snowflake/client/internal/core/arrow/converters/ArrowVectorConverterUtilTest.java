package net.snowflake.client.internal.core.arrow.converters;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import net.snowflake.client.api.exception.ErrorCode;
import net.snowflake.client.api.resultset.SnowflakeType;
import net.snowflake.client.internal.api.implementation.exception.SFSQLException;
import net.snowflake.client.internal.api.implementation.parameters.FrozenParametersRegistry;
import net.snowflake.client.internal.api.implementation.parameters.Parameter;
import net.snowflake.client.internal.core.arrow.vector.Column;
import net.snowflake.client.internal.core.arrow.vector.Column.PhysicalKind;
import net.snowflake.client.internal.core.arrow.vector.ColumnBuilder;
import net.snowflake.client.internal.unicore.ConfigSettingFactory;
import net.snowflake.client.internal.unicore.protobuf_gen.DatabaseDriverV1.ConfigSetting;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class ArrowVectorConverterUtilTest extends BaseConverterTest {

  @ParameterizedTest
  @CsvSource({
    "timestamp_ntz, TIMESTAMP_NTZ",
    "TIMESTAMP_NTZ, TIMESTAMP_NTZ",
    "timestamp_ltz, TIMESTAMP_LTZ",
    "TIMESTAMP_LTZ, TIMESTAMP_LTZ",
    "timestamp_tz, TIMESTAMP_TZ",
    "TIMESTAMP_TZ, TIMESTAMP_TZ"
  })
  void shouldResolveLogicalTypeMetadataCaseInsensitively(String logicalType, String expected) {
    Map<String, String> metadata = Collections.singletonMap("logicalType", logicalType);
    try (Column column = ColumnBuilder.of("col", PhysicalKind.UTF8, metadata)) {
      assertEquals(
          SnowflakeType.valueOf(expected),
          ArrowVectorConverterUtil.getSnowflakeTypeFromFieldMetadata(column.getField()));
    }
  }

  @Test
  void shouldReturnNullWhenLogicalTypeMetadataIsAbsent() {
    try (Column column = ColumnBuilder.of("col", PhysicalKind.UTF8, Collections.emptyMap())) {
      assertNull(ArrowVectorConverterUtil.getSnowflakeTypeFromFieldMetadata(column.getField()));
    }
  }

  @Test
  void shouldDispatchBareTimestampArrowColumnToNtzConverterWhenSessionMappingIsLowercaseWireName() {
    DataConversionContext context = contextWithTimestampMapping("timestamp_ntz");

    try (Column vector = bareTimestampColumn()) {
      ArrowVectorConverter converter = ArrowVectorConverterUtil.initConverter(vector, context, 0);
      assertInstanceOf(BigIntToTimestampNTZConverter.class, converter);
    }
  }

  @Test
  void shouldDispatchBareTimestampArrowColumnToLtzConverterWhenSessionMappingIsLowercaseWireName() {
    DataConversionContext context = contextWithTimestampMapping("timestamp_ltz");

    try (Column vector = bareTimestampColumn()) {
      ArrowVectorConverter converter = ArrowVectorConverterUtil.initConverter(vector, context, 0);
      assertInstanceOf(BigIntToTimestampLTZConverter.class, converter);
    }
  }

  @Test
  void shouldDispatchTwoFieldBareTimestampToLtzConverterWhenSessionMappingIsLowercaseWireName() {
    DataConversionContext context = contextWithTimestampMapping("timestamp_ltz");

    try (Column vector = bareTimestampStruct()) {
      ArrowVectorConverter converter = ArrowVectorConverterUtil.initConverter(vector, context, 0);
      assertInstanceOf(TwoFieldStructToTimestampLTZConverter.class, converter);
    }
  }

  @Test
  void shouldDispatchTwoFieldBareTimestampToNtzConverterWhenSessionMappingIsLowercaseWireName() {
    DataConversionContext context = contextWithTimestampMapping("timestamp_ntz");

    try (Column vector = bareTimestampStruct()) {
      ArrowVectorConverter converter = ArrowVectorConverterUtil.initConverter(vector, context, 0);
      assertInstanceOf(TwoFieldStructToTimestampNTZConverter.class, converter);
    }
  }

  @Test
  void shouldRejectBareTimestampArrowColumnWhenSessionMappingIsNeitherNtzNorLtz() {
    DataConversionContext context = contextWithTimestampMapping("not_a_timestamp");

    try (Column vector = bareTimestampColumn()) {
      SFSQLException ex =
          assertThrows(
              SFSQLException.class,
              () -> ArrowVectorConverterUtil.initConverter(vector, context, 0));
      assertEquals(
          "Unsupported TIMESTAMP mapping for bare TIMESTAMP: not_a_timestamp", ex.getMessage());
    }
  }

  @Test
  void shouldRejectFloat32Column() {
    try (Column vector = ColumnBuilder.of("col", PhysicalKind.FLOAT32, Collections.emptyMap())) {
      SFSQLException failure =
          assertThrows(
              SFSQLException.class, () -> ArrowVectorConverterUtil.initConverter(vector, this, 0));
      SQLException sql = failure.toSQLException();
      assertEquals(ErrorCode.INTERNAL_ERROR.getMessageCode(), sql.getErrorCode());
      assertEquals(ErrorCode.INTERNAL_ERROR.getSqlState(), sql.getSQLState());
      assertEquals(
          "JDBC driver internal error: Unexpected Arrow Field for FLOAT32.", failure.getMessage());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"text", "variant"})
  void shouldParseLowercaseArrowLogicalTypeNames(String logicalType) {
    Map<String, String> meta = new HashMap<>();
    meta.put("logicalType", logicalType);
    try (Column vector = ColumnBuilder.of("col", PhysicalKind.UTF8, meta)) {
      ArrowVectorConverter converter = ArrowVectorConverterUtil.initConverter(vector, this, 0);
      assertInstanceOf(VarCharConverter.class, converter);
    }
  }

  @Test
  void shouldInitConverterForFixedAndScaledFixedAndStructuredTypes() {
    Map<String, String> fixedZero = new HashMap<>();
    fixedZero.put("logicalType", "FIXED");
    fixedZero.put("precision", "10");
    fixedZero.put("scale", "0");

    try (Column int8 = ColumnBuilder.of("c", PhysicalKind.INT8, fixedZero);
        Column int16 = ColumnBuilder.of("c", PhysicalKind.INT16, fixedZero);
        Column int32 = ColumnBuilder.of("c", PhysicalKind.INT32, fixedZero);
        Column int64 = ColumnBuilder.of("c", PhysicalKind.INT64, fixedZero)) {
      assertInstanceOf(
          TinyIntToFixedConverter.class, ArrowVectorConverterUtil.initConverter(int8, this, 0));
      assertInstanceOf(
          SmallIntToFixedConverter.class, ArrowVectorConverterUtil.initConverter(int16, this, 0));
      assertInstanceOf(
          IntToFixedConverter.class, ArrowVectorConverterUtil.initConverter(int32, this, 0));
      assertInstanceOf(
          BigIntToFixedConverter.class, ArrowVectorConverterUtil.initConverter(int64, this, 0));
    }

    Map<String, String> fixedScaled = new HashMap<>();
    fixedScaled.put("logicalType", "FIXED");
    fixedScaled.put("precision", "10");
    fixedScaled.put("scale", "2");

    try (Column int8 = ColumnBuilder.of("c", PhysicalKind.INT8, fixedScaled);
        Column int16 = ColumnBuilder.of("c", PhysicalKind.INT16, fixedScaled);
        Column int32 = ColumnBuilder.of("c", PhysicalKind.INT32, fixedScaled);
        Column int64 = ColumnBuilder.of("c", PhysicalKind.INT64, fixedScaled)) {
      assertInstanceOf(
          TinyIntToScaledFixedConverter.class,
          ArrowVectorConverterUtil.initConverter(int8, this, 0));
      assertInstanceOf(
          SmallIntToScaledFixedConverter.class,
          ArrowVectorConverterUtil.initConverter(int16, this, 0));
      assertInstanceOf(
          IntToScaledFixedConverter.class, ArrowVectorConverterUtil.initConverter(int32, this, 0));
      assertInstanceOf(
          BigIntToScaledFixedConverter.class,
          ArrowVectorConverterUtil.initConverter(int64, this, 0));
    }

    for (String structuredType : new String[] {"MAP", "ARRAY", "OBJECT", "CHAR", "ANY"}) {
      Map<String, String> meta = Collections.singletonMap("logicalType", structuredType);
      try (Column col = ColumnBuilder.of("c", PhysicalKind.UTF8, meta)) {
        assertInstanceOf(
            VarCharConverter.class, ArrowVectorConverterUtil.initConverter(col, this, 0));
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void shouldConvertLongSizedScaleZeroDecimalsLikeInt64(boolean treatDecimalAsInt) {
    DataConversionContext context =
        new DataConversionContext() {
          @Override
          public boolean isTreatDecimalAsInt() {
            return false;
          }

          @Override
          public boolean isArrowTreatDecimalAsInt() {
            return treatDecimalAsInt;
          }
        };
    Map<String, String> meta = fixedMeta(38, 0);
    try (Column ints = ColumnBuilder.of("c", PhysicalKind.INT64, meta);
        Column decimals = ColumnBuilder.decimal("c", 38, 0, meta)) {
      Long[] values = {1L, null, Long.MIN_VALUE, Long.MAX_VALUE};
      for (int i = 0; i < values.length; i++) {
        Long value = values[i];
        if (value == null) {
          ColumnBuilder.setNull(ints, i);
          ColumnBuilder.setNull(decimals, i);
        } else {
          ColumnBuilder.set(ints, i, value.longValue());
          ColumnBuilder.set(decimals, i, BigDecimal.valueOf(value));
        }
      }

      ArrowVectorConverter expected = ArrowVectorConverterUtil.initConverter(ints, context, 0);
      ArrowVectorConverter actual = ArrowVectorConverterUtil.initConverter(decimals, context, 0);
      for (int i = 0; i < values.length; i++) {
        assertFixedValuesMatch(expected, actual, i);
        assertEquals(expected.toLong(i), actual.toLong(i));
      }
      assertEquals(expected.toInt(0), actual.toInt(0));
    }
  }

  @Test
  void shouldConvertLongSizedScaledDecimalsLikeInt64() {
    Map<String, String> meta = fixedMeta(20, 2);
    try (Column ints = ColumnBuilder.of("c", PhysicalKind.INT64, meta);
        Column decimals = ColumnBuilder.decimal("c", 20, 2, meta)) {
      long[] unscaled = {1234, -5678};
      for (int i = 0; i < unscaled.length; i++) {
        ColumnBuilder.set(ints, i, unscaled[i]);
        ColumnBuilder.set(decimals, i, BigDecimal.valueOf(unscaled[i], 2));
      }

      ArrowVectorConverter expected = ArrowVectorConverterUtil.initConverter(ints, this, 0);
      ArrowVectorConverter actual = ArrowVectorConverterUtil.initConverter(decimals, this, 0);
      for (int i = 0; i < unscaled.length; i++) {
        assertFixedValuesMatch(expected, actual, i);
      }
      SFSQLException expectedFailure = assertThrows(SFSQLException.class, () -> expected.toLong(0));
      SFSQLException actualFailure = assertThrows(SFSQLException.class, () -> actual.toLong(0));
      assertEquals(expectedFailure.getMessage(), actualFailure.getMessage());
    }
  }

  @Test
  void shouldKeepDecimalConversionsForNegativeFixedScale() {
    try (Column decimals = ColumnBuilder.decimal("c", 20, -1, fixedMeta(20, -1))) {
      ColumnBuilder.set(decimals, 0, BigDecimal.valueOf(123, -1));

      ArrowVectorConverter converter = ArrowVectorConverterUtil.initConverter(decimals, this, 0);

      assertEquals(1_230d, converter.toDouble(0));
      assertArrayEquals(new byte[] {0x04, (byte) 0xce}, converter.toBytes(0));
    }
  }

  @ParameterizedTest
  @CsvSource({
    ", false",
    "invalid, false",
    "-1, false",
    "2147483648, false",
    "0, true",
    "146, true",
    "147, false"
  })
  void shouldNarrowDayTimeIntervalOnlyWithSimplePrecision(String precision, boolean simple) {
    Map<String, String> meta = new HashMap<>();
    meta.put("logicalType", "INTERVAL_DAY_TIME");
    if (precision != null) {
      meta.put("precision", precision);
    }
    try (Column decimals = ColumnBuilder.decimal("c", 38, 0, meta)) {
      BigDecimal nanos = BigDecimal.valueOf(123);
      ColumnBuilder.set(decimals, 0, nanos);

      ArrowVectorConverter converter = ArrowVectorConverterUtil.initConverter(decimals, this, 0);

      assertEquals(simple ? Duration.ofNanos(123) : nanos, converter.toObject(0));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"9223372036854775808", "-9223372036854775809"})
  void shouldKeepDecimalConversionsForWholeColumnWhenAValueExceedsLongRange(String wideValue) {
    Map<String, String> meta = fixedMeta(38, 0);
    BigDecimal wide = new BigDecimal(wideValue);
    try (Column decimals = ColumnBuilder.decimal("c", 38, 0, meta)) {
      ColumnBuilder.set(decimals, 0, BigDecimal.ONE);
      ColumnBuilder.set(decimals, 1, wide);

      ArrowVectorConverter converter = ArrowVectorConverterUtil.initConverter(decimals, this, 0);
      assertEquals(BigDecimal.ONE, converter.toObject(0));
      assertEquals(1, converter.toLong(0));
      assertArrayEquals(new byte[] {1}, converter.toBytes(0));
      assertEquals(wide, converter.toObject(1));
      assertEquals(wide, converter.toBigDecimal(1));
      assertEquals(wideValue, converter.toString(1));
      assertArrayEquals(wide.unscaledValue().toByteArray(), converter.toBytes(1));
      assertThrows(SFSQLException.class, () -> converter.toLong(1));
    }
  }

  private static void assertFixedValuesMatch(
      ArrowVectorConverter expected, ArrowVectorConverter actual, int row) {
    assertEquals(expected.isNull(row), actual.isNull(row));
    assertEquals(expected.toObject(row), actual.toObject(row));
    assertEquals(expected.toBigDecimal(row), actual.toBigDecimal(row));
    assertEquals(expected.toString(row), actual.toString(row));
    assertArrayEquals(expected.toBytes(row), actual.toBytes(row));
  }

  @Test
  void shouldRejectUnsupportedPhysicalTypesAndStructLayoutsInInitConverter() {
    Map<String, String> timeMeta = Collections.singletonMap("logicalType", "TIME");
    try (Column badTime = ColumnBuilder.of("c", PhysicalKind.UTF8, timeMeta)) {
      SFSQLException ex =
          assertThrows(
              SFSQLException.class, () -> ArrowVectorConverterUtil.initConverter(badTime, this, 0));
      assertEquals("Unsupported Arrow physical type for TIME: UTF8", ex.getMessage());
    }

    Map<String, String> vectorMeta = Collections.singletonMap("logicalType", "VECTOR");
    try (Column badVector = ColumnBuilder.of("c", PhysicalKind.INT32, vectorMeta)) {
      SFSQLException ex =
          assertThrows(
              SFSQLException.class,
              () -> ArrowVectorConverterUtil.initConverter(badVector, this, 0));
      assertEquals("Unsupported Arrow physical type for VECTOR: INT32", ex.getMessage());
    }

    Map<String, String> ntzMeta = Collections.singletonMap("logicalType", "TIMESTAMP_NTZ");
    try (Column badNtz =
        ColumnBuilder.struct(
            "c", ntzMeta, ColumnBuilder.of("epoch", PhysicalKind.INT64, Collections.emptyMap()))) {
      SFSQLException ex =
          assertThrows(
              SFSQLException.class, () -> ArrowVectorConverterUtil.initConverter(badNtz, this, 0));
      assertEquals(
          "Unsupported Arrow physical layout for TIMESTAMP_NTZ: 1 struct children",
          ex.getMessage());
    }

    Map<String, String> ltzMeta = Collections.singletonMap("logicalType", "TIMESTAMP_LTZ");
    try (Column badLtz =
        ColumnBuilder.struct(
            "c", ltzMeta, ColumnBuilder.of("epoch", PhysicalKind.INT64, Collections.emptyMap()))) {
      SFSQLException ex =
          assertThrows(
              SFSQLException.class, () -> ArrowVectorConverterUtil.initConverter(badLtz, this, 0));
      assertEquals(
          "Unsupported Arrow physical layout for TIMESTAMP_LTZ: 1 struct children",
          ex.getMessage());
    }

    Map<String, String> tzMeta = Collections.singletonMap("logicalType", "TIMESTAMP_TZ");
    try (Column badTz = ColumnBuilder.of("c", PhysicalKind.INT64, tzMeta)) {
      SFSQLException ex =
          assertThrows(
              SFSQLException.class, () -> ArrowVectorConverterUtil.initConverter(badTz, this, 0));
      assertEquals(
          "Unsupported Arrow physical layout for TIMESTAMP_TZ: 0 struct children", ex.getMessage());
    }

    Map<String, String> geoMeta = Collections.singletonMap("logicalType", "GEOGRAPHY");
    try (Column badLogical = ColumnBuilder.of("c", PhysicalKind.UTF8, geoMeta)) {
      SFSQLException ex =
          assertThrows(
              SFSQLException.class,
              () -> ArrowVectorConverterUtil.initConverter(badLogical, this, 0));
      assertEquals("Unsupported Arrow logical type: GEOGRAPHY", ex.getMessage());
    }

    try (Column unmappedField = ColumnBuilder.of("c", PhysicalKind.UTF8, Collections.emptyMap())) {
      SFSQLException ex =
          assertThrows(
              SFSQLException.class,
              () -> ArrowVectorConverterUtil.initConverter(unmappedField, this, 0));
      assertEquals("Unsupported Arrow field type: UTF8", ex.getMessage());
    }
  }

  private static DataConversionContext contextWithTimestampMapping(String mapping) {
    Map<String, ConfigSetting> parameters = new HashMap<>();
    parameters.put(
        Parameter.CLIENT_TIMESTAMP_TYPE_MAPPING.getKey(), ConfigSettingFactory.from(mapping));
    return SessionDataConversionContext.from(new FrozenParametersRegistry(parameters));
  }

  private static Column bareTimestampColumn() {
    Map<String, String> metadata = new HashMap<>();
    metadata.put("logicalType", "TIMESTAMP");
    metadata.put("scale", "0");
    return ColumnBuilder.of("col_ts", PhysicalKind.INT64, metadata);
  }

  private static Column bareTimestampStruct() {
    Map<String, String> metadata = new HashMap<>();
    metadata.put("logicalType", "TIMESTAMP");
    metadata.put("scale", "0");
    Column epochs =
        ColumnBuilder.of(AbstractArrowVectorConverter.FIELD_NAME_EPOCH, PhysicalKind.INT64, null);
    Column fractions =
        ColumnBuilder.of(
            AbstractArrowVectorConverter.FIELD_NAME_FRACTION, PhysicalKind.INT32, null);
    return ColumnBuilder.struct("col", metadata, epochs, fractions);
  }
}
