package net.snowflake.client.internal.core.arrow.converters;

import java.math.BigDecimal;
import net.snowflake.client.api.exception.ErrorCode;
import net.snowflake.client.api.resultset.SnowflakeType;
import net.snowflake.client.internal.api.implementation.exception.SFSQLException;
import net.snowflake.client.internal.core.arrow.ArrowResultUtil;
import net.snowflake.client.internal.core.arrow.vector.Column;
import net.snowflake.client.internal.util.SnowflakeUtil;

public class BigIntToScaledFixedConverter extends BigIntToFixedConverter {
  private static final long MAX_EXACT_FLOAT_INTEGER = 1L << 24;
  private static final long MAX_EXACT_DOUBLE_INTEGER = 1L << 53;

  public BigIntToScaledFixedConverter(
      Column fieldVector, int columnIndex, DataConversionContext context, int scale) {
    super(fieldVector, columnIndex, context);
    logicalTypeStr =
        String.format(
            "%s(%s,%s)",
            SnowflakeType.FIXED,
            fieldVector.getField().getMetadata().get("precision"),
            fieldVector.getField().getMetadata().get("scale"));
    sfScale = scale;
  }

  @Override
  public float toFloat(int index) {
    if (isNull(index)) {
      return 0;
    }
    long value = getLong(index);
    if (hasExactFloatingPointOperands(value, MAX_EXACT_FLOAT_INTEGER)) {
      return (float) value / ArrowResultUtil.powerOfTen(sfScale);
    }
    return BigDecimal.valueOf(value, sfScale).floatValue();
  }

  @Override
  public double toDouble(int index) {
    if (isNull(index)) {
      return 0;
    }
    long value = getLong(index);
    if (hasExactFloatingPointOperands(value, MAX_EXACT_DOUBLE_INTEGER)) {
      return (double) value / ArrowResultUtil.powerOfTen(sfScale);
    }
    return BigDecimal.valueOf(value, sfScale).doubleValue();
  }

  private boolean hasExactFloatingPointOperands(long value, long maxExactInteger) {
    // Exact operands let the division round only once, directly to the target type.
    return sfScale >= 0
        && sfScale <= ArrowResultUtil.MAX_SCALE_POWERS_OF_10
        && value >= -maxExactInteger
        && value <= maxExactInteger;
  }

  @Override
  public short toShort(int index) {
    if (isNull(index)) {
      return 0;
    }
    BigDecimal val = toBigDecimal(index);
    throw SFSQLException.fromErrorCode(
        ErrorCode.INVALID_VALUE_CONVERT,
        logicalTypeStr,
        SnowflakeUtil.SHORT_STR,
        val.toPlainString());
  }

  @Override
  public int toInt(int index) {
    if (isNull(index)) {
      return 0;
    }
    BigDecimal val = toBigDecimal(index);
    throw SFSQLException.fromErrorCode(
        ErrorCode.INVALID_VALUE_CONVERT,
        logicalTypeStr,
        SnowflakeUtil.INT_STR,
        val.toPlainString());
  }

  @Override
  public long toLong(int index) {
    if (isNull(index)) {
      return 0;
    }
    BigDecimal val = toBigDecimal(index);
    throw SFSQLException.fromErrorCode(
        ErrorCode.INVALID_VALUE_CONVERT,
        logicalTypeStr,
        SnowflakeUtil.LONG_STR,
        val.toPlainString());
  }

  @Override
  public Object toObject(int index) {
    return toBigDecimal(index);
  }

  @Override
  public String toString(int index) {
    return isNull(index) ? null : BigDecimal.valueOf(getLong(index), sfScale).toPlainString();
  }

  @Override
  public boolean toBoolean(int index) {
    if (isNull(index)) {
      return false;
    }
    BigDecimal val = toBigDecimal(index);
    if (val.compareTo(BigDecimal.ZERO) == 0) {
      return false;
    } else if (val.compareTo(BigDecimal.ONE) == 0) {
      return true;
    }
    throw SFSQLException.fromErrorCode(
        ErrorCode.INVALID_VALUE_CONVERT,
        logicalTypeStr,
        SnowflakeUtil.BOOLEAN_STR,
        val.toPlainString());
  }
}
