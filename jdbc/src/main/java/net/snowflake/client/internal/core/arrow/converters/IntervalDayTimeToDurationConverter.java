package net.snowflake.client.internal.core.arrow.converters;

import java.time.Duration;
import net.snowflake.client.api.resultset.SnowflakeType;
import net.snowflake.client.internal.core.arrow.vector.Column;

/** Converts a signed, long-sized interval in nanoseconds to a {@link Duration}. */
public class IntervalDayTimeToDurationConverter extends AbstractArrowVectorConverter {

  private final Column vector;

  public IntervalDayTimeToDurationConverter(
      Column vector, int columnIndex, DataConversionContext context) {
    super(SnowflakeType.INTERVAL_DAY_TIME.name(), vector, columnIndex, context);
    this.vector = vector;
  }

  @Override
  public Duration toDuration(int index) {
    if (isNull(index)) {
      return null;
    }
    return Duration.ofNanos(vector.getUnscaledLong(index));
  }

  @Override
  public String toString(int index) {
    if (isNull(index)) {
      return null;
    }
    return toDuration(index).toString();
  }

  @Override
  public Object toObject(int index) {
    return toDuration(index);
  }
}
