#ifndef PC_FIXEDINT64_HPP
#define PC_FIXEDINT64_HPP

#include <cinttypes>
#include <cstdio>

#include "nanoarrow.h"

namespace sf {

struct ScaledInt64Text {
  ScaledInt64Text(int64_t coefficient, unsigned int scale) {
    std::snprintf(value, sizeof(value), "%" PRId64 "e-%u", coefficient, scale);
  }

  char value[sizeof("-9223372036854775808e-4294967295")];
};

inline bool decimal128ScaleMatches(ArrowStringView logical, int physical) {
  if (physical < 0 || logical.size_bytes == 0) return false;
  const int64_t start = logical.data[0] == '+' ? 1 : 0;
  if (start == logical.size_bytes) return false;
  int64_t scale = 0;
  for (int64_t i = start; i < logical.size_bytes; ++i) {
    const char digit = logical.data[i];
    if (digit < '0' || digit > '9') return false;
    scale = scale * 10 + (digit - '0');
    if (scale > physical) return false;
  }
  return scale == physical;
}

inline bool isSimpleDayTimePrecision(ArrowStringView precision) {
  constexpr unsigned int firstCompoundPrecision = 147;
  if (precision.size_bytes == 0) return false;
  unsigned int value = 0;
  for (int64_t i = 0; i < precision.size_bytes; ++i) {
    const char digit = precision.data[i];
    if (digit < '0' || digit > '9') return false;
    value = value * 10 + (digit - '0');
    if (value >= firstCompoundPrecision) return false;
  }
  return true;
}

// Pandas converts nullable int64 to float64, which cannot represent every integer above 2^53.
struct NullableInt64Precision {
  bool sawNull = false;
  bool sawLargeValue = false;
};

inline bool decimal128CanNarrowToInt64(ArrowArrayView* array,
                                      NullableInt64Precision* pandas = nullptr) {
  constexpr int64_t maxExactFloat64Int = int64_t{1} << 53;
  ArrowDecimal value;
  ArrowDecimalInit(&value, 128, 0, 0);
  for (int64_t row = 0; row < array->length; ++row) {
    if (ArrowArrayViewIsNull(array, row)) {
      if (pandas) {
        if (pandas->sawLargeValue) return false;
        pandas->sawNull = true;
      }
      continue;
    }
    ArrowArrayViewGetDecimalUnsafe(array, row, &value);
    const int64_t coefficient = ArrowDecimalGetIntUnsafe(&value);
    const uint64_t signExtension = coefficient < 0 ? UINT64_MAX : 0;
    if (value.words[value.high_word_index] != signExtension) return false;
    if (pandas && (coefficient < -maxExactFloat64Int || coefficient > maxExactFloat64Int)) {
      if (pandas->sawNull) return false;
      pandas->sawLargeValue = true;
    }
  }
  return true;
}

// Read the low word on demand so Decimal128 need not be copied into an int64 buffer.
inline int64_t getFixedInt64(ArrowArrayView* array, int64_t row) {
  if (array->storage_type != NANOARROW_TYPE_DECIMAL128) {
    return ArrowArrayViewGetIntUnsafe(array, row);
  }
  ArrowDecimal value;
  ArrowDecimalInit(&value, 128, 0, 0);
  ArrowArrayViewGetDecimalUnsafe(array, row, &value);
  return ArrowDecimalGetIntUnsafe(&value);
}

}  // namespace sf

#endif  // PC_FIXEDINT64_HPP
