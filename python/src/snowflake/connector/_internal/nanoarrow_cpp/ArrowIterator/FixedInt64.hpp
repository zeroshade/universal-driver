#ifndef PC_FIXEDINT64_HPP
#define PC_FIXEDINT64_HPP

#include "nanoarrow.h"

namespace sf {

// JSON FIXED used the integer converter unless any non-null mantissa overflowed int64.
inline bool decimal128FitsInt64(ArrowArrayView* array) {
  ArrowDecimal value;
  ArrowDecimalInit(&value, 128, 0, 0);
  for (int64_t row = 0; row < array->length; ++row) {
    if (ArrowArrayViewIsNull(array, row)) continue;
    ArrowArrayViewGetDecimalUnsafe(array, row, &value);
    const uint64_t signExtension = ArrowDecimalGetIntUnsafe(&value) < 0 ? UINT64_MAX : 0;
    if (value.words[value.high_word_index] != signExtension) return false;
  }
  return true;
}

// Read the mantissa without allocating a second buffer for a Decimal128 column known to fit.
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
