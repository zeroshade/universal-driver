#ifndef PC_UTIL_METADATA_HPP
#define PC_UTIL_METADATA_HPP

#include <climits>

#include "Python/Common.hpp"
#include "nanoarrow.h"

namespace sf {
namespace internal {

inline bool parseMetadataInteger(ArrowStringView text, int& value) {
  if (text.size_bytes == 0) return false;
  const bool negative = text.data[0] == '-';
  int64_t i = negative || text.data[0] == '+' ? 1 : 0;
  if (i == text.size_bytes) return false;

  const int64_t limit = negative ? -static_cast<int64_t>(INT_MIN) : INT_MAX;
  int64_t magnitude = 0;
  for (; i < text.size_bytes; ++i) {
    const int digit = text.data[i] - '0';
    if (digit < 0 || digit > 9) return false;
    magnitude = magnitude * 10 + digit;
    if (magnitude > limit) return false;
  }
  value = static_cast<int>(negative ? -magnitude : magnitude);
  return true;
}

inline bool readIntegerMetadata(const char* metadata, const char* key, int& value,
                                bool optional = false) {
  ArrowStringView text{};
  if (ArrowMetadataGetValue(metadata, ArrowCharView(key), &text) == NANOARROW_OK &&
      ((optional && text.data == nullptr) || parseMetadataInteger(text, value))) {
    return true;
  }
  py::PyUniqueLock gilGuard;
  PyErr_Format(PyExc_Exception, "[Snowflake Exception] invalid %s metadata: expected an integer", key);
  return false;
}

}  // namespace internal
}  // namespace sf

#endif  // PC_UTIL_METADATA_HPP
