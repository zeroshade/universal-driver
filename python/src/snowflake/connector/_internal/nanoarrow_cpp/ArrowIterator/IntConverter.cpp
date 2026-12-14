#include "IntConverter.hpp"

#include "FixedInt64.hpp"

namespace sf {

PyObject* IntConverter::toPyObject(int64_t rowIndex) const {
  if (ArrowArrayViewIsNull(m_array, rowIndex)) {
    Py_RETURN_NONE;
  }
  int64_t val = getFixedInt64(m_array, rowIndex);
  return pyLongForward(val);
}

PyObject* NumpyIntConverter::toPyObject(int64_t rowIndex) const {
  if (ArrowArrayViewIsNull(m_array, rowIndex)) {
    Py_RETURN_NONE;
  }
  int64_t val = getFixedInt64(m_array, rowIndex);
  return PyObject_CallMethod(m_context, "FIXED_to_numpy_int64", "L", val);
}

}  // namespace sf
