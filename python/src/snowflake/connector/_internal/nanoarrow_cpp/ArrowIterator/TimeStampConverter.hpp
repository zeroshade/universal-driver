#ifndef PC_TIMESTAMPCONVERTER_HPP
#define PC_TIMESTAMPCONVERTER_HPP

#include "IColumnConverter.hpp"
#include "nanoarrow.h"

namespace sf {

// correspond to python datetime.time and datetime.time has only support 6 bit
// precision, which is millisecond

class TimeStampBaseConverter : public IColumnConverter {
 public:
  TimeStampBaseConverter(PyObject* context, int32_t scale);
  virtual ~TimeStampBaseConverter() = default;

 protected:
  PyObject* m_context;

  int32_t m_scale;
};

class OneFieldTimeStampNTZConverter : public TimeStampBaseConverter {
 public:
  explicit OneFieldTimeStampNTZConverter(ArrowArrayView* array, int32_t scale, PyObject* context);

  PyObject* toPyObject(int64_t rowIndex) const override;

 private:
  ArrowArrayView* m_array;
};

class NumpyOneFieldTimeStampNTZConverter : public TimeStampBaseConverter {
 public:
  explicit NumpyOneFieldTimeStampNTZConverter(ArrowArrayView* array, int32_t scale,
                                              PyObject* context);

  PyObject* toPyObject(int64_t rowIndex) const override;

 private:
  ArrowArrayView* m_array;
};

class TwoFieldTimeStampNTZConverter : public TimeStampBaseConverter {
 public:
  TwoFieldTimeStampNTZConverter(ArrowArrayView* array, ArrowArrayView* epoch,
                                ArrowArrayView* fraction, int32_t scale, PyObject* context);

  PyObject* toPyObject(int64_t rowIndex) const override;

 private:
  ArrowArrayView* m_array;
  ArrowArrayView* m_epoch;
  ArrowArrayView* m_fraction;
};

class NumpyTwoFieldTimeStampNTZConverter : public TimeStampBaseConverter {
 public:
  NumpyTwoFieldTimeStampNTZConverter(ArrowArrayView* array, ArrowArrayView* epoch,
                                     ArrowArrayView* fraction, int32_t scale, PyObject* context);

  PyObject* toPyObject(int64_t rowIndex) const override;

 private:
  ArrowArrayView* m_array;
  ArrowArrayView* m_epoch;
  ArrowArrayView* m_fraction;
};

class OneFieldTimeStampLTZConverter : public TimeStampBaseConverter {
 public:
  explicit OneFieldTimeStampLTZConverter(ArrowArrayView* array, int32_t scale, PyObject* context);

  PyObject* toPyObject(int64_t rowIndex) const override;

 private:
  ArrowArrayView* m_array;
};

class TwoFieldTimeStampLTZConverter : public TimeStampBaseConverter {
 public:
  TwoFieldTimeStampLTZConverter(ArrowArrayView* array, ArrowArrayView* epoch,
                                ArrowArrayView* fraction, int32_t scale, PyObject* context);

  PyObject* toPyObject(int64_t rowIndex) const override;

 private:
  ArrowArrayView* m_array;
  ArrowArrayView* m_epoch;
  ArrowArrayView* m_fraction;
};

class TwoFieldTimeStampTZConverter : public TimeStampBaseConverter {
 public:
  TwoFieldTimeStampTZConverter(ArrowArrayView* array, ArrowArrayView* epoch,
                               ArrowArrayView* timezone, int32_t scale, PyObject* context);

  PyObject* toPyObject(int64_t rowIndex) const override;

 private:
  ArrowArrayView* m_array;
  ArrowArrayView* m_epoch;
  ArrowArrayView* m_timezone;
};

class ThreeFieldTimeStampTZConverter : public TimeStampBaseConverter {
 public:
  ThreeFieldTimeStampTZConverter(ArrowArrayView* array, ArrowArrayView* epoch,
                                 ArrowArrayView* fraction, ArrowArrayView* timezone,
                                 int32_t scale, PyObject* context);

  PyObject* toPyObject(int64_t rowIndex) const override;

 private:
  ArrowArrayView* m_array;
  ArrowArrayView* m_epoch;
  ArrowArrayView* m_fraction;
  ArrowArrayView* m_timezone;
};

}  // namespace sf

#endif  // PC_TIMESTAMPCONVERTER_HPP
