use std::sync::Arc;

use arrow::array::ArrayRef;
use pyo3::exceptions::{PyOverflowError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyDelta;
use sf_types::{ReadArrowError, SnowflakeFixed};

use super::Column;
use super::decode::PyMaterializer;
use super::numpy::NumpyProvider;
use crate::arrow::converters::util::{IntColumn, py_none};
use crate::arrow::fixed_i64::{
    decimal128_fits_i64, is_simple_day_time_precision, validate_day_time_decimal_scale,
};
use crate::arrow::plan::SnowflakeFieldType;

// YEAR-MONTH is a signed interval str and DAY-TIME is datetime.timedelta
// (nanoseconds floored to microseconds). That is the same split as the old
// Python Arrow converters.

pub(crate) struct IntervalYearMonthColumn {
    values: IntColumn,
    scale: u32,
}

impl IntervalYearMonthColumn {
    pub(crate) fn to_py<'py>(&self, py: Python<'py>, row: usize) -> PyResult<Bound<'py, PyAny>> {
        match self.values.get(row) {
            Ok(months) => Ok(year_month_to_string(months, self.scale)
                .into_pyobject(py)?
                .into_any()),
            Err(ReadArrowError::NullValue { .. }) => Ok(py_none(py)),
            Err(err) => Err(PyValueError::new_err(err.to_string())),
        }
    }
}

pub(crate) struct IntervalDayTimeColumn {
    values: IntColumn,
}

impl IntervalDayTimeColumn {
    pub(crate) fn to_py<'py>(&self, py: Python<'py>, row: usize) -> PyResult<Bound<'py, PyAny>> {
        match self.values.get(row) {
            Ok(nanos) => timedelta_from_nanos(py, nanos),
            Err(ReadArrowError::NullValue { .. }) => Ok(py_none(py)),
            Err(err) => Err(PyValueError::new_err(err.to_string())),
        }
    }
}

pub(crate) struct IntervalNumpyColumn<M> {
    values: IntColumn,
    materializer: M,
}

impl<M: PyMaterializer<SnowflakeFixed>> IntervalNumpyColumn<M> {
    pub(crate) fn to_py<'py>(&self, py: Python<'py>, row: usize) -> PyResult<Bound<'py, PyAny>> {
        match self.values.get(row) {
            Ok(value) => self.materializer.materialize(py, value),
            Err(ReadArrowError::NullValue { .. }) => Ok(py_none(py)),
            Err(err) => Err(PyValueError::new_err(err.to_string())),
        }
    }
}

pub(crate) struct IntervalYearMonthNumpyYMaterializer {
    numpy: Arc<NumpyProvider>,
}

impl PyMaterializer<SnowflakeFixed> for IntervalYearMonthNumpyYMaterializer {
    fn materialize<'py>(&self, py: Python<'py>, months: i128) -> PyResult<Bound<'py, PyAny>> {
        self.numpy
            .timedelta64_y(py, i64_timedelta_count(months.div_euclid(12))?)
    }
}

pub(crate) struct IntervalYearMonthNumpyMMaterializer {
    numpy: Arc<NumpyProvider>,
}

impl PyMaterializer<SnowflakeFixed> for IntervalYearMonthNumpyMMaterializer {
    fn materialize<'py>(&self, py: Python<'py>, months: i128) -> PyResult<Bound<'py, PyAny>> {
        self.numpy.timedelta64_m(py, i64_timedelta_count(months)?)
    }
}

pub(crate) struct IntervalDayTimeNumpyNsMaterializer {
    numpy: Arc<NumpyProvider>,
}

impl PyMaterializer<SnowflakeFixed> for IntervalDayTimeNumpyNsMaterializer {
    fn materialize<'py>(&self, py: Python<'py>, nanos: i128) -> PyResult<Bound<'py, PyAny>> {
        self.numpy.timedelta64_ns(py, i64_timedelta_count(nanos)?)
    }
}

pub(crate) struct IntervalDayTimeNumpyMsMaterializer {
    numpy: Arc<NumpyProvider>,
}

impl PyMaterializer<SnowflakeFixed> for IntervalDayTimeNumpyMsMaterializer {
    fn materialize<'py>(&self, py: Python<'py>, nanos: i128) -> PyResult<Bound<'py, PyAny>> {
        self.numpy
            .timedelta64_ms(py, i64_timedelta_count(nanos.div_euclid(1_000_000))?)
    }
}

/// Convert a year-month interval to a string.
///
/// `months`: The year-month interval value in months.
/// `scale`: The scale of the interval which represents subtype as follows:
/// - 0: INTERVAL YEAR TO MONTH
/// - 1: INTERVAL YEAR
/// - 2: INTERVAL MONTH
///
/// Returns the string representation of the interval.
fn year_month_to_string(months: i128, scale: u32) -> String {
    let sign = if months >= 0 { '+' } else { '-' };
    let interval = months.unsigned_abs();
    if scale == 2 {
        return format!("{sign}{interval}");
    }
    let years = interval / 12;
    if scale == 1 {
        return format!("{sign}{years}");
    }
    let remaining_months = interval % 12;
    format!("{sign}{years}-{remaining_months:02}")
}

fn timedelta_from_nanos(py: Python<'_>, nanos: i128) -> PyResult<Bound<'_, PyAny>> {
    const MICROS_PER_DAY: i128 = 86_400 * 1_000_000;
    let micros = nanos.div_euclid(1000);
    let days = i32::try_from(micros.div_euclid(MICROS_PER_DAY))
        .map_err(|_| PyOverflowError::new_err("timedelta duration out of range"))?;
    let within_day = micros.rem_euclid(MICROS_PER_DAY);
    // `rem_euclid` is non-negative and below MICROS_PER_DAY, so both fit i32.
    let seconds = (within_day / 1_000_000) as i32;
    let microseconds = (within_day % 1_000_000) as i32;
    PyDelta::new(py, days, seconds, microseconds, false).map(Bound::into_any)
}

fn i64_timedelta_count(value: i128) -> PyResult<i64> {
    i64::try_from(value)
        .map_err(|_| PyOverflowError::new_err("numpy.timedelta64 duration out of range"))
}

pub(super) fn year_month_from_column(
    array: &ArrayRef,
    field_type: &SnowflakeFieldType,
    scale: u32,
    numpy: Arc<NumpyProvider>,
    use_numpy: bool,
) -> PyResult<Column> {
    let values = IntColumn::from_fixed(array, field_type)?;
    // Numpy YEAR-MONTH uses scale 1 as timedelta64[Y] (months/12) and every
    // other scale as timedelta64[M].
    if use_numpy {
        if scale == 1 {
            return Ok(Column::IntervalYearMonthNumpyY(IntervalNumpyColumn {
                values,
                materializer: IntervalYearMonthNumpyYMaterializer { numpy },
            }));
        }
        return Ok(Column::IntervalYearMonthNumpyM(IntervalNumpyColumn {
            values,
            materializer: IntervalYearMonthNumpyMMaterializer { numpy },
        }));
    }
    Ok(Column::IntervalYearMonth(IntervalYearMonthColumn {
        values,
        scale,
    }))
}

pub(super) fn day_time_from_column(
    array: &ArrayRef,
    field_type: &SnowflakeFieldType,
    precision: Option<u32>,
    numpy: Arc<NumpyProvider>,
    use_numpy: bool,
    allow_decimal_narrowing: bool,
) -> PyResult<Column> {
    validate_day_time_decimal_scale(array.data_type())?;
    let values = IntColumn::from_fixed(array, field_type)?;
    if use_numpy {
        // Only simple intervals used Int64 on the wire whenever their nanoseconds fit.
        if let IntColumn::Decimal128(array) = &values
            && !(allow_decimal_narrowing
                && is_simple_day_time_precision(precision)
                && decimal128_fits_i64(array))
        {
            return Ok(Column::IntervalDayTimeNumpyMs(IntervalNumpyColumn {
                values,
                materializer: IntervalDayTimeNumpyMsMaterializer { numpy },
            }));
        }
        return Ok(Column::IntervalDayTimeNumpyNs(IntervalNumpyColumn {
            values,
            materializer: IntervalDayTimeNumpyNsMaterializer { numpy },
        }));
    }
    Ok(Column::IntervalDayTime(IntervalDayTimeColumn { values }))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{
        ArrayRef, Date32Array, Decimal128Array, Int8Array, Int16Array, Int32Array, Int64Array,
    };
    use arrow::datatypes::Schema;
    use pyo3::exceptions::{PyOverflowError, PyValueError};
    use pyo3::prelude::*;

    use crate::arrow::converters::ConversionContext;
    use crate::arrow::converters::test_util::{
        assert_np_timedelta64, assert_py_none, assert_py_str, assert_py_timedelta,
    };
    use crate::arrow::plan::SnowflakeFieldType;

    fn year_month(scale: u32) -> SnowflakeFieldType {
        SnowflakeFieldType::IntervalYearMonth { scale }
    }

    fn day_time(precision: u32) -> SnowflakeFieldType {
        SnowflakeFieldType::IntervalDayTime {
            precision: Some(precision),
        }
    }

    fn decimal_nanos(nanos: i128) -> ArrayRef {
        Arc::new(
            Decimal128Array::from(vec![nanos])
                .with_precision_and_scale(38, 0)
                .unwrap(),
        )
    }

    #[test]
    fn year_month_converts_to_string_with_nulls() {
        Python::initialize();
        let ctx = ConversionContext::new(&Schema::empty()).unwrap();
        let array: ArrayRef = Arc::new(Int64Array::from(vec![Some(14), None, Some(-14), Some(0)]));
        let column = ctx.converter_from_column(&array, &year_month(0)).unwrap();

        Python::attach(|py| {
            assert_py_str(&column.to_py(py, 0).unwrap(), "+1-02");
            assert_py_none(&column.to_py(py, 1).unwrap());
            assert_py_str(&column.to_py(py, 2).unwrap(), "-1-02");
            assert_py_str(&column.to_py(py, 3).unwrap(), "+0-00");
        });
    }

    #[test]
    fn year_month_scale_selects_year_or_month_literal() {
        Python::initialize();
        let ctx = ConversionContext::new(&Schema::empty()).unwrap();
        let array: ArrayRef = Arc::new(Int32Array::from(vec![Some(12), Some(-24), Some(5)]));

        let year = ctx.converter_from_column(&array, &year_month(1)).unwrap();
        let month = ctx.converter_from_column(&array, &year_month(2)).unwrap();

        Python::attach(|py| {
            assert_py_str(&year.to_py(py, 0).unwrap(), "+1");
            assert_py_str(&year.to_py(py, 1).unwrap(), "-2");
            assert_py_str(&month.to_py(py, 2).unwrap(), "+5");
        });
    }

    #[test]
    fn year_month_integer_widths_convert() {
        Python::initialize();
        let ctx = ConversionContext::new(&Schema::empty()).unwrap();
        let cases: Vec<(ArrayRef, &str)> = vec![
            (Arc::new(Int8Array::from(vec![Some(7)])), "+0-07"),
            (Arc::new(Int16Array::from(vec![Some(24)])), "+2-00"),
            (Arc::new(Int32Array::from(vec![Some(-1)])), "-0-01"),
            (Arc::new(Int64Array::from(vec![Some(100)])), "+8-04"),
            (Arc::new(Decimal128Array::from(vec![Some(12i128)])), "+1-00"),
        ];

        Python::attach(|py| {
            for (array, expected) in cases {
                let column = ctx.converter_from_column(&array, &year_month(0)).unwrap();
                assert_py_str(&column.to_py(py, 0).unwrap(), expected);
            }
        });
    }

    #[test]
    fn year_month_converts_to_numpy_timedelta64_with_nulls() {
        Python::initialize();
        let context = ConversionContext::with_numpy(&Schema::empty()).unwrap();
        let array: ArrayRef = Arc::new(Int64Array::from(vec![Some(14), None, Some(-14), Some(0)]));
        let column = context
            .converter_from_column(&array, &year_month(0))
            .unwrap();

        Python::attach(|py| {
            assert_np_timedelta64(&column.to_py(py, 0).unwrap(), 14, "M");
            assert_py_none(&column.to_py(py, 1).unwrap());
            assert_np_timedelta64(&column.to_py(py, 2).unwrap(), -14, "M");
            assert_np_timedelta64(&column.to_py(py, 3).unwrap(), 0, "M");
        });
    }

    #[test]
    fn year_month_scale_selects_numpy_year_or_month_unit() {
        Python::initialize();
        let context = ConversionContext::with_numpy(&Schema::empty()).unwrap();
        let array: ArrayRef = Arc::new(Int32Array::from(vec![Some(12), Some(-24), Some(5)]));

        let year = context
            .converter_from_column(&array, &year_month(1))
            .unwrap();
        let month = context
            .converter_from_column(&array, &year_month(2))
            .unwrap();

        Python::attach(|py| {
            assert_np_timedelta64(&year.to_py(py, 0).unwrap(), 1, "Y");
            assert_np_timedelta64(&year.to_py(py, 1).unwrap(), -2, "Y");
            assert_np_timedelta64(&month.to_py(py, 2).unwrap(), 5, "M");
        });
    }

    #[test]
    fn day_time_converts_to_timedelta_with_nulls() {
        Python::initialize();
        let ctx = ConversionContext::new(&Schema::empty()).unwrap();
        let array: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(1_000_000_000),
            None,
            Some(0),
            Some(1_500_000),
            Some(86_400_000_000_000),
        ]));
        let column = ctx.converter_from_column(&array, &day_time(146)).unwrap();

        Python::attach(|py| {
            assert_py_timedelta(&column.to_py(py, 0).unwrap(), 0, 1, 0);
            assert_py_none(&column.to_py(py, 1).unwrap());
            assert_py_timedelta(&column.to_py(py, 2).unwrap(), 0, 0, 0);
            assert_py_timedelta(&column.to_py(py, 3).unwrap(), 0, 0, 1500);
            assert_py_timedelta(&column.to_py(py, 4).unwrap(), 1, 0, 0);
        });
    }

    #[test]
    fn day_time_int64_converts_to_numpy_timedelta64_ns_with_nulls() {
        Python::initialize();
        let context = ConversionContext::with_numpy(&Schema::empty()).unwrap();
        let array: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(1_000_000_000),
            None,
            Some(0),
            Some(1_234_567_890),
        ]));
        let column = context
            .converter_from_column(&array, &day_time(146))
            .unwrap();

        Python::attach(|py| {
            assert_np_timedelta64(&column.to_py(py, 0).unwrap(), 1_000_000_000, "ns");
            assert_py_none(&column.to_py(py, 1).unwrap());
            assert_np_timedelta64(&column.to_py(py, 2).unwrap(), 0, "ns");
            assert_np_timedelta64(&column.to_py(py, 3).unwrap(), 1_234_567_890, "ns");
        });
    }

    #[test]
    fn simple_day_time_decimal128_matches_int64_rows() {
        Python::initialize();
        let nanos = [Some(i64::MAX), None, Some(-1), Some(1_234_567)];
        let integer: ArrayRef = Arc::new(Int64Array::from(nanos.to_vec()));
        let decimal: ArrayRef = Arc::new(
            Decimal128Array::from_iter(nanos.into_iter().map(|n| n.map(i128::from)))
                .with_precision_and_scale(38, 0)
                .unwrap(),
        );
        let field_type = day_time(146);

        for use_numpy in [false, true] {
            let schema = Schema::empty();
            let context = if use_numpy {
                ConversionContext::with_numpy(&schema)
            } else {
                ConversionContext::new(&schema)
            }
            .unwrap();
            let expected = context
                .converter_from_column(&integer, &field_type)
                .unwrap();
            let actual = context
                .converter_from_column(&decimal, &field_type)
                .unwrap();

            Python::attach(|py| {
                for (row, nanos) in nanos.into_iter().enumerate() {
                    let expected = expected.to_py(py, row).unwrap();
                    let actual = actual.to_py(py, row).unwrap();
                    assert!(actual.get_type().is(expected.get_type()));
                    assert!(actual.eq(&expected).unwrap());
                    if use_numpy && let Some(nanos) = nanos {
                        assert_np_timedelta64(&actual, nanos, "ns");
                    }
                }
            });
        }
    }

    #[test]
    fn compound_day_time_decimal128_converts_to_numpy_timedelta64_ms_with_floor() {
        Python::initialize();
        let context = ConversionContext::with_numpy(&Schema::empty()).unwrap();
        let array: ArrayRef = Arc::new(
            Decimal128Array::from(vec![
                Some(1_000_000_000),
                Some(1_234_999_000),
                Some(-1_234_999_000),
            ])
            .with_precision_and_scale(38, 0)
            .unwrap(),
        );
        let column = context
            .converter_from_column(&array, &day_time(153))
            .unwrap();

        Python::attach(|py| {
            assert_np_timedelta64(&column.to_py(py, 0).unwrap(), 1000, "ms");
            assert_np_timedelta64(&column.to_py(py, 1).unwrap(), 1234, "ms");
            assert_np_timedelta64(&column.to_py(py, 2).unwrap(), -1235, "ms");
        });
    }

    #[test]
    fn simple_day_time_decimal128_with_wide_value_uses_ms_for_the_batch() {
        Python::initialize();
        let context = ConversionContext::with_numpy(&Schema::empty()).unwrap();
        let array: ArrayRef = Arc::new(
            Decimal128Array::from(vec![
                Some(-1_234_567),
                None,
                Some(i128::from(i64::MAX) + 1_000),
            ])
            .with_precision_and_scale(38, 0)
            .unwrap(),
        );
        let column = context
            .converter_from_column(&array, &day_time(146))
            .unwrap();

        Python::attach(|py| {
            assert_np_timedelta64(&column.to_py(py, 0).unwrap(), -2, "ms");
            assert_py_none(&column.to_py(py, 1).unwrap());
            assert_np_timedelta64(&column.to_py(py, 2).unwrap(), 9_223_372_036_854, "ms");
        });
    }

    #[test]
    fn day_time_floors_nanoseconds_toward_negative_infinity() {
        Python::initialize();
        let ctx = ConversionContext::new(&Schema::empty()).unwrap();
        let array: ArrayRef = Arc::new(Int64Array::from(vec![Some(999), Some(-1)]));
        let column = ctx.converter_from_column(&array, &day_time(146)).unwrap();

        Python::attach(|py| {
            assert_py_timedelta(&column.to_py(py, 0).unwrap(), 0, 0, 0);
            assert_py_timedelta(&column.to_py(py, 1).unwrap(), -1, 86399, 999_999);
        });
    }

    #[test]
    fn day_time_decimal128_beyond_i64_converts() {
        Python::initialize();
        let ctx = ConversionContext::new(&Schema::empty()).unwrap();
        let nanos = i64::MAX as i128 + 1_000;
        let array = decimal_nanos(nanos);
        let column = ctx.converter_from_column(&array, &day_time(146)).unwrap();

        Python::attach(|py| {
            let value = column.to_py(py, 0).unwrap();
            let kwargs = pyo3::types::PyDict::new(py);
            kwargs
                .set_item("microseconds", nanos.div_euclid(1000))
                .unwrap();
            let expected = py
                .import("datetime")
                .unwrap()
                .getattr("timedelta")
                .unwrap()
                .call((), Some(&kwargs))
                .unwrap();
            assert!(
                value.eq(&expected).unwrap(),
                "got {value}, expected {expected}"
            );
        });
    }

    #[test]
    fn day_time_microseconds_beyond_i64_convert() {
        Python::initialize();
        let ctx = ConversionContext::new(&Schema::empty()).unwrap();
        // 200 million days is inside datetime.timedelta's range, but counting
        // it in microseconds overflows i64.
        let nanos = 200_000_000i128 * 86_400 * 1_000_000_000;
        let array = decimal_nanos(nanos);
        let column = ctx.converter_from_column(&array, &day_time(146)).unwrap();

        Python::attach(|py| {
            assert_py_timedelta(&column.to_py(py, 0).unwrap(), 200_000_000, 0, 0);
        });
    }

    #[test]
    fn day_time_overflows_python_timedelta_range() {
        Python::initialize();
        let ctx = ConversionContext::new(&Schema::empty()).unwrap();
        let nanos = 1_000_000_000i128 * 86_400 * 1_000_000_000;
        let array = decimal_nanos(nanos);
        let column = ctx.converter_from_column(&array, &day_time(146)).unwrap();

        Python::attach(|py| {
            let err = column.to_py(py, 0).unwrap_err();
            assert!(
                err.is_instance_of::<PyOverflowError>(py),
                "expected OverflowError, got {err}"
            );
        });
    }

    #[test]
    fn day_time_decimal128_overflows_numpy_timedelta64_range() {
        Python::initialize();
        let context = ConversionContext::with_numpy(&Schema::empty()).unwrap();
        let nanos = (i64::MAX as i128 + 1) * 1_000_000;
        let array = decimal_nanos(nanos);
        let column = context
            .converter_from_column(&array, &day_time(146))
            .unwrap();

        Python::attach(|py| {
            let err = column.to_py(py, 0).unwrap_err();
            assert!(
                err.is_instance_of::<PyOverflowError>(py),
                "expected OverflowError, got {err}"
            );
        });
    }

    #[test]
    fn rejects_physical_mismatch_for_interval() {
        Python::initialize();
        let ctx = ConversionContext::new(&Schema::empty()).unwrap();
        let array: ArrayRef = Arc::new(Date32Array::from(vec![Some(0)]));

        for field_type in [year_month(0), day_time(146)] {
            let err = match ctx.converter_from_column(&array, &field_type) {
                Ok(_) => panic!("expected physical mismatch for {field_type:?}"),
                Err(err) => err,
            };
            Python::attach(|py| {
                assert!(
                    err.is_instance_of::<PyValueError>(py),
                    "expected PyValueError, got {err}"
                );
                let text = err.value(py).str().unwrap().to_string_lossy().into_owned();
                assert!(
                    text.contains("logical/physical type mismatch")
                        && text.contains(field_type.logical_type_name()),
                    "got {text}"
                );
            });
        }
    }
}
