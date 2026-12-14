use std::sync::Arc;

use std::ffi::c_longlong;

use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, Field};
use pyo3::exceptions::PyValueError;
use pyo3::ffi::PyLong_FromLongLong;
use pyo3::prelude::*;
use sf_types::{ReadArrowError, SnowflakeFixed};

use super::Column;
use super::decode::PyMaterializer;
use super::numpy::NumpyProvider;
use crate::arrow::converters::util::{IntColumn, IntColumn64, py_decimal_from_coeff_exp, py_none};
use crate::arrow::fixed_i64::decimal128_fits_i64;
use crate::arrow::plan::SnowflakeFieldType;
use crate::arrow::scaled_f64::scaled_f64;

pub(crate) struct NumberColumn<M> {
    values: IntColumn,
    materializer: M,
}

impl<M: PyMaterializer<SnowflakeFixed>> NumberColumn<M> {
    pub(crate) fn to_py<'py>(&self, py: Python<'py>, row: usize) -> PyResult<Bound<'py, PyAny>> {
        match self.values.get(row) {
            Ok(value) => self.materializer.materialize(py, value),
            Err(ReadArrowError::NullValue { .. }) => Ok(py_none(py)),
            Err(err) => Err(PyValueError::new_err(err.to_string())),
        }
    }
}

pub(crate) struct NumberI64Column {
    values: IntColumn64,
}

impl NumberI64Column {
    pub(crate) fn to_py<'py>(&self, py: Python<'py>, row: usize) -> PyResult<Bound<'py, PyAny>> {
        match self.values.get(row) {
            Ok(value) => py_long_from_i64(py, value),
            Err(ReadArrowError::NullValue { .. }) => Ok(py_none(py)),
            Err(err) => Err(PyValueError::new_err(err.to_string())),
        }
    }
}

fn py_long_from_i64<'py>(py: Python<'py>, value: i64) -> PyResult<Bound<'py, PyAny>> {
    // SAFETY: `PyLong_FromLongLong` returns a new reference, or NULL when allocation fails.
    // `from_owned_ptr_or_err` takes that reference and turns NULL into the current Python error.
    unsafe { Bound::from_owned_ptr_or_err(py, PyLong_FromLongLong(value as c_longlong)) }
}

pub(super) fn from_column(
    array: &ArrayRef,
    field_type: &SnowflakeFieldType,
    field: Option<&Field>,
    scale: i32,
    numpy: Arc<NumpyProvider>,
    use_numpy: bool,
    allow_decimal_narrowing: bool,
) -> PyResult<Column> {
    let is_integer = is_i64_width(array);
    if let DataType::Decimal128(_, actual_scale) = *array.data_type() {
        if i32::from(actual_scale) != scale {
            return Err(incompatible_scale(scale, actual_scale));
        }
    } else if is_integer
        && let Some(actual_scale) = field.and_then(|field| field.metadata().get("scale"))
        && actual_scale.parse::<i32>().ok() != Some(scale)
    {
        return Err(incompatible_scale(scale, actual_scale));
    }

    let use_i64_fast_path = scale == 0 && !use_numpy;
    if use_i64_fast_path && is_integer {
        return Ok(Column::NumberI64(NumberI64Column {
            values: IntColumn64::from_fixed(array, field_type)?,
        }));
    }
    let values = IntColumn::from_fixed(array, field_type)?;
    let can_narrow = match &values {
        IntColumn::Decimal128(array) => {
            allow_decimal_narrowing
                && (use_i64_fast_path || use_numpy)
                && decimal128_fits_i64(array)
        }
        _ => true,
    };
    if use_i64_fast_path
        && can_narrow
        && let IntColumn::Decimal128(array) = values
    {
        return Ok(Column::NumberI64(NumberI64Column {
            values: IntColumn64::NarrowedDecimal128(array),
        }));
    }
    if use_numpy && can_narrow {
        if scale == 0 {
            return Ok(Column::NumberNumpyInt(NumberColumn {
                values,
                materializer: NumberNumpyIntMaterializer { numpy },
            }));
        }
        return Ok(Column::NumberNumpyFloat(NumberColumn {
            values,
            materializer: NumberNumpyFloatMaterializer { scale, numpy },
        }));
    }
    Ok(Column::Number(NumberColumn {
        values,
        materializer: NumberMaterializer { scale },
    }))
}

fn incompatible_scale(expected: i32, actual: impl std::fmt::Display) -> PyErr {
    PyValueError::new_err(format!(
        "incompatible FIXED batch scale: expected {expected}, got {actual}"
    ))
}

fn is_i64_width(array: &ArrayRef) -> bool {
    matches!(
        array.data_type(),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
    )
}

pub(crate) struct NumberMaterializer {
    scale: i32,
}

impl PyMaterializer<SnowflakeFixed> for NumberMaterializer {
    // The C++ nanoarrow converters split FIXED the same way: scale 0 is a
    // Python int, scale > 0 is decimal.Decimal.
    fn materialize<'py>(&self, py: Python<'py>, value: i128) -> PyResult<Bound<'py, PyAny>> {
        if self.scale == 0 {
            return Ok(value.into_pyobject(py)?.into_any());
        }
        py_decimal_from_coeff_exp(py, value, -self.scale)
    }
}

pub(crate) struct NumberNumpyIntMaterializer {
    numpy: Arc<NumpyProvider>,
}

impl PyMaterializer<SnowflakeFixed> for NumberNumpyIntMaterializer {
    fn materialize<'py>(&self, py: Python<'py>, value: i128) -> PyResult<Bound<'py, PyAny>> {
        let value = i64::try_from(value)
            .map_err(|_| PyValueError::new_err("FIXED integer exceeds numpy.int64 range"))?;
        self.numpy.int64(py, value)
    }
}

pub(crate) struct NumberNumpyFloatMaterializer {
    scale: i32,
    numpy: Arc<NumpyProvider>,
}

impl PyMaterializer<SnowflakeFixed> for NumberNumpyFloatMaterializer {
    fn materialize<'py>(&self, py: Python<'py>, value: i128) -> PyResult<Bound<'py, PyAny>> {
        self.numpy.float64(py, scaled_f64(value, -self.scale))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow::array::{
        Array, ArrayRef, Decimal128Array, Float64Array, Int8Array, Int16Array, Int32Array,
        Int64Array,
    };
    use arrow::datatypes::{Field, Schema};
    use arrow::record_batch::RecordBatch;
    use pyo3::exceptions::PyValueError;
    use pyo3::prelude::*;
    use pyo3::types::{PyFloat, PyInt};

    use crate::arrow::converters::ConversionContext;
    use crate::arrow::converters::test_util::{
        assert_np_float64, assert_np_int64, assert_py_decimal, assert_py_int, assert_py_none,
    };
    use crate::arrow::plan::SnowflakeFieldType;

    fn number(scale: i32) -> SnowflakeFieldType {
        SnowflakeFieldType::Number {
            scale,
            decimal_narrowing: true,
        }
    }

    fn fixed_batch(array: impl Array + 'static, extra: &[(&str, &str)]) -> RecordBatch {
        let mut metadata = HashMap::from([("logicalType".to_string(), "FIXED".to_string())]);
        metadata.extend(extra.iter().map(|&(k, v)| (k.to_string(), v.to_string())));
        let field = Field::new("n", array.data_type().clone(), true).with_metadata(metadata);
        RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![Arc::new(array)]).unwrap()
    }

    #[test]
    fn decimal128_physical_scale_carries_over_to_later_integer_batches() {
        Python::initialize();
        let decimal = |scale| {
            Decimal128Array::from(vec![1234])
                .with_precision_and_scale(20, scale)
                .unwrap()
        };
        let first = fixed_batch(decimal(2), &[("precision", "20")]);
        let context = ConversionContext::new(first.schema_ref()).unwrap();
        let numpy = ConversionContext::with_numpy(first.schema_ref()).unwrap();

        Python::attach(|py| {
            let first = numpy.batch_converter(first).unwrap();
            let row = first.materialize_row(py, 0).unwrap();
            assert_py_decimal(&row.get_item(0).unwrap(), "12.34");

            let ints = fixed_batch(Int64Array::from(vec![1234]), &[]);
            let next = context.batch_converter(ints).unwrap();
            let row = next.materialize_row(py, 0).unwrap();
            assert_py_decimal(&row.get_item(0).unwrap(), "12.34");

            for batch in [
                fixed_batch(decimal(3), &[]),
                fixed_batch(Int64Array::from(vec![1234]), &[("scale", "3")]),
            ] {
                let error = context
                    .batch_converter(batch)
                    .err()
                    .expect("a later batch must use the planned coefficient scale");
                assert!(error.is_instance_of::<PyValueError>(py));
                assert!(
                    error
                        .to_string()
                        .contains("incompatible FIXED batch scale: expected 2, got 3")
                );
            }
        });
    }

    #[test]
    fn decimal128_rows_do_not_require_valid_precision_metadata() {
        Python::initialize();
        let values = Decimal128Array::from(vec![1234])
            .with_precision_and_scale(20, 2)
            .unwrap();
        Python::attach(|py| {
            for extra in [
                &[("scale", "2")][..],
                &[("scale", "2"), ("precision", "invalid")],
            ] {
                let batch = fixed_batch(values.clone(), extra);
                let context = ConversionContext::new(batch.schema_ref()).unwrap();
                let converter = context.batch_converter(batch).unwrap();
                let row = converter.materialize_row(py, 0).unwrap();
                assert_py_decimal(&row.get_item(0).unwrap(), "12.34");
            }
        });
    }

    #[test]
    fn scale0_int_widths_convert_to_python_int_with_nulls() {
        Python::initialize();
        let ctx = ConversionContext::new(&Schema::empty()).unwrap();

        let cases: Vec<(ArrayRef, i64, i64)> = vec![
            (
                Arc::new(Int8Array::from(vec![Some(i8::MIN), None, Some(i8::MAX)])),
                i8::MIN as i64,
                i8::MAX as i64,
            ),
            (
                Arc::new(Int16Array::from(vec![Some(i16::MIN), None, Some(i16::MAX)])),
                i16::MIN as i64,
                i16::MAX as i64,
            ),
            (
                Arc::new(Int32Array::from(vec![Some(i32::MIN), None, Some(i32::MAX)])),
                i32::MIN as i64,
                i32::MAX as i64,
            ),
            (
                Arc::new(Int64Array::from(vec![Some(i64::MIN), None, Some(i64::MAX)])),
                i64::MIN,
                i64::MAX,
            ),
        ];

        Python::attach(|py| {
            for (array, first, last) in cases {
                let column = ctx.converter_from_column(&array, &number(0)).unwrap();
                assert_py_int(&column.to_py(py, 0).unwrap(), first);
                assert_py_none(&column.to_py(py, 1).unwrap());
                assert_py_int(&column.to_py(py, 2).unwrap(), last);
            }
        });
    }

    #[test]
    fn scale0_decimal128_converts_to_python_int() {
        Python::initialize();
        let ctx = ConversionContext::new(&Schema::empty()).unwrap();

        let array: ArrayRef = Arc::new(
            Decimal128Array::from(vec![Some(0), None, Some(-1), Some(10_i128.pow(20))])
                .with_precision_and_scale(38, 0)
                .unwrap(),
        );
        let column = ctx.converter_from_column(&array, &number(0)).unwrap();

        Python::attach(|py| {
            assert_py_int(&column.to_py(py, 0).unwrap(), 0);
            assert_py_none(&column.to_py(py, 1).unwrap());
            assert_py_int(&column.to_py(py, 2).unwrap(), -1);
            let big = column.to_py(py, 3).unwrap();
            assert!(
                big.is_instance_of::<PyInt>(),
                "expected Python int for large Decimal128, got {}",
                big.get_type().name().unwrap()
            );
            assert_eq!(big.str().unwrap().to_string(), "100000000000000000000");
        });
    }

    #[test]
    fn scale_gt0_int_widths_convert_to_python_decimal() {
        Python::initialize();
        let ctx = ConversionContext::new(&Schema::empty()).unwrap();

        let cases: Vec<(ArrayRef, &str, &str)> = vec![
            (
                Arc::new(Int8Array::from(vec![Some(12), None, Some(-12)])),
                "0.12",
                "-0.12",
            ),
            (
                Arc::new(Int16Array::from(vec![Some(12), None, Some(-12)])),
                "0.12",
                "-0.12",
            ),
            (
                Arc::new(Int32Array::from(vec![Some(12), None, Some(-12)])),
                "0.12",
                "-0.12",
            ),
            (
                Arc::new(Int64Array::from(vec![Some(123), None, Some(-123)])),
                "1.23",
                "-1.23",
            ),
        ];

        Python::attach(|py| {
            for (array, first, neg) in cases {
                let column = ctx.converter_from_column(&array, &number(2)).unwrap();
                assert_py_decimal(&column.to_py(py, 0).unwrap(), first);
                assert_py_none(&column.to_py(py, 1).unwrap());
                assert_py_decimal(&column.to_py(py, 2).unwrap(), neg);
            }
        });
    }

    #[test]
    fn scale_gt0_decimal128_converts_to_python_decimal() {
        Python::initialize();
        let ctx = ConversionContext::new(&Schema::empty()).unwrap();

        let array: ArrayRef = Arc::new(
            Decimal128Array::from(vec![Some(123), None, Some(-150), Some(10_i128.pow(20) + 5)])
                .with_precision_and_scale(38, 2)
                .unwrap(),
        );
        let column = ctx.converter_from_column(&array, &number(2)).unwrap();

        Python::attach(|py| {
            assert_py_decimal(&column.to_py(py, 0).unwrap(), "1.23");
            assert_py_none(&column.to_py(py, 1).unwrap());
            assert_py_decimal(&column.to_py(py, 2).unwrap(), "-1.50");
            let big = column.to_py(py, 3).unwrap();
            assert_eq!(big.get_type().name().unwrap(), "Decimal");
            assert_py_decimal(&big, "1000000000000000000.05");
        });
    }

    #[test]
    fn scale_gt0_decimal128_preserves_38_digits_under_default_decimal_precision() {
        Python::initialize();
        let ctx = ConversionContext::new(&Schema::empty()).unwrap();
        let unscaled = 12345678901234567890123456789012345678_i128;
        let array: ArrayRef = Arc::new(
            Decimal128Array::from(vec![Some(unscaled)])
                .with_precision_and_scale(38, 2)
                .unwrap(),
        );
        let column = ctx.converter_from_column(&array, &number(2)).unwrap();

        Python::attach(|py| {
            py.import("decimal")
                .unwrap()
                .getattr("getcontext")
                .unwrap()
                .call0()
                .unwrap()
                .setattr("prec", 28)
                .unwrap();
            assert_py_decimal(
                &column.to_py(py, 0).unwrap(),
                "123456789012345678901234567890123456.78",
            );
        });
    }

    #[test]
    fn scale_gt0_keeps_trailing_zeros_as_decimal_not_int_or_float() {
        Python::initialize();
        let ctx = ConversionContext::new(&Schema::empty()).unwrap();

        let array: ArrayRef = Arc::new(Int64Array::from(vec![Some(100)]));
        let column = ctx.converter_from_column(&array, &number(2)).unwrap();

        Python::attach(|py| {
            let value = column.to_py(py, 0).unwrap();
            assert_eq!(value.get_type().name().unwrap(), "Decimal");
            assert!(!value.is_instance_of::<PyInt>());
            assert!(!value.is_instance_of::<PyFloat>());
            assert_py_decimal(&value, "1.00");
        });
    }

    #[test]
    fn rejects_physical_mismatch_for_fixed() {
        Python::initialize();
        let ctx = ConversionContext::new(&Schema::empty()).unwrap();
        let array: ArrayRef = Arc::new(Float64Array::from(vec![Some(1.0)]));
        let err = match ctx.converter_from_column(&array, &number(0)) {
            Ok(_) => panic!("expected physical mismatch for Float64 FIXED"),
            Err(err) => err,
        };
        Python::attach(|py| {
            assert!(
                err.is_instance_of::<PyValueError>(py),
                "expected PyValueError, got {err}"
            );
            let text = err.value(py).str().unwrap().to_string_lossy().into_owned();
            assert!(
                text.contains("logical/physical type mismatch") && text.contains("FIXED"),
                "got {text}"
            );
        });
    }

    #[test]
    fn scale0_int_widths_convert_to_numpy_int64_with_nulls() {
        Python::initialize();
        let context = ConversionContext::with_numpy(&Schema::empty()).unwrap();

        let cases: Vec<(ArrayRef, i64, i64)> = vec![
            (
                Arc::new(Int8Array::from(vec![Some(i8::MIN), None, Some(i8::MAX)])),
                i8::MIN as i64,
                i8::MAX as i64,
            ),
            (
                Arc::new(Int16Array::from(vec![Some(i16::MIN), None, Some(i16::MAX)])),
                i16::MIN as i64,
                i16::MAX as i64,
            ),
            (
                Arc::new(Int32Array::from(vec![Some(i32::MIN), None, Some(i32::MAX)])),
                i32::MIN as i64,
                i32::MAX as i64,
            ),
            (
                Arc::new(Int64Array::from(vec![Some(i64::MIN), None, Some(i64::MAX)])),
                i64::MIN,
                i64::MAX,
            ),
        ];

        Python::attach(|py| {
            for (array, first, last) in cases {
                let column = context.converter_from_column(&array, &number(0)).unwrap();
                assert_np_int64(&column.to_py(py, 0).unwrap(), first);
                assert_py_none(&column.to_py(py, 1).unwrap());
                assert_np_int64(&column.to_py(py, 2).unwrap(), last);
            }
        });
    }

    #[test]
    fn scale0_decimal128_stays_python_int_with_numpy() {
        Python::initialize();
        let context = ConversionContext::with_numpy(&Schema::empty()).unwrap();

        let array: ArrayRef = Arc::new(
            Decimal128Array::from(vec![Some(0), None, Some(10_i128.pow(20))])
                .with_precision_and_scale(38, 0)
                .unwrap(),
        );
        let column = context.converter_from_column(&array, &number(0)).unwrap();

        Python::attach(|py| {
            assert_py_int(&column.to_py(py, 0).unwrap(), 0);
            assert_py_none(&column.to_py(py, 1).unwrap());
            let big = column.to_py(py, 2).unwrap();
            assert!(
                big.is_instance_of::<PyInt>(),
                "expected Python int for Decimal128 with numpy, got {}",
                big.get_type().name().unwrap()
            );
            assert_eq!(big.str().unwrap().to_string(), "100000000000000000000");
        });
    }

    #[test]
    fn scale_gt0_int_widths_convert_to_numpy_float64() {
        Python::initialize();
        let context = ConversionContext::with_numpy(&Schema::empty()).unwrap();
        let array: ArrayRef = Arc::new(Int64Array::from(vec![Some(123), None, Some(-123)]));
        let column = context.converter_from_column(&array, &number(2)).unwrap();

        Python::attach(|py| {
            assert_np_float64(&column.to_py(py, 0).unwrap(), 1.23);
            assert_py_none(&column.to_py(py, 1).unwrap());
            assert_np_float64(&column.to_py(py, 2).unwrap(), -1.23);
        });
    }

    #[test]
    fn in_range_decimal128_matches_int64_with_and_without_numpy() {
        Python::initialize();
        let schema = Schema::empty();
        let ints = vec![Some(i64::MIN), Some(123), None, Some(i64::MAX)];
        let integer: ArrayRef = Arc::new(Int64Array::from(ints.clone()));

        Python::attach(|py| {
            for context in [
                ConversionContext::new(&schema).unwrap(),
                ConversionContext::with_numpy(&schema).unwrap(),
            ] {
                for scale in [0, 5] {
                    let decimal: ArrayRef = Arc::new(
                        Decimal128Array::from(
                            ints.iter().map(|n| n.map(i128::from)).collect::<Vec<_>>(),
                        )
                        .with_precision_and_scale(20, scale)
                        .unwrap(),
                    );
                    let field_type = number(i32::from(scale));
                    let expected = context
                        .converter_from_column(&integer, &field_type)
                        .unwrap();
                    let actual = context
                        .converter_from_column(&decimal, &field_type)
                        .unwrap();
                    for row in 0..ints.len() {
                        let expected = expected.to_py(py, row).unwrap();
                        let actual = actual.to_py(py, row).unwrap();
                        assert!(actual.get_type().is(expected.get_type()));
                        assert!(actual.eq(&expected).unwrap());
                    }
                }
            }
        });
    }

    #[test]
    fn scale_gt0_out_of_range_decimal128_stays_python_decimal_with_numpy() {
        Python::initialize();
        let context = ConversionContext::with_numpy(&Schema::empty()).unwrap();
        let array: ArrayRef = Arc::new(
            Decimal128Array::from(vec![Some(123), None, Some(i128::from(i64::MIN) - 1)])
                .with_precision_and_scale(20, 2)
                .unwrap(),
        );
        let column = context.converter_from_column(&array, &number(2)).unwrap();

        Python::attach(|py| {
            assert_py_decimal(&column.to_py(py, 0).unwrap(), "1.23");
            assert_py_none(&column.to_py(py, 1).unwrap());
            assert_py_decimal(&column.to_py(py, 2).unwrap(), "-92233720368547758.09");
        });
    }

    #[test]
    fn scaled_numpy_float64_is_correctly_rounded() {
        Python::initialize();
        let context = ConversionContext::with_numpy(&Schema::empty()).unwrap();
        let array: ArrayRef = Arc::new(Int64Array::from(vec![Some(123456789012345678_i64)]));
        let column = context.converter_from_column(&array, &number(3)).unwrap();

        // 123456789012345.678 rounds to 123456789012345.67; `unscaled as f64 / 1e3`
        // rounds twice and lands on 123456789012345.69.
        Python::attach(|py| {
            assert_np_float64(&column.to_py(py, 0).unwrap(), 123456789012345.67);
        });
    }
}
