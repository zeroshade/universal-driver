use std::sync::Mutex;

use arrow::array::{Array, StructArray};
use arrow::datatypes::{Schema, SchemaRef};
use arrow::ffi::{FFI_ArrowSchema, to_ffi};
use arrow::record_batch::RecordBatch;
use pyo3::exceptions::{PyRuntimeError, PyStopIteration};
use pyo3::prelude::*;
use pyo3::types::{PyList, PyType};
use sf_core::utils::sync::MutexRecoverExt;

use super::table::TableConverter;
use crate::arrow::error::{PlanError, StreamError, wrap_row_conversion};
use crate::arrow::stream::RowStream;

const COLLECTION_FAILED: &str = "An earlier Arrow batch collection failed";

#[derive(Debug)]
enum TakeError {
    Stream(StreamError),
    Plan(PlanError),
}

impl From<StreamError> for TakeError {
    fn from(error: StreamError) -> Self {
        Self::Stream(error)
    }
}

impl From<PlanError> for TakeError {
    fn from(error: PlanError) -> Self {
        Self::Plan(error)
    }
}

impl std::fmt::Display for TakeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stream(error) => write!(f, "{error}"),
            Self::Plan(error) => write!(f, "{error}"),
        }
    }
}

impl From<TakeError> for PyErr {
    fn from(error: TakeError) -> Self {
        match error {
            TakeError::Stream(error) => error.into(),
            TakeError::Plan(error) => error.into(),
        }
    }
}

struct PyArrowTypes {
    record_batch: Py<PyAny>,
    schema: Py<PyAny>,
}

impl PyArrowTypes {
    fn import(py: Python<'_>) -> PyResult<Self> {
        let pyarrow = py.import("pyarrow")?;
        Ok(Self {
            record_batch: pyarrow.getattr("RecordBatch")?.unbind(),
            schema: pyarrow.getattr("Schema")?.unbind(),
        })
    }
}

#[pyclass(name = "ArrowStreamTableIterator")]
pub struct ArrowStreamTableIterator {
    stream: Mutex<RowStream>,
    converter: TableConverter,
    wire_schema: SchemaRef,
    pyarrow: Option<PyArrowTypes>,
    converted_schema: Option<Py<PyAny>>,
    collection_failed: bool,
}

#[pymethods]
impl ArrowStreamTableIterator {
    #[new]
    #[pyo3(signature = (
        stream_ptr,
        session_timezone=None,
        number_to_decimal=false,
        force_microsecond_precision=false
    ))]
    pub(crate) fn new(
        _py: Python<'_>,
        stream_ptr: i64,
        session_timezone: Option<String>,
        number_to_decimal: bool,
        force_microsecond_precision: bool,
    ) -> PyResult<Self> {
        Ok(Self::from_stream(
            RowStream::from_stream_ptr(stream_ptr)?,
            session_timezone,
            number_to_decimal,
            force_microsecond_precision,
        ))
    }

    #[classmethod]
    #[pyo3(signature = (
        handle_id,
        handle_magic,
        session_timezone=None,
        number_to_decimal=false,
        force_microsecond_precision=false
    ))]
    fn from_result_set(
        _cls: &Bound<'_, PyType>,
        py: Python<'_>,
        handle_id: i64,
        handle_magic: i64,
        session_timezone: Option<String>,
        number_to_decimal: bool,
        force_microsecond_precision: bool,
    ) -> PyResult<Self> {
        Ok(Self::from_stream(
            RowStream::from_result_set(py, handle_id, handle_magic)?,
            session_timezone,
            number_to_decimal,
            force_microsecond_precision,
        ))
    }

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.next_batch(py)
            .map_err(|err| wrap_row_conversion(py, err))
    }

    fn collect_batches<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        self.all_batches(py)
            .map_err(|err| wrap_row_conversion(py, err))
    }

    fn _mark_collection_failed(&mut self) {
        self.collection_failed = true;
    }

    fn get_converted_schema(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.converted_schema(py)
            .map_err(|err| wrap_row_conversion(py, err))
    }
}

impl ArrowStreamTableIterator {
    fn from_stream(
        stream: RowStream,
        session_timezone: Option<String>,
        number_to_decimal: bool,
        force_microsecond_precision: bool,
    ) -> Self {
        Self {
            wire_schema: stream.schema(),
            stream: Mutex::new(stream),
            converter: TableConverter::new(
                number_to_decimal,
                force_microsecond_precision,
                session_timezone,
            ),
            pyarrow: None,
            converted_schema: None,
            collection_failed: false,
        }
    }

    fn pyarrow(&mut self, py: Python<'_>) -> PyResult<&PyArrowTypes> {
        if self.pyarrow.is_none() {
            self.pyarrow = Some(PyArrowTypes::import(py)?);
        }
        Ok(self.pyarrow.as_ref().expect("imported above"))
    }

    fn take_converted_batch(&mut self) -> Result<Option<RecordBatch>, TakeError> {
        let Some(batch) = self.stream.lock_recover().load_next_batch()? else {
            return Ok(None);
        };
        Ok(Some(self.converter.convert_batch(batch)?))
    }

    fn next_batch(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.check_collection_failure()?;
        let converted = py.detach(|| self.take_converted_batch())?;
        let Some(converted) = converted else {
            return Err(PyStopIteration::new_err(()));
        };
        let types = self.pyarrow(py)?;
        export_record_batch(py, types, converted)
    }

    fn take_converted_batches(&mut self) -> Result<Vec<RecordBatch>, TakeError> {
        let mut stream = self.stream.lock_recover();
        let batches = std::iter::from_fn(|| {
            stream
                .load_next_batch()
                .map_err(TakeError::from)
                .transpose()
        });
        self.converter
            .convert_collected_batches(&self.wire_schema, batches)
    }

    fn check_collection_failure(&self) -> PyResult<()> {
        if self.collection_failed {
            return Err(PyRuntimeError::new_err(COLLECTION_FAILED));
        }
        Ok(())
    }

    fn all_batches<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        self.check_collection_failure()?;
        // Once the reader advances, no error path can recover the consumed prefix.
        self.collection_failed = true;
        let batches = py.detach(|| self.take_converted_batches())?;
        let exported = if batches.is_empty() {
            Vec::new()
        } else {
            let types = self.pyarrow(py)?;
            batches
                .into_iter()
                .map(|batch| export_record_batch(py, types, batch))
                .collect::<PyResult<_>>()?
        };
        let result = PyList::new(py, exported)?;
        self.collection_failed = false;
        Ok(result)
    }

    fn converted_schema(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        if let Some(schema) = &self.converted_schema {
            return Ok(schema.clone_ref(py));
        }
        let schema = self
            .converter
            .convert_schema(Schema::clone(self.wire_schema.as_ref()))?;
        let types = self.pyarrow(py)?;
        let imported = export_schema(py, types, &schema)?;
        self.converted_schema = Some(imported.clone_ref(py));
        Ok(imported)
    }
}

fn export_record_batch(
    py: Python<'_>,
    types: &PyArrowTypes,
    batch: RecordBatch,
) -> PyResult<Py<PyAny>> {
    let data = StructArray::from(batch).into_data();
    let (ffi_array, ffi_schema) = to_ffi(&data).map_err(ffi_error)?;
    let imported = types.record_batch.bind(py).call_method1(
        "_import_from_c",
        (ptr_to_usize(&ffi_array), ptr_to_usize(&ffi_schema)),
    )?;
    std::mem::forget(ffi_array);
    std::mem::forget(ffi_schema);
    Ok(imported.unbind())
}

fn export_schema(py: Python<'_>, types: &PyArrowTypes, schema: &Schema) -> PyResult<Py<PyAny>> {
    let ffi_schema = FFI_ArrowSchema::try_from(schema).map_err(ffi_error)?;
    let imported = types
        .schema
        .bind(py)
        .call_method1("_import_from_c", (ptr_to_usize(&ffi_schema),))?;
    std::mem::forget(ffi_schema);
    Ok(imported.unbind())
}

fn ptr_to_usize<T>(value: &T) -> usize {
    value as *const T as usize
}

fn ffi_error(err: arrow::error::ArrowError) -> PyErr {
    PyRuntimeError::new_err(err.to_string())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow::array::{
        ArrayRef, AsArray, Decimal128Array, Int16Array, Int32Array, Int64Array,
        RecordBatchIterator, StringArray, StructArray,
    };
    use arrow::buffer::NullBuffer;
    use arrow::compute::concat_batches;
    use arrow::datatypes::{DataType, Decimal128Type, Field, Int64Type, Schema, TimeUnit};
    use arrow::error::ArrowError;
    use arrow::record_batch::RecordBatch;
    use pyo3::exceptions::PyStopIteration;

    use super::*;
    use crate::arrow::test_support::stream_ptr_from_batches;

    const EPOCH_2024: i64 = 1_705_314_600;
    const EPOCH_YEAR_9999: i64 = 253_402_300_799;

    fn metadata(logical: &str, extra: &[(&str, &str)]) -> HashMap<String, String> {
        let mut map = HashMap::from([("logicalType".to_string(), logical.to_string())]);
        for (key, value) in extra {
            map.insert((*key).to_string(), (*value).to_string());
        }
        map
    }

    fn new_iterator(stream_ptr: i64) -> ArrowStreamTableIterator {
        Python::attach(|py| {
            ArrowStreamTableIterator::new(py, stream_ptr, None, false, false).unwrap()
        })
    }

    fn ntz_struct_field(scale: &str) -> Field {
        Field::new(
            "ts",
            DataType::Struct(
                vec![
                    Field::new("epoch", DataType::Int64, true),
                    Field::new("fraction", DataType::Int32, true),
                ]
                .into(),
            ),
            true,
        )
        .with_metadata(metadata("TIMESTAMP_NTZ", &[("scale", scale)]))
    }

    fn ntz_struct(epochs: Vec<Option<i64>>, fractions: Vec<Option<i32>>) -> StructArray {
        let nulls: Vec<bool> = epochs.iter().map(Option::is_some).collect();
        StructArray::try_new(
            vec![
                Field::new("epoch", DataType::Int64, true),
                Field::new("fraction", DataType::Int32, true),
            ]
            .into(),
            vec![
                Arc::new(Int64Array::from(epochs)),
                Arc::new(Int32Array::from(fractions)),
            ],
            Some(NullBuffer::from(nulls)),
        )
        .unwrap()
    }

    fn ntz_batch(epochs: Vec<Option<i64>>, fractions: Vec<Option<i32>>) -> RecordBatch {
        let array = ntz_struct(epochs, fractions);
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![ntz_struct_field("9")])),
            vec![Arc::new(array)],
        )
        .unwrap()
    }

    fn converted_type(batch: &RecordBatch) -> DataType {
        batch.schema().field(0).data_type().clone()
    }

    fn fixed_decimal_batch(coefficient: i128, scale: i8) -> RecordBatch {
        let column = Decimal128Array::from(vec![coefficient])
            .with_precision_and_scale(38, scale)
            .unwrap();
        let field = Field::new("number", column.data_type().clone(), true).with_metadata(metadata(
            "FIXED",
            &[("scale", &scale.to_string()), ("precision", "38")],
        ));
        RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![Arc::new(column)]).unwrap()
    }

    #[test]
    fn constructs_without_preloading_or_converting() {
        Python::initialize();
        let schema = Arc::new(Schema::new(vec![ntz_struct_field("9")]));
        let batch = ntz_batch(vec![Some(EPOCH_2024)], vec![Some(1)]);
        let mut iterator = new_iterator(stream_ptr_from_batches(vec![batch], schema));
        assert!(iterator.converted_schema.is_none());
        assert!(iterator.pyarrow.is_none());

        let first = iterator.take_converted_batch().unwrap().unwrap();
        assert_eq!(
            converted_type(&first),
            DataType::Timestamp(TimeUnit::Nanosecond, None)
        );
        assert!(iterator.converted_schema.is_none());
        assert!(iterator.pyarrow.is_none());
    }

    #[test]
    fn empty_stream_stops_and_still_converts_schema() {
        Python::initialize();
        let schema = Arc::new(Schema::new(vec![
            Field::new("t", DataType::Int64, true)
                .with_metadata(metadata("TIME", &[("scale", "9")])),
        ]));
        let mut iterator = new_iterator(stream_ptr_from_batches(vec![], schema));

        Python::attach(|py| {
            let err = iterator.__next__(py).unwrap_err();
            assert!(err.is_instance_of::<PyStopIteration>(py));
        });

        let converted = iterator
            .converter
            .convert_schema(Schema::clone(iterator.wire_schema.as_ref()))
            .unwrap();
        assert_eq!(
            converted.field(0).data_type(),
            &DataType::Time64(TimeUnit::Microsecond)
        );
    }

    #[test]
    fn decfloat_constructs_and_fails_on_convert() {
        Python::initialize();
        let schema = Arc::new(Schema::new(vec![
            Field::new("d", DataType::Utf8, true).with_metadata(metadata("DECFLOAT", &[])),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec![Some("1E0")]))],
        )
        .unwrap();
        let mut iterator = new_iterator(stream_ptr_from_batches(vec![batch], schema));
        assert!(iterator.converted_schema.is_none());

        let schema_err = iterator
            .converter
            .convert_schema(Schema::clone(iterator.wire_schema.as_ref()))
            .unwrap_err();
        assert!(
            schema_err
                .to_string()
                .contains("unsupported Snowflake type: DECFLOAT")
        );
        let next_err = iterator.take_converted_batch().unwrap_err();
        assert!(
            next_err
                .to_string()
                .contains("unsupported Snowflake type: DECFLOAT")
        );
    }

    #[test]
    fn collection_unifies_native_integer_and_decimal_batches_in_either_order() {
        let wide_value = i128::from(i64::MAX) + 1;
        let interval = metadata("INTERVAL_DAY_TIME", &[("precision", "146"), ("scale", "9")]);
        let unscaled = metadata("FIXED", &[("precision", "38"), ("scale", "0")]);
        let make_batch = |number: ArrayRef, nanos: ArrayRef, small: ArrayRef, byte_length: &str| {
            let fixed = metadata(
                "FIXED",
                &[
                    ("precision", "38"),
                    ("scale", "2"),
                    ("byteLength", byte_length),
                ],
            );
            let schema = Schema::new(vec![
                Field::new("number", number.data_type().clone(), true).with_metadata(fixed),
                Field::new("interval", nanos.data_type().clone(), true)
                    .with_metadata(interval.clone()),
                Field::new("small", small.data_type().clone(), true)
                    .with_metadata(unscaled.clone()),
            ]);
            RecordBatch::try_new(Arc::new(schema), vec![number, nanos, small]).unwrap()
        };
        let integer = make_batch(
            Arc::new(Int16Array::from(vec![Some(-12345), None])),
            Arc::new(Int64Array::from(vec![Some(-1234), None])),
            Arc::new(Int32Array::from(vec![Some(1), None])),
            "2",
        );
        let decimal = make_batch(
            Arc::new(
                Decimal128Array::from(vec![wide_value])
                    .with_precision_and_scale(38, 2)
                    .unwrap(),
            ),
            Arc::new(
                Decimal128Array::from(vec![wide_value])
                    .with_precision_and_scale(38, 0)
                    .unwrap(),
            ),
            Arc::new(
                Decimal128Array::from(vec![3])
                    .with_precision_and_scale(38, 0)
                    .unwrap(),
            ),
            "16",
        );
        let initial = make_batch(
            Arc::new(Int64Array::from(Vec::<i64>::new())),
            Arc::new(Int64Array::from(Vec::<i64>::new())),
            Arc::new(Int64Array::from(Vec::<i64>::new())),
            "8",
        );
        for wide_first in [false, true] {
            let mut batches = [integer.clone(), decimal.clone()];
            if wide_first {
                batches.swap(0, 1);
            }
            let reader = RecordBatchIterator::new(
                std::iter::once(initial.clone()).chain(batches).map(Ok),
                initial.schema(),
            );
            let mut iterator = ArrowStreamTableIterator::from_stream(
                RowStream::from_reader(Box::new(reader)),
                None,
                false,
                false,
            );

            let converted = iterator.take_converted_batches().unwrap();
            let expected_schema = Arc::new(Schema::new(vec![
                decimal.schema().field(0).clone(),
                decimal.schema().field(1).clone(),
                decimal
                    .schema()
                    .field(2)
                    .clone()
                    .with_data_type(DataType::Int64),
            ]));
            for batch in &converted {
                assert_eq!(batch.schema(), expected_schema);
            }
            let combined = concat_batches(&expected_schema, &converted).unwrap();
            for (index, small) in [-12345, -1234].into_iter().enumerate() {
                let expected = if wide_first {
                    vec![Some(wide_value), Some(small), None]
                } else {
                    vec![Some(small), None, Some(wide_value)]
                };
                assert_eq!(
                    combined
                        .column(index)
                        .as_primitive::<Decimal128Type>()
                        .iter()
                        .collect::<Vec<_>>(),
                    expected
                );
            }
            let expected = if wide_first {
                vec![Some(3), Some(1), None]
            } else {
                vec![Some(1), None, Some(3)]
            };
            assert_eq!(
                combined
                    .column(2)
                    .as_primitive::<Int64Type>()
                    .iter()
                    .collect::<Vec<_>>(),
                expected
            );
        }
    }

    #[test]
    fn nullable_unscaled_fixed_keeps_exact_coefficients_within_and_across_batches() {
        let limit = 1_i64 << 53;
        let values = [Some(limit + 1), None, Some(-limit - 1)];
        let exact = values.map(|n| n.map(i128::from));
        let make = |column: ArrayRef| {
            let field = Field::new("n", column.data_type().clone(), true)
                .with_metadata(metadata("FIXED", &[("precision", "20"), ("scale", "0")]));
            RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![column]).unwrap()
        };
        let decimal = |values: Vec<Option<i128>>| {
            Arc::new(
                Decimal128Array::from(values)
                    .with_precision_and_scale(38, 0)
                    .unwrap(),
            ) as ArrayRef
        };
        let assert_exact = |batch: &RecordBatch, expected: &[Option<i128>]| {
            assert_eq!(converted_type(batch), DataType::Decimal128(20, 0));
            assert_eq!(
                batch
                    .column(0)
                    .as_primitive::<Decimal128Type>()
                    .iter()
                    .collect::<Vec<_>>(),
                expected
            );
        };
        let converter = TableConverter::new(false, false, None);

        for batch in [
            make(Arc::new(Int64Array::from(values.to_vec()))),
            make(decimal(exact.to_vec())),
        ] {
            assert_exact(&converter.convert_batch(batch).unwrap(), &exact);
        }

        let null = make(Arc::new(Int32Array::new_null(1)));
        for batch in [
            make(Arc::new(Int64Array::from(vec![limit + 1, -limit - 1]))),
            make(decimal(vec![exact[0], exact[2]])),
        ] {
            let converted = converter
                .convert_collected_batches::<PlanError>(
                    null.schema_ref(),
                    [Ok(null.clone()), Ok(batch)],
                )
                .unwrap();
            assert_eq!(converted[0].schema(), converted[1].schema());
            assert_exact(&converted[0], &[None]);
            assert_exact(&converted[1], &[exact[0], exact[2]]);
        }

        for values in [vec![Some(limit + 1)], vec![Some(-limit), None, Some(limit)]] {
            let batch = make(Arc::new(Int64Array::from(values)));
            assert_eq!(converter.convert_batch(batch.clone()).unwrap(), batch);
            assert_eq!(
                converter
                    .convert_collected_batches::<PlanError>(batch.schema_ref(), [Ok(batch.clone())])
                    .unwrap(),
                [batch]
            );
        }
    }

    #[test]
    fn collection_rejects_incompatible_fields_before_applying_exact_width() {
        let wide = fixed_decimal_batch(i128::from(i64::MAX) + 1, 2);
        let field = wide
            .schema_ref()
            .field(0)
            .clone()
            .with_data_type(DataType::Int64);
        let converter = TableConverter::new(false, false, None);

        for field in [
            field.clone().with_name("unrelated"),
            field
                .clone()
                .with_metadata(metadata("TIME", &[("scale", "2")])),
            field.clone().with_nullable(false),
            field.with_metadata(metadata("FIXED", &[("scale", "2"), ("precision", "37")])),
        ] {
            let unrelated = RecordBatch::try_new(
                Arc::new(Schema::new(vec![field])),
                vec![Arc::new(Int64Array::from(vec![12345]))],
            )
            .unwrap();
            let error = converter
                .convert_collected_batches::<PlanError>(
                    wide.schema_ref(),
                    [Ok(wide.clone()), Ok(unrelated)],
                )
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("incompatible Arrow batch field metadata at column 0"),
                "{error}"
            );
        }
    }

    #[test]
    fn collection_accepts_the_widths_another_type_converter_takes() {
        // TIME(3) converts from Int32 and from Int64 to the same output type.
        let time = |data_type: DataType, column: arrow::array::ArrayRef| {
            let field =
                Field::new("t", data_type, true).with_metadata(metadata("TIME", &[("scale", "3")]));
            RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![column]).unwrap()
        };
        let narrow = time(
            DataType::Int32,
            Arc::new(arrow::array::Int32Array::from(vec![1_000])),
        );
        let wide = time(DataType::Int64, Arc::new(Int64Array::from(vec![2_000])));
        let converter = TableConverter::new(false, false, None);

        let batches = converter
            .convert_collected_batches::<PlanError>(
                narrow.schema_ref(),
                [Ok(narrow.clone()), Ok(wide)],
            )
            .unwrap();

        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].schema(), batches[1].schema());
    }

    #[test]
    fn collection_checks_first_non_empty_batch_against_wire_schema() {
        let coefficient = i128::from(i64::MAX) + 1;
        let matching = fixed_decimal_batch(coefficient, 2);
        let collect = |batch| {
            let schema = matching.schema();
            let reader = RecordBatchIterator::new(
                [Ok(RecordBatch::new_empty(Arc::clone(&schema))), Ok(batch)],
                schema,
            );
            ArrowStreamTableIterator::from_stream(
                RowStream::from_reader(Box::new(reader)),
                None,
                false,
                false,
            )
            .take_converted_batches()
        };

        let error = collect(fixed_decimal_batch(coefficient, 3)).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("incompatible Arrow batch field metadata at column 0"),
            "{error}"
        );
        assert_eq!(collect(matching.clone()).unwrap(), vec![matching]);
    }

    #[test]
    fn collection_rejects_scale_changes_in_narrow_decimal_batches() {
        let first = fixed_decimal_batch(12345, 2);
        let schema = first.schema();
        let converter = TableConverter::new(true, false, None);
        let error = converter
            .convert_collected_batches::<PlanError>(
                &schema,
                [Ok(first), Ok(fixed_decimal_batch(67890, 3))],
            )
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("incompatible Arrow batch field metadata at column 0"),
            "{error}"
        );
    }

    #[test]
    fn collection_rejects_scale_changes_without_exposing_coefficients() {
        let coefficient = 123_456_789_012_345_678_901_234_567_890_i128;
        let first = fixed_decimal_batch(coefficient, 0);
        let schema = first.schema();
        let converter = TableConverter::new(false, false, None);
        let error = converter
            .convert_collected_batches::<PlanError>(
                &schema,
                [Ok(first), Ok(fixed_decimal_batch(1, 38))],
            )
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("incompatible Arrow batch field metadata at column 0"),
            "{error}"
        );
        assert!(!error.contains(&coefficient.to_string()), "{error}");
    }

    #[test]
    fn collection_reports_the_first_bad_batch_without_reading_past_it() {
        let collect = |schema, batch| {
            let reader = RecordBatchIterator::new(
                [
                    Ok(batch),
                    Err(ArrowError::ExternalError("unread batch".into())),
                ],
                schema,
            );
            ArrowStreamTableIterator::from_stream(
                RowStream::from_reader(Box::new(reader)),
                None,
                false,
                false,
            )
            .take_converted_batches()
            .unwrap_err()
        };

        for with_width_resolution in [false, true] {
            let mut fields = Vec::new();
            let mut columns: Vec<ArrayRef> = Vec::new();
            if with_width_resolution {
                let number = fixed_decimal_batch(1234, 2);
                fields.push(number.schema_ref().field(0).clone());
                columns.push(Arc::clone(number.column(0)));
            }
            fields.push(
                Field::new("d", DataType::Utf8, true).with_metadata(metadata("DECFLOAT", &[])),
            );
            columns.push(Arc::new(StringArray::from(vec!["1E0"])));
            let schema = Arc::new(Schema::new(fields));
            let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
            let error = collect(schema, batch);
            assert!(matches!(
                error,
                TakeError::Plan(PlanError::UnsupportedSnowflakeType { .. })
            ));
        }

        let schema = fixed_decimal_batch(1234, 2).schema();
        let error = collect(schema, fixed_decimal_batch(1234, 3));
        assert!(
            error
                .to_string()
                .contains("incompatible Arrow batch field metadata at column 0")
        );

        let schema = Arc::new(Schema::new(vec![
            Field::new("t", DataType::Int64, true)
                .with_metadata(metadata("TIME", &[("scale", "0")])),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![i64::MAX]))],
        )
        .unwrap();
        let error = collect(schema, batch);
        assert!(matches!(
            error,
            TakeError::Plan(PlanError::TimeDoesNotFit { .. })
        ));
    }

    #[test]
    fn collection_conversion_failure_permanently_fails_iterator() {
        Python::initialize();
        let schema = Arc::new(Schema::new(vec![
            Field::new("d", DataType::Utf8, true).with_metadata(metadata("DECFLOAT", &[])),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec![Some("1E0")]))],
        )
        .unwrap();
        let mut iterator = new_iterator(stream_ptr_from_batches(vec![batch], schema));

        Python::attach(|py| {
            let error = iterator.collect_batches(py).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("unsupported Snowflake type: DECFLOAT")
            );
            let retry_error = iterator.collect_batches(py).unwrap_err();
            let next_error = iterator.__next__(py).unwrap_err();
            assert!(retry_error.to_string().contains(COLLECTION_FAILED));
            assert!(next_error.to_string().contains(COLLECTION_FAILED));
        });
    }

    #[test]
    fn two_batches_convert_timestamp_units_independently() {
        Python::initialize();
        let schema = Arc::new(Schema::new(vec![ntz_struct_field("9")]));
        let in_range = ntz_batch(vec![Some(EPOCH_2024)], vec![Some(123_456_789)]);
        let overflow = ntz_batch(vec![Some(EPOCH_YEAR_9999)], vec![Some(123_456_000)]);
        let mut iterator = new_iterator(stream_ptr_from_batches(vec![in_range, overflow], schema));

        let first = iterator.take_converted_batch().unwrap().unwrap();
        assert_eq!(
            converted_type(&first),
            DataType::Timestamp(TimeUnit::Nanosecond, None)
        );
        let second = iterator.take_converted_batch().unwrap().unwrap();
        assert_eq!(
            converted_type(&second),
            DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        assert!(iterator.take_converted_batch().unwrap().is_none());
    }
}
