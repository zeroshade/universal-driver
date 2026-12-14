use std::borrow::Cow;
use std::sync::Arc;

use arrow::array::{Array, RecordBatch, RecordBatchIterator, RecordBatchReader};
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Field, Fields, Float32Type, Int32Type, Int64Type, Schema,
};
use arrow::error::ArrowError;
use snafu::ResultExt;

use super::ChunkError;
use super::error::*;
use super::prefetch::ParseChunk;
use crate::arrow_utils::{create_field, create_field_with_type};
use crate::query_types::{RowType, VectorElementType};

#[derive(Clone)]
pub struct JsonChunkParser {
    pub row_types: Vec<RowType>,
}

/// Converts a string rowset with RowType metadata to an Arrow RecordBatchReader.
/// Null values in the rowset are preserved as Arrow nulls.
pub fn convert_string_rowset_to_arrow_reader(
    rowset: &[Vec<Option<String>>],
    row_types: &[RowType],
) -> Result<Box<dyn RecordBatchReader + Send>, ChunkError> {
    // A batch of no columns cannot be built from no arrays.
    if rowset.is_empty() && row_types.is_empty() {
        let batch = RecordBatch::new_empty(Arc::new(Schema::empty()));
        let schema = batch.schema();
        return Ok(Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema)));
    }
    let mut builders = new_builders(row_types, rowset.len()).context(ChunkReadSnafu)?;

    for row in rowset {
        if row.len() != builders.len() {
            return Err(column_count_error(builders.len(), row.len())).context(ChunkReadSnafu);
        }
        for (builder, cell) in builders.iter_mut().zip(row) {
            match cell {
                None => builder.push_null().context(ChunkReadSnafu)?,
                Some(val) => builder.push_value(val).context(ChunkReadSnafu)?,
            }
        }
    }

    let batches = builders_to_batches(builders, row_types).context(ChunkReadSnafu)?;

    let schema = if let Some(batch) = batches.first() {
        batch.schema()
    } else {
        Arc::new(Schema::new(Fields::empty()))
    };

    Ok(Box::new(RecordBatchIterator::new(
        batches.into_iter().map(Ok::<RecordBatch, ArrowError>),
        schema,
    )))
}

impl ParseChunk for JsonChunkParser {
    // Not a damaged body, so not reported as one.
    fn check_expected_rows(&self, expected_rows: Option<i32>) -> Result<(), ArrowError> {
        if expected_rows.is_some_and(|rows| rows < 0) {
            return Err(ArrowError::InvalidArgumentError(
                "advertised row count is negative".to_string(),
            ));
        }
        Ok(())
    }

    #[tracing::instrument(
        name = "core_arrow_decode",
        target = "sf_core::perf",
        level = "trace",
        skip_all
    )]
    fn parse_chunk(
        &self,
        data: Vec<u8>,
        expected_rows: Option<i32>,
    ) -> Result<Vec<RecordBatch>, ArrowError> {
        let expected_cols = self.row_types.len();
        self.check_expected_rows(expected_rows)?;
        // Checked before the builders exist: a VECTOR column reserves its whole
        // dimension per row of capacity. A chunk with rows stops this scan at
        // its first bracket.
        if data.iter().copied().all(is_row_padding) {
            check_row_count(expected_rows, 0)?;
            return Ok(empty_batch_from_row_types(&self.row_types)?
                .into_iter()
                .collect());
        }
        // A DatabaseFetchChunk request that omits `columns` reaches here with rows
        // and no builders to decode them into.
        // Not a damaged body, so not worth a second download.
        if expected_cols == 0 {
            return Err(ArrowError::InvalidArgumentError(
                "chunk has data but no column metadata".to_string(),
            ));
        }

        // The body length overestimates wide rows badly, and a VECTOR column
        // multiplies the estimate by its dimension. Builders grow, so a wrong
        // advertised count still ends in the mismatch error below.
        let mut capacity_hint = (data.len() / (expected_cols * 8)).max(64);
        if let Some(rows) = expected_rows.and_then(|rows| usize::try_from(rows).ok()) {
            capacity_hint = capacity_hint.min(rows);
        }

        let mut builders = new_builders(&self.row_types, capacity_hint)?;

        let (row_count, replaced_rows) = parse_json_rows(&data, &mut builders)?;
        check_row_count(expected_rows, row_count)?;

        let batches = builders_to_batches(builders, &self.row_types)?;
        // Last, so a chunk that is rejected and downloaded again warns once.
        if replaced_rows > 0 {
            tracing::warn!(
                replaced_rows,
                row_count,
                "Replaced invalid UTF-8 in a JSON result chunk with U+FFFD"
            );
        }
        Ok(batches)
    }
}

/// Like `String::from_utf8_lossy`, but with one U+FFFD per invalid byte as Go's
/// JSON decoder writes, where the standard library writes one for a whole
/// truncated sequence.
fn replace_invalid_utf8(bytes: &[u8]) -> Result<Cow<'_, str>, ArrowError> {
    if let Ok(valid) = std::str::from_utf8(bytes) {
        return Ok(Cow::Borrowed(valid));
    }
    // A replacement is three bytes for one, so the row is sized before it is
    // built: a text column could not hold more than this anyway.
    let invalid: usize = bytes.utf8_chunks().map(|chunk| chunk.invalid().len()).sum();
    let size = bytes.len() + 2 * invalid;
    if size > i32::MAX as usize {
        return Err(ArrowError::InvalidArgumentError(
            "row exceeds 2 GiB once invalid UTF-8 is replaced".to_string(),
        ));
    }
    let mut replaced = String::with_capacity(size);
    for chunk in bytes.utf8_chunks() {
        replaced.push_str(chunk.valid());
        replaced.extend(chunk.invalid().iter().map(|_| char::REPLACEMENT_CHARACTER));
    }
    Ok(Cow::Owned(replaced))
}

fn malformed(detail: impl std::fmt::Display) -> ArrowError {
    ArrowError::JsonError(format!("Malformed JSON chunk: {detail}"))
}

fn check_row_count(expected_rows: Option<i32>, row_count: usize) -> Result<(), ArrowError> {
    match expected_rows {
        Some(expected_rows) if usize::try_from(expected_rows).ok() != Some(row_count) => {
            Err(malformed(format_args!(
                "expected {expected_rows} rows but got {row_count}"
            )))
        }
        _ => Ok(()),
    }
}

/// The library's own message quotes the row, and decode errors reach driver
/// logs, so only the category and position are kept.
macro_rules! row_syntax_error {
    () => {
        |e| {
            ArrowError::JsonError(format!(
                "Malformed JSON row: {:?} error at column {}",
                e.classify(),
                e.column(),
            ))
        }
    };
}

// Not a JSON error: the rows are well formed and disagree with the metadata,
// which a second download would not change.
fn column_count_error(expected: usize, actual: usize) -> ArrowError {
    ArrowError::InvalidArgumentError(if actual > expected {
        format!("Row has more columns than expected ({expected})")
    } else {
        format!("Expected {expected} columns but got {actual}")
    })
}

/// Bytes allowed between rows that neither separate nor start one.
fn is_row_padding(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\r' | b'\n')
}

/// Scans JSON chunk bytes, dispatching each cell directly to column builders.
///
/// A Snowflake JSON result chunk is a sequence of row arrays separated by
/// commas, with NO outer brackets and NO guaranteed newline delimiters — the
/// whole chunk is typically a single line, e.g.
/// `[ "v1", "v2", null ], [ "v3", "v4", null ], ...`. We therefore delimit
/// rows by scanning for top-level `[...]` arrays (tracking bracket depth and
/// skipping brackets that appear inside JSON strings) rather than splitting on
/// `\n`. This also tolerates the legacy newline-delimited shape and a single
/// trailing comma, but requires a comma or newline between rows and rejects
/// leading or repeated commas.
///
/// Invalid UTF-8 inside a row is replaced with U+FFFD, as gosnowflake does.
/// Rows are scanned on the original bytes and replaced one at a time, so
/// reported offsets are offsets into `data` and a chunk full of invalid bytes
/// never exists in memory in its expanded form.
///
/// Returns the number of rows, and how many of them had bytes replaced.
fn parse_json_rows(
    data: &[u8],
    builders: &mut [ColumnBuilder],
) -> Result<(usize, usize), ArrowError> {
    enum DelimiterState {
        RowOnly,
        CommaOnly,
        RowOrComma,
    }

    let mut row_count: usize = 0;
    let mut replaced_rows: usize = 0;

    let mut depth: i32 = 0;
    let mut row_start: Option<usize> = None;
    let mut in_string = false;
    let mut escaped = false;
    let mut delimiter = DelimiterState::RowOnly;

    for (i, &b) in data.iter().enumerate() {
        if in_string {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_string = false;
            }
            continue;
        }

        if depth == 0 {
            match b {
                b',' if !matches!(delimiter, DelimiterState::RowOnly) => {
                    delimiter = DelimiterState::RowOnly;
                    continue;
                }
                b'\n' => {
                    if matches!(delimiter, DelimiterState::CommaOnly) {
                        delimiter = DelimiterState::RowOrComma;
                    }
                    continue;
                }
                b'[' if !matches!(delimiter, DelimiterState::CommaOnly) => {}
                b' ' | b'\t' | b'\r' => continue,
                _ => {
                    return Err(malformed(format_args!("unexpected byte at offset {i}")));
                }
            }
        }

        match b {
            b'"' => in_string = true,
            b'[' => {
                if depth == 0 {
                    row_start = Some(i);
                }
                depth += 1;
            }
            b']' => {
                depth -= 1;
                if depth == 0
                    && let Some(start) = row_start.take()
                {
                    let row = replace_invalid_utf8(&data[start..=i])?;
                    if matches!(row, Cow::Owned(_)) {
                        replaced_rows += 1;
                    }
                    scan_json_row(&row, builders)?;
                    row_count += 1;
                    delimiter = DelimiterState::CommaOnly;
                }
            }
            _ => {}
        }
    }

    if depth != 0 {
        return Err(malformed("truncated row"));
    }

    Ok((row_count, replaced_rows))
}

/// Parses a single JSON row `["v1","v2",null]` from validated UTF-8.
/// Uses sonic-rs SIMD-accelerated parsing when available, falls back to serde_json.
fn scan_json_row(line: &str, builders: &mut [ColumnBuilder]) -> Result<(), ArrowError> {
    #[cfg(feature = "sonic-json")]
    {
        scan_json_row_sonic(line, builders)
    }
    #[cfg(not(feature = "sonic-json"))]
    {
        scan_json_row_serde(line, builders)
    }
}

#[cfg(feature = "sonic-json")]
fn scan_json_row_sonic(line: &str, builders: &mut [ColumnBuilder]) -> Result<(), ArrowError> {
    use sonic_rs::JsonValueTrait;

    let expected_cols = builders.len();
    let mut col_idx = 0;
    for elem in sonic_rs::to_array_iter(line) {
        let value = elem.map_err(row_syntax_error!())?;
        if col_idx >= expected_cols {
            return Err(column_count_error(expected_cols, col_idx + 1));
        }
        if value.is_null() {
            builders[col_idx].push_null()?;
        } else if let Some(s) = value.as_str() {
            builders[col_idx].push_value(s)?;
        } else if value.is_str() {
            // The lazy iterator accepts the string's extent and defers its
            // escapes, so a bad escape shows up as a string with no value.
            return Err(ArrowError::JsonError(format!(
                "Invalid string escape at column {col_idx}",
            )));
        } else {
            return Err(ArrowError::JsonError(format!(
                "Expected string or null at column {col_idx}",
            )));
        }
        col_idx += 1;
    }

    if col_idx < expected_cols {
        return Err(column_count_error(expected_cols, col_idx));
    }

    Ok(())
}

#[cfg(not(feature = "sonic-json"))]
fn scan_json_row_serde(line: &str, builders: &mut [ColumnBuilder]) -> Result<(), ArrowError> {
    let arr: Vec<serde_json::Value> = serde_json::from_str(line).map_err(row_syntax_error!())?;

    if arr.len() != builders.len() {
        return Err(column_count_error(builders.len(), arr.len()));
    }

    for (col_idx, value) in arr.iter().enumerate() {
        if value.is_null() {
            builders[col_idx].push_null()?;
        } else if let Some(s) = value.as_str() {
            builders[col_idx].push_value(s)?;
        } else {
            return Err(ArrowError::JsonError(format!(
                "Expected string or null at column {col_idx}",
            )));
        }
    }

    Ok(())
}

/// Storage for FIXED columns, chosen from the column's declared precision.
pub(super) enum FixedStorage {
    /// Precision of at most 18 digits: every value fits in i64.
    I64 {
        builder: arrow::array::PrimitiveBuilder<Int64Type>,
    },
    /// Wider precision: Decimal128 whatever the values, so every chunk of a
    /// result has the same type. Wrappers narrow a batch that fits in i64.
    I128 {
        builder: arrow::array::PrimitiveBuilder<Decimal128Type>,
    },
}

pub(super) enum VectorValuesBuilder {
    Int32(arrow::array::PrimitiveBuilder<Int32Type>),
    Float32(arrow::array::PrimitiveBuilder<Float32Type>),
}

impl VectorValuesBuilder {
    fn finish(self) -> Arc<dyn Array> {
        match self {
            VectorValuesBuilder::Int32(mut b) => Arc::new(b.finish()),
            VectorValuesBuilder::Float32(mut b) => Arc::new(b.finish()),
        }
    }
}

/// Storage for INTERVAL DAY TO SECOND columns, in nanoseconds, chosen from the
/// column's metadata.
pub(super) enum IntervalDaySecondStorage {
    /// DAY(3..5) TO SECOND, whose range fits in i64.
    I64 {
        builder: arrow::array::PrimitiveBuilder<Int64Type>,
    },
    /// Every other interval: i64 nanoseconds end near 106,751 days.
    I128 {
        builder: arrow::array::PrimitiveBuilder<Decimal128Type>,
    },
}

pub(super) enum ColumnBuilder {
    Fixed {
        scale: u32,
        precision: u64,
        /// `10^precision`: the first unscaled magnitude the column cannot hold.
        limit: u128,
        storage: FixedStorage,
    },
    Text {
        builder: arrow::array::StringBuilder,
    },
    Vector {
        dimension: usize,
        values: VectorValuesBuilder,
        nulls: arrow::array::BooleanBufferBuilder,
    },
    Boolean {
        builder: arrow::array::BooleanBuilder,
    },
    Real {
        builder: arrow::array::PrimitiveBuilder<arrow::datatypes::Float64Type>,
    },
    Date {
        builder: arrow::array::PrimitiveBuilder<Date32Type>,
    },
    /// TimestampNtz/Ltz with scale <= 7: single Int64 value
    TimestampI64 {
        scale: u64,
        builder: arrow::array::PrimitiveBuilder<Int64Type>,
    },
    /// TimestampNtz/Ltz with scale > 7: struct(epoch, fraction)
    TimestampStruct {
        scale: u64,
        epoch_builder: arrow::array::PrimitiveBuilder<Int64Type>,
        frac_builder: arrow::array::PrimitiveBuilder<Int32Type>,
        nulls: arrow::array::BooleanBufferBuilder,
    },
    /// TimestampTz with scale <= 3: struct(combined_epoch, tz)
    TimestampTz2 {
        scale: u64,
        epoch_builder: arrow::array::PrimitiveBuilder<Int64Type>,
        tz_builder: arrow::array::PrimitiveBuilder<Int32Type>,
        nulls: arrow::array::BooleanBufferBuilder,
    },
    /// TimestampTz with scale > 3: struct(epoch, fraction, tz)
    TimestampTz3 {
        scale: u64,
        epoch_builder: arrow::array::PrimitiveBuilder<Int64Type>,
        frac_builder: arrow::array::PrimitiveBuilder<Int32Type>,
        tz_builder: arrow::array::PrimitiveBuilder<Int32Type>,
        nulls: arrow::array::BooleanBufferBuilder,
    },
    TimeI32 {
        scale: u64,
        builder: arrow::array::PrimitiveBuilder<Int32Type>,
    },
    TimeI64 {
        scale: u64,
        builder: arrow::array::PrimitiveBuilder<Int64Type>,
    },
    Binary {
        builder: arrow::array::BinaryBuilder,
    },
    Decfloat {
        exp_builder: arrow::array::PrimitiveBuilder<arrow::datatypes::Int16Type>,
        mant_builder: arrow::array::BinaryBuilder,
        nulls: arrow::array::BooleanBufferBuilder,
    },
    IntervalYearMonth {
        builder: arrow::array::PrimitiveBuilder<Int64Type>,
    },
    IntervalDaySecond {
        storage: IntervalDaySecondStorage,
    },
}

impl ColumnBuilder {
    pub(super) fn new(row_type: &RowType, capacity: usize) -> Self {
        match row_type {
            RowType::Fixed {
                scale, precision, ..
            } => ColumnBuilder::Fixed {
                scale: *scale as u32,
                precision: *precision,
                limit: u32::try_from(*precision)
                    .ok()
                    .and_then(|precision| 10u128.checked_pow(precision))
                    .unwrap_or(u128::MAX),
                storage: if *precision <= MAX_I64_FIXED_PRECISION {
                    FixedStorage::I64 {
                        builder: arrow::array::PrimitiveBuilder::with_capacity(capacity),
                    }
                } else {
                    FixedStorage::I128 {
                        builder: arrow::array::PrimitiveBuilder::with_capacity(
                            capacity.min(MAX_RESERVED_DECIMALS),
                        ),
                    }
                },
            },
            RowType::Text { .. }
            | RowType::Variant { .. }
            | RowType::Object { .. }
            | RowType::Array { .. }
            | RowType::Map { .. }
            | RowType::File { .. }
            | RowType::IpAddress { .. } => ColumnBuilder::Text {
                builder: arrow::array::StringBuilder::with_capacity(
                    capacity,
                    reserved_bytes(capacity, 8),
                ),
            },
            RowType::Geography { representation, .. }
            | RowType::Geometry { representation, .. } => match representation {
                crate::query_types::GeoRepresentation::Text => ColumnBuilder::Text {
                    builder: arrow::array::StringBuilder::with_capacity(
                        capacity,
                        reserved_bytes(capacity, 8),
                    ),
                },
                crate::query_types::GeoRepresentation::Binary => ColumnBuilder::Binary {
                    builder: arrow::array::BinaryBuilder::with_capacity(
                        capacity,
                        reserved_bytes(capacity, 16),
                    ),
                },
            },
            RowType::Vector {
                dimension,
                element_type,
                ..
            } => {
                let elem_capacity = capacity
                    .saturating_mul(*dimension)
                    .min(MAX_VECTOR_RESERVED_VALUES);
                let values = match element_type {
                    VectorElementType::Int32 => VectorValuesBuilder::Int32(
                        arrow::array::PrimitiveBuilder::with_capacity(elem_capacity),
                    ),
                    VectorElementType::Float32 => VectorValuesBuilder::Float32(
                        arrow::array::PrimitiveBuilder::with_capacity(elem_capacity),
                    ),
                };
                ColumnBuilder::Vector {
                    dimension: *dimension,
                    values,
                    nulls: arrow::array::BooleanBufferBuilder::new(capacity),
                }
            }
            RowType::Boolean { .. } => ColumnBuilder::Boolean {
                builder: arrow::array::BooleanBuilder::with_capacity(capacity),
            },
            RowType::Real { .. } => ColumnBuilder::Real {
                builder: arrow::array::PrimitiveBuilder::with_capacity(capacity),
            },
            RowType::Date { .. } => ColumnBuilder::Date {
                builder: arrow::array::PrimitiveBuilder::with_capacity(capacity),
            },
            RowType::TimestampNtz { scale, .. } | RowType::TimestampLtz { scale, .. } => {
                if *scale <= 7 {
                    ColumnBuilder::TimestampI64 {
                        scale: *scale,
                        builder: arrow::array::PrimitiveBuilder::with_capacity(capacity),
                    }
                } else {
                    ColumnBuilder::TimestampStruct {
                        scale: *scale,
                        epoch_builder: arrow::array::PrimitiveBuilder::with_capacity(capacity),
                        frac_builder: arrow::array::PrimitiveBuilder::with_capacity(capacity),
                        nulls: arrow::array::BooleanBufferBuilder::new(capacity),
                    }
                }
            }
            RowType::TimestampTz { scale, .. } => {
                if *scale <= 3 {
                    ColumnBuilder::TimestampTz2 {
                        scale: *scale,
                        epoch_builder: arrow::array::PrimitiveBuilder::with_capacity(capacity),
                        tz_builder: arrow::array::PrimitiveBuilder::with_capacity(capacity),
                        nulls: arrow::array::BooleanBufferBuilder::new(capacity),
                    }
                } else {
                    ColumnBuilder::TimestampTz3 {
                        scale: *scale,
                        epoch_builder: arrow::array::PrimitiveBuilder::with_capacity(capacity),
                        frac_builder: arrow::array::PrimitiveBuilder::with_capacity(capacity),
                        tz_builder: arrow::array::PrimitiveBuilder::with_capacity(capacity),
                        nulls: arrow::array::BooleanBufferBuilder::new(capacity),
                    }
                }
            }
            RowType::Time { scale, .. } => {
                if *scale <= 4 {
                    ColumnBuilder::TimeI32 {
                        scale: *scale,
                        builder: arrow::array::PrimitiveBuilder::with_capacity(capacity),
                    }
                } else {
                    ColumnBuilder::TimeI64 {
                        scale: *scale,
                        builder: arrow::array::PrimitiveBuilder::with_capacity(capacity),
                    }
                }
            }
            RowType::Binary { .. } => ColumnBuilder::Binary {
                builder: arrow::array::BinaryBuilder::with_capacity(
                    capacity,
                    reserved_bytes(capacity, 16),
                ),
            },
            RowType::Decfloat { .. } => ColumnBuilder::Decfloat {
                exp_builder: arrow::array::PrimitiveBuilder::with_capacity(capacity),
                mant_builder: arrow::array::BinaryBuilder::with_capacity(
                    capacity,
                    reserved_bytes(capacity, 8),
                ),
                nulls: arrow::array::BooleanBufferBuilder::new(capacity),
            },
            RowType::IntervalYearMonth { .. } => ColumnBuilder::IntervalYearMonth {
                builder: arrow::array::PrimitiveBuilder::with_capacity(capacity),
            },
            RowType::IntervalDaySecond { precision, .. } => {
                // Chosen from the metadata, never from the values, so every
                // chunk of a result has the same type. Only DAY(3..5) TO SECOND
                // (precision 147..149) is bounded within i64 nanoseconds. A
                // simple interval (DAY, HOUR, ...; precision below 147) can
                // hold nine leading digits, and wrappers narrow a batch that fits.
                if (147..150).contains(precision) {
                    ColumnBuilder::IntervalDaySecond {
                        storage: IntervalDaySecondStorage::I64 {
                            builder: arrow::array::PrimitiveBuilder::with_capacity(capacity),
                        },
                    }
                } else {
                    ColumnBuilder::IntervalDaySecond {
                        storage: IntervalDaySecondStorage::I128 {
                            builder: arrow::array::PrimitiveBuilder::with_capacity(
                                capacity.min(MAX_RESERVED_DECIMALS),
                            ),
                        },
                    }
                }
            }
        }
    }

    pub(super) fn push_null(&mut self) -> Result<(), ArrowError> {
        match self {
            ColumnBuilder::Vector {
                dimension, values, ..
            } => check_vector_room(values, *dimension)?,
            ColumnBuilder::Fixed {
                storage: FixedStorage::I128 { builder },
                ..
            }
            | ColumnBuilder::IntervalDaySecond {
                storage: IntervalDaySecondStorage::I128 { builder },
            } => check_decimal_room(builder)?,
            _ => {}
        }
        match self {
            ColumnBuilder::Fixed { storage, .. } => match storage {
                FixedStorage::I64 { builder } => builder.append_null(),
                FixedStorage::I128 { builder } => builder.append_null(),
            },
            ColumnBuilder::Text { builder, .. } => builder.append_null(),
            ColumnBuilder::Vector {
                dimension,
                values,
                nulls,
            } => {
                push_vector_placeholders(values, *dimension);
                nulls.append(false);
            }
            ColumnBuilder::Boolean { builder } => builder.append_null(),
            ColumnBuilder::Real { builder } => builder.append_null(),
            ColumnBuilder::Date { builder } => builder.append_null(),
            ColumnBuilder::TimestampI64 { builder, .. } => builder.append_null(),
            ColumnBuilder::TimestampStruct {
                epoch_builder,
                frac_builder,
                nulls,
                ..
            } => {
                epoch_builder.append_value(0);
                frac_builder.append_value(0);
                nulls.append(false);
            }
            ColumnBuilder::TimestampTz2 {
                epoch_builder,
                tz_builder,
                nulls,
                ..
            } => {
                epoch_builder.append_value(0);
                tz_builder.append_value(0);
                nulls.append(false);
            }
            ColumnBuilder::TimestampTz3 {
                epoch_builder,
                frac_builder,
                tz_builder,
                nulls,
                ..
            } => {
                epoch_builder.append_value(0);
                frac_builder.append_value(0);
                tz_builder.append_value(0);
                nulls.append(false);
            }
            ColumnBuilder::TimeI32 { builder, .. } => builder.append_null(),
            ColumnBuilder::TimeI64 { builder, .. } => builder.append_null(),
            ColumnBuilder::Binary { builder } => builder.append_null(),
            ColumnBuilder::Decfloat {
                exp_builder,
                mant_builder,
                nulls,
            } => {
                exp_builder.append_value(0);
                mant_builder.append_value(&[] as &[u8]);
                nulls.append(false);
            }
            ColumnBuilder::IntervalYearMonth { builder } => builder.append_null(),
            ColumnBuilder::IntervalDaySecond { storage } => match storage {
                IntervalDaySecondStorage::I64 { builder } => builder.append_null(),
                IntervalDaySecondStorage::I128 { builder } => builder.append_null(),
            },
        }
        Ok(())
    }

    pub(super) fn push_value(&mut self, text: &str) -> Result<(), ArrowError> {
        let cell = text.as_bytes();
        match self {
            ColumnBuilder::Fixed {
                scale,
                precision,
                limit,
                storage,
            } => match storage {
                FixedStorage::I64 { builder } => {
                    // A malformed short cell falls through to the checked parser
                    // for its error.
                    let v = if cell.len() <= 18
                        && let Some(v) = parse_i64_fixed(cell, *scale)
                    {
                        v
                    } else {
                        // Only the storage bounds the value: gosnowflake reads
                        // one beyond the declared precision, and so does this.
                        i64::try_from(parse_i128_from_bytes(cell, *scale)?)
                            .map_err(|_| out_of_range("numeric value"))?
                    };
                    builder.append_value(v);
                }
                FixedStorage::I128 { builder } => {
                    check_decimal_room(builder)?;
                    let v = parse_i128_from_bytes(cell, *scale)?;
                    check_fixed_precision(v, *limit, *precision)?;
                    builder.append_value(v);
                }
            },
            ColumnBuilder::Text { builder, .. } => {
                // Replaced bytes triple in size, so a chunk under the download
                // cap can still outgrow the builder's 32-bit offsets, which it
                // reports by panicking.
                if builder.values_slice().len() + text.len() > i32::MAX as usize {
                    return Err(ArrowError::InvalidArgumentError(
                        "text column holds more than 2 GiB in one chunk".into(),
                    ));
                }
                builder.append_value(text)
            }
            ColumnBuilder::Vector {
                dimension,
                values,
                nulls,
            } => {
                push_vector_value(cell, *dimension, values)?;
                nulls.append(true);
            }
            ColumnBuilder::Boolean { builder } => {
                let v = match cell {
                    b"true" | b"TRUE" | b"True" | b"1" => true,
                    b"false" | b"FALSE" | b"False" | b"0" => false,
                    _ => {
                        if text.eq_ignore_ascii_case("true") {
                            true
                        } else if text.eq_ignore_ascii_case("false") {
                            false
                        } else {
                            return Err(ArrowError::InvalidArgumentError(
                                "Cannot parse boolean".to_string(),
                            ));
                        }
                    }
                };
                builder.append_value(v);
            }
            ColumnBuilder::Real { builder } => {
                let v: f64 = text.parse().map_err(|e: std::num::ParseFloatError| {
                    ArrowError::ExternalError(Box::new(e))
                })?;
                // A number written with digits that lands on infinity or zero
                // was outside f64; `inf` and `NaN` spelled out are values.
                let digits = text.trim_start_matches(['-', '+']);
                if digits.starts_with(|c: char| c.is_ascii_digit() || c == '.') {
                    let significand = digits.split(['e', 'E']).next().unwrap_or(digits);
                    let written_nonzero = significand.bytes().any(|b| (b'1'..=b'9').contains(&b));
                    if v.is_infinite() || (v == 0.0 && written_nonzero) {
                        return Err(out_of_range("real value"));
                    }
                }
                builder.append_value(v);
            }
            ColumnBuilder::Date { builder } => {
                let v = parse_i32_from_bytes(cell)?;
                builder.append_value(v);
            }
            ColumnBuilder::TimestampI64 { scale, builder } => {
                let (epoch, frac) = parse_epoch_fraction(cell, *scale)?;
                builder.append_value(scaled_epoch(epoch, frac, *scale)?);
            }
            ColumnBuilder::TimestampStruct {
                scale,
                epoch_builder,
                frac_builder,
                nulls,
            } => {
                let (epoch, frac) = parse_epoch_fraction(cell, *scale)?;
                epoch_builder.append_value(epoch);
                frac_builder.append_value(frac * 10i32.pow((9 - *scale) as u32));
                nulls.append(true);
            }
            ColumnBuilder::TimestampTz2 {
                scale,
                epoch_builder,
                tz_builder,
                nulls,
            } => {
                let (epoch_part, tz) = split_tz(cell)?;
                let (epoch, frac) = parse_epoch_fraction(epoch_part, *scale)?;
                epoch_builder.append_value(scaled_epoch(epoch, frac, *scale)?);
                tz_builder.append_value(tz);
                nulls.append(true);
            }
            ColumnBuilder::TimestampTz3 {
                scale,
                epoch_builder,
                frac_builder,
                tz_builder,
                nulls,
            } => {
                let (epoch_part, tz) = split_tz(cell)?;
                let (epoch, frac) = parse_epoch_fraction(epoch_part, *scale)?;
                epoch_builder.append_value(epoch);
                frac_builder.append_value(frac * 10i32.pow((9 - *scale) as u32));
                tz_builder.append_value(tz);
                nulls.append(true);
            }
            ColumnBuilder::TimeI32 { scale, builder } => {
                let (secs, frac) = parse_time_of_day(cell, *scale)?;
                // Under a day of seconds at a scale of at most 4, so it fits.
                builder.append_value(secs as i32 * 10i32.pow(*scale as u32) + frac);
            }
            ColumnBuilder::TimeI64 { scale, builder } => {
                let (secs, frac) = parse_time_of_day(cell, *scale)?;
                builder.append_value(scaled_epoch(secs, frac, *scale)?);
            }
            ColumnBuilder::Binary { builder } => {
                // The hex error names the offending character.
                let v = hex::decode(text).map_err(|_| {
                    ArrowError::InvalidArgumentError("invalid hex in binary value".to_string())
                })?;
                builder.append_value(v);
            }
            ColumnBuilder::Decfloat {
                exp_builder,
                mant_builder,
                nulls,
            } => {
                let (exp, mantissa) = parse_decfloat_str(text)?;
                exp_builder.append_value(exp);
                mant_builder.append_value(mantissa);
                nulls.append(true);
            }
            ColumnBuilder::IntervalYearMonth { builder } => {
                let months = parse_int_bytes::<i64>(cell)?;
                builder.append_value(months);
            }
            ColumnBuilder::IntervalDaySecond { storage } => match storage {
                IntervalDaySecondStorage::I128 { builder } => {
                    check_decimal_room(builder)?;
                    let nanoseconds = parse_int_bytes::<i128>(cell)?;
                    builder.append_value(nanoseconds);
                }
                IntervalDaySecondStorage::I64 { builder } => {
                    // DAY(5) TO SECOND reaches 19 digits, one more than the
                    // i64 parser accepts unchecked.
                    let nanoseconds = i64::try_from(parse_int_bytes::<i128>(cell)?)
                        .map_err(|_| out_of_range("interval"))?;
                    builder.append_value(nanoseconds);
                }
            },
        }
        Ok(())
    }

    pub(super) fn into_field_and_array(
        self,
        row_type: &RowType,
    ) -> Result<(Field, Arc<dyn Array>), ArrowError> {
        let err = |e: crate::arrow_utils::ArrowUtilsError| ArrowError::ExternalError(Box::new(e));
        match self {
            ColumnBuilder::Fixed {
                storage,
                precision,
                scale,
                ..
            } => match storage {
                FixedStorage::I64 { mut builder, .. } => {
                    let arr = builder.finish();
                    Ok((
                        create_field_with_type(row_type, Some(DataType::Int64)).map_err(err)?,
                        Arc::new(arr),
                    ))
                }
                FixedStorage::I128 { mut builder } => {
                    let arr = builder
                        .finish()
                        .with_precision_and_scale(precision as u8, scale as i8)
                        .map_err(|e| ArrowError::ExternalError(Box::new(e)))?;
                    Ok((
                        create_field_with_type(
                            row_type,
                            Some(DataType::Decimal128(precision as u8, scale as i8)),
                        )
                        .map_err(err)?,
                        Arc::new(arr),
                    ))
                }
            },
            ColumnBuilder::Text { mut builder, .. } => Ok((
                create_field(row_type).map_err(err)?,
                Arc::new(builder.finish()),
            )),
            ColumnBuilder::Vector {
                dimension,
                values,
                mut nulls,
            } => {
                let field = create_field(row_type).map_err(err)?;
                let DataType::FixedSizeList(child_field, _) = field.data_type() else {
                    unreachable!("create_field on RowType::Vector always yields FixedSizeList");
                };
                let child_field = Arc::clone(child_field);
                let values_arr = values.finish();
                let null_buf = arrow::buffer::NullBuffer::new(nulls.finish());
                let list = arrow::array::FixedSizeListArray::try_new(
                    child_field,
                    dimension as i32,
                    values_arr,
                    Some(null_buf),
                )?;
                Ok((field, Arc::new(list)))
            }
            ColumnBuilder::Boolean { mut builder } => Ok((
                create_field(row_type).map_err(err)?,
                Arc::new(builder.finish()),
            )),
            ColumnBuilder::Real { mut builder } => Ok((
                create_field(row_type).map_err(err)?,
                Arc::new(builder.finish()),
            )),
            ColumnBuilder::Date { mut builder } => Ok((
                create_field(row_type).map_err(err)?,
                Arc::new(builder.finish()),
            )),
            ColumnBuilder::TimestampI64 { mut builder, .. } => Ok((
                create_field(row_type).map_err(err)?,
                Arc::new(builder.finish()),
            )),
            ColumnBuilder::TimestampStruct {
                mut epoch_builder,
                mut frac_builder,
                mut nulls,
                ..
            } => {
                let field = create_field(row_type).map_err(err)?;
                let struct_fields = match field.data_type() {
                    DataType::Struct(f) => f.clone(),
                    dt => {
                        return Err(ArrowError::InvalidArgumentError(format!(
                            "Unsupported data type {dt:?} for timestamp struct"
                        )));
                    }
                };
                let epoch_arr: Arc<dyn Array> = Arc::new(epoch_builder.finish());
                let frac_arr: Arc<dyn Array> = Arc::new(frac_builder.finish());
                let null_buf = arrow::buffer::NullBuffer::new(nulls.finish());
                let struct_arr = arrow::array::StructArray::new(
                    struct_fields,
                    vec![epoch_arr, frac_arr],
                    Some(null_buf),
                );
                Ok((field, Arc::new(struct_arr)))
            }
            ColumnBuilder::TimestampTz2 {
                mut epoch_builder,
                mut tz_builder,
                mut nulls,
                ..
            } => {
                let field = create_field(row_type).map_err(err)?;
                let struct_fields = match field.data_type() {
                    DataType::Struct(f) => f.clone(),
                    dt => {
                        return Err(ArrowError::InvalidArgumentError(format!(
                            "Unsupported data type {dt:?} for timestamp_tz"
                        )));
                    }
                };
                let epoch_arr: Arc<dyn Array> = Arc::new(epoch_builder.finish());
                let tz_arr: Arc<dyn Array> = Arc::new(tz_builder.finish());
                let null_buf = arrow::buffer::NullBuffer::new(nulls.finish());
                let struct_arr = arrow::array::StructArray::new(
                    struct_fields,
                    vec![epoch_arr, tz_arr],
                    Some(null_buf),
                );
                Ok((field, Arc::new(struct_arr)))
            }
            ColumnBuilder::TimestampTz3 {
                mut epoch_builder,
                mut frac_builder,
                mut tz_builder,
                mut nulls,
                ..
            } => {
                let field = create_field(row_type).map_err(err)?;
                let struct_fields = match field.data_type() {
                    DataType::Struct(f) => f.clone(),
                    dt => {
                        return Err(ArrowError::InvalidArgumentError(format!(
                            "Unsupported data type {dt:?} for timestamp_tz"
                        )));
                    }
                };
                let epoch_arr: Arc<dyn Array> = Arc::new(epoch_builder.finish());
                let frac_arr: Arc<dyn Array> = Arc::new(frac_builder.finish());
                let tz_arr: Arc<dyn Array> = Arc::new(tz_builder.finish());
                let null_buf = arrow::buffer::NullBuffer::new(nulls.finish());
                let struct_arr = arrow::array::StructArray::new(
                    struct_fields,
                    vec![epoch_arr, frac_arr, tz_arr],
                    Some(null_buf),
                );
                Ok((field, Arc::new(struct_arr)))
            }
            ColumnBuilder::TimeI32 { mut builder, .. } => Ok((
                create_field(row_type).map_err(err)?,
                Arc::new(builder.finish()),
            )),
            ColumnBuilder::TimeI64 { mut builder, .. } => Ok((
                create_field(row_type).map_err(err)?,
                Arc::new(builder.finish()),
            )),
            ColumnBuilder::Binary { mut builder } => Ok((
                create_field(row_type).map_err(err)?,
                Arc::new(builder.finish()),
            )),
            ColumnBuilder::Decfloat {
                mut exp_builder,
                mut mant_builder,
                mut nulls,
            } => {
                let field = create_field(row_type).map_err(err)?;
                let struct_fields = match field.data_type() {
                    DataType::Struct(f) => f.clone(),
                    dt => {
                        return Err(ArrowError::InvalidArgumentError(format!(
                            "Unsupported data type {dt:?} for decfloat"
                        )));
                    }
                };
                let exp_arr: Arc<dyn Array> = Arc::new(exp_builder.finish());
                let mant_arr: Arc<dyn Array> = Arc::new(mant_builder.finish());
                let null_buf = arrow::buffer::NullBuffer::new(nulls.finish());
                let struct_arr = arrow::array::StructArray::new(
                    struct_fields,
                    vec![exp_arr, mant_arr],
                    Some(null_buf),
                );
                Ok((field, Arc::new(struct_arr)))
            }
            ColumnBuilder::IntervalYearMonth { mut builder } => Ok((
                create_field(row_type).map_err(err)?,
                Arc::new(builder.finish()),
            )),
            ColumnBuilder::IntervalDaySecond { storage } => match storage {
                IntervalDaySecondStorage::I64 { mut builder } => {
                    let arr = builder.finish();
                    Ok((
                        create_field_with_type(row_type, Some(DataType::Int64)).map_err(err)?,
                        Arc::new(arr),
                    ))
                }
                IntervalDaySecondStorage::I128 { mut builder } => {
                    // Use Decimal128(38, 0) for large interval nanosecond values
                    let arr = builder
                        .finish()
                        .with_precision_and_scale(38, 0)
                        .map_err(|e| ArrowError::ExternalError(Box::new(e)))?;
                    Ok((
                        create_field_with_type(row_type, Some(DataType::Decimal128(38, 0)))
                            .map_err(err)?,
                        Arc::new(arr),
                    ))
                }
            },
        }
    }
}

pub(super) fn builders_to_batches(
    builders: Vec<ColumnBuilder>,
    row_types: &[RowType],
) -> Result<Vec<RecordBatch>, ArrowError> {
    let (fields, arrays): (Vec<_>, Vec<_>) = builders
        .into_iter()
        .zip(row_types.iter())
        .map(|(builder, row_type)| builder.into_field_and_array(row_type))
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .unzip();

    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema, arrays)?;
    Ok(vec![batch])
}

/// Finishes unused builders rather than deriving fields from `row_types`, so an
/// empty chunk has the schema of a chunk with rows: a FIXED column's physical
/// type is the builder's choice.
fn empty_batch_from_row_types(row_types: &[RowType]) -> Result<Vec<RecordBatch>, ArrowError> {
    if row_types.is_empty() {
        return Ok(vec![RecordBatch::new_empty(Arc::new(Schema::empty()))]);
    }
    builders_to_batches(new_builders(row_types, 0)?, row_types)
}

/// One builder per column, after rejecting metadata the builders would
/// silently narrow.
fn new_builders(row_types: &[RowType], capacity: usize) -> Result<Vec<ColumnBuilder>, ArrowError> {
    row_types
        .iter()
        .map(|row_type| {
            row_type
                .validate()
                .map_err(ArrowError::InvalidArgumentError)?;
            Ok(ColumnBuilder::new(row_type, capacity))
        })
        .collect()
}

/// Appends `dimension` placeholder elements to the child buffer of a VECTOR column.
/// Used when the outer list element is NULL: the FixedSizeList layout still reserves
/// `dimension` child slots per outer row, and the outer null buffer masks them out.
/// The placeholder value (zero) is never read — it just keeps the child buffer aligned.
fn push_vector_placeholders(values: &mut VectorValuesBuilder, dimension: usize) {
    match values {
        VectorValuesBuilder::Int32(builder) => {
            builder.append_values(&vec![0; dimension], &vec![true; dimension])
        }
        VectorValuesBuilder::Float32(builder) => {
            builder.append_values(&vec![0.0; dimension], &vec![true; dimension])
        }
    }
}

/// A Decimal128 value is sixteen bytes however small its cell, so a chunk
/// under the download cap can still ask for more than one array should hold.
fn check_decimal_room(
    builder: &arrow::array::PrimitiveBuilder<Decimal128Type>,
) -> Result<(), ArrowError> {
    if (builder.values_slice().len() + 1).saturating_mul(16) > i32::MAX as usize {
        return Err(ArrowError::InvalidArgumentError(
            "numeric column exceeds 2 GiB in one chunk".to_string(),
        ));
    }
    Ok(())
}

/// Collects at most `limit` elements of a JSON array as their tokens and counts
/// the rest without keeping them, so an oversized array costs no memory.
struct BoundedTokens {
    limit: usize,
}

impl<'de> serde::de::Visitor<'de> for BoundedTokens {
    type Value = (Vec<&'de serde_json::value::RawValue>, usize);

    fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
        formatter.write_str("a JSON array")
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut tokens = Vec::with_capacity(self.limit);
        while tokens.len() < self.limit {
            match seq.next_element()? {
                Some(token) => tokens.push(token),
                None => return Ok((tokens, 0)),
            }
        }
        let mut extra = 0;
        while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {
            extra += 1;
        }
        Ok((tokens, extra))
    }
}

/// A null VECTOR takes a few bytes on the wire and its whole dimension once
/// decoded, so a small chunk can ask for more than one array should hold.
fn check_vector_room(values: &VectorValuesBuilder, dimension: usize) -> Result<(), ArrowError> {
    let len = match values {
        VectorValuesBuilder::Int32(builder) => builder.values_slice().len(),
        VectorValuesBuilder::Float32(builder) => builder.values_slice().len(),
    };
    // Both element types are four bytes wide.
    if (len + dimension).saturating_mul(4) > i32::MAX as usize {
        return Err(ArrowError::InvalidArgumentError(
            "VECTOR column exceeds 2 GiB in one chunk".to_string(),
        ));
    }
    Ok(())
}

/// Parses a VECTOR cell — a JSON array like `[1,2,3]` or `[1.5,2.5,3.5]` — and
/// appends its `dimension` elements to the child values builder.
fn push_vector_value(
    cell: &[u8],
    dimension: usize,
    values: &mut VectorValuesBuilder,
) -> Result<(), ArrowError> {
    // Elements stay as their tokens: a number too small for f64 parses to a
    // zero that only the token can tell from a real one. The JSON error quotes
    // a cell of the wrong type, so it is not kept.
    let mut cell = serde_json::Deserializer::from_slice(cell);
    let (elems, extra) =
        serde::Deserializer::deserialize_seq(&mut cell, BoundedTokens { limit: dimension })
            .and_then(|parsed| cell.end().map(|()| parsed))
            .map_err(|_| {
                ArrowError::InvalidArgumentError("VECTOR value must be a JSON array".to_string())
            })?;
    check_vector_room(values, dimension)?;
    if elems.len() + extra != dimension {
        return Err(ArrowError::InvalidArgumentError(format!(
            "VECTOR expected {dimension} elements, got {}",
            elems.len() + extra
        )));
    }
    // VECTOR(INT) elements are i32 and VECTOR(FLOAT) elements are f32 on the
    // server side; anything wider is damage, not data to wrap or saturate.
    match values {
        VectorValuesBuilder::Int32(builder) => {
            for elem in elems {
                let v: i64 = elem.get().parse().map_err(|_| {
                    ArrowError::InvalidArgumentError(
                        "VECTOR(INT) element must be a JSON integer".to_string(),
                    )
                })?;
                builder.append_value(i32::try_from(v).map_err(|_| out_of_range("VECTOR element"))?);
            }
        }
        VectorValuesBuilder::Float32(builder) => {
            for elem in elems {
                let token = elem.get();
                // Only a number starts this way; the float parser would also
                // take words such as `inf`. Parsed as f32 directly: rounding
                // through f64 first can land on the wrong side of a midpoint.
                let narrowed: f32 = token
                    .parse()
                    .ok()
                    .filter(|_| token.starts_with(|c: char| c == '-' || c.is_ascii_digit()))
                    .ok_or_else(|| {
                        ArrowError::InvalidArgumentError(
                            "VECTOR(FLOAT) element must be a JSON number".to_string(),
                        )
                    })?;
                // Outside f32 in either direction: too large, or a nonzero
                // significand too small to be anything but zero.
                let significand = token.split(['e', 'E']).next().unwrap_or(token);
                let written_nonzero = significand.bytes().any(|b| (b'1'..=b'9').contains(&b));
                if !narrowed.is_finite() || (narrowed == 0.0 && written_nonzero) {
                    return Err(out_of_range("VECTOR element"));
                }
                builder.append_value(narrowed);
            }
        }
    }
    Ok(())
}

/// Parses a DECFLOAT string (decimal or scientific notation) into (exponent, mantissa_bytes).
/// The mantissa is normalized by stripping trailing zeros, and the mantissa bytes are
/// minimal big-endian two's complement.
fn parse_decfloat_str(v: &str) -> Result<(i16, Vec<u8>), ArrowError> {
    if v == "0" || v == "0.0" || v == "-0" || v == "-0.0" {
        return Ok((0_i16, vec![0]));
    }

    let invalid = || ArrowError::InvalidArgumentError("invalid DECFLOAT value".to_string());

    let (coeff_str, exp_offset) = match v.split_once(['e', 'E']) {
        Some((c, e)) => (c, e.parse::<i64>().map_err(|_| invalid())?),
        None => (v, 0),
    };

    // One optional sign: stripping every `-` would read `--1` as `-1`.
    let (negative, abs_coeff) = match coeff_str.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, coeff_str),
    };
    let (int_part, frac_part) = abs_coeff.split_once('.').unwrap_or((abs_coeff, ""));
    if int_part.len() + frac_part.len() == 0
        || !int_part
            .bytes()
            .chain(frac_part.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return Err(invalid());
    }

    let digits = format!("{int_part}{frac_part}");
    let mut mantissa: i128 = digits.parse().map_err(|_| invalid())?;
    // Wider than the stored i16: the fraction length and the trailing zeros
    // both move it, and either can carry it past the range.
    let mut exponent = exp_offset
        .checked_sub(frac_part.len() as i64)
        .ok_or_else(invalid)?;

    if negative {
        mantissa = -mantissa;
    }

    if mantissa != 0 {
        while mantissa % 10 == 0 {
            mantissa /= 10;
            exponent += 1;
        }
    }
    let exponent = i16::try_from(exponent).map_err(|_| out_of_range("DECFLOAT exponent"))?;

    let bytes = i128::to_be_bytes(mantissa);
    let mantissa_bytes = minimal_twos_complement(&bytes);

    Ok((exponent, mantissa_bytes))
}

/// Strips leading redundant bytes from a big-endian two's complement representation,
/// keeping the sign bit intact.
fn minimal_twos_complement(bytes: &[u8]) -> Vec<u8> {
    if bytes.is_empty() {
        return vec![0];
    }

    let is_negative = bytes[0] & 0x80 != 0;
    let pad_byte: u8 = if is_negative { 0xFF } else { 0x00 };

    let mut start = 0;
    while start < bytes.len() - 1 && bytes[start] == pad_byte {
        let next_sign = bytes[start + 1] & 0x80 != 0;
        if next_sign != is_negative {
            break;
        }
        start += 1;
    }

    bytes[start..].to_vec()
}

/// The value bytes a variable-width column reserves up front: a guess per row,
/// capped because the row estimate comes from the body length and can ask for
/// gigabytes before the first cell. The builder grows with what is decoded.
fn reserved_bytes(capacity: usize, per_row: usize) -> usize {
    const MAX_RESERVED_BYTES: usize = 16 << 20;
    capacity.saturating_mul(per_row).min(MAX_RESERVED_BYTES)
}

/// Cap on the Decimal128 values a column reserves up front (16 MiB of them):
/// the estimate comes from the body length, and sixteen bytes a row can turn a
/// body under the download cap into a 2 GiB request before the first cell.
const MAX_RESERVED_DECIMALS: usize = 1 << 20;

/// The widest FIXED column whose every value fits in i64.
const MAX_I64_FIXED_PRECISION: u64 = 18;

/// Cap on the child values a VECTOR column reserves up front (4 MiB of them).
const MAX_VECTOR_RESERVED_VALUES: usize = 1 << 20;

// Decode errors reach driver logs, so none of them quotes the cell.
fn out_of_range(what: &str) -> ArrowError {
    ArrowError::InvalidArgumentError(format!("{what} out of range"))
}

fn invalid_digit() -> ArrowError {
    ArrowError::InvalidArgumentError("invalid digit in numeric value".to_string())
}

/// `epoch * 10^scale + frac`, the single-integer form of a timestamp or time.
fn scaled_epoch(epoch: i64, frac: i32, scale: u64) -> Result<i64, ArrowError> {
    // A negative fraction floors the epoch, so the product alone can pass
    // i64::MIN while the sum is exactly it. A scale is at most 9, and i64
    // times 10^9 fits in i128.
    let unit = 10i128.pow(scale as u32);
    i64::try_from(i128::from(epoch) * unit + i128::from(frac))
        .map_err(|_| out_of_range("timestamp"))
}

fn parse_time_of_day(cell: &[u8], scale: u64) -> Result<(i64, i32), ArrowError> {
    // The sign is checked on the cell: a negative fraction below the scale is
    // dropped and would otherwise read as midnight.
    let (secs, frac) = parse_epoch_fraction(cell, scale)?;
    if cell.first() == Some(&b'-') || secs >= 86_400 {
        return Err(out_of_range("time of day"));
    }
    Ok((secs, frac))
}

fn check_fixed_precision(unscaled: i128, limit: u128, precision: u64) -> Result<(), ArrowError> {
    if unscaled.unsigned_abs() >= limit {
        return Err(ArrowError::InvalidArgumentError(format!(
            "numeric value exceeds precision {precision}",
        )));
    }
    Ok(())
}

/// Appends decimal digits to `value` without branching on each one; `bad` is
/// set when a byte is not a digit, and the value is then meaningless.
#[inline]
fn append_digits(digits: &[u8], mut value: i64, bad: &mut bool) -> i64 {
    for &b in digits {
        let digit = b.wrapping_sub(b'0');
        *bad |= digit > 9;
        value = value.wrapping_mul(10).wrapping_add(digit as i64);
    }
    value
}

/// Fast i64 parser for FIXED cells of at most 18 bytes, whose digits fit in
/// i64. `None` sends the cell to the checked parser: it has no digits, has a
/// byte that should be a digit and is not, or does not fit once scaled.
#[inline]
fn parse_i64_fixed(bytes: &[u8], scale: u32) -> Option<i64> {
    let (negative, unsigned) = match bytes.split_first() {
        Some((b'-', rest)) => (true, rest),
        _ => (false, bytes),
    };
    let mut bad = false;
    let abs = if scale == 0 {
        bad |= unsigned.is_empty();
        append_digits(unsigned, 0, &mut bad)
    } else {
        let (int_part, frac_part) = match memchr::memchr(b'.', unsigned) {
            Some(pos) => (&unsigned[..pos], &unsigned[pos + 1..]),
            None => (unsigned, &[] as &[u8]),
        };
        bad |= int_part.is_empty() && frac_part.is_empty();
        let abs_int = append_digits(int_part, 0, &mut bad);
        let take = frac_part.len().min(scale as usize);
        let frac = append_digits(&frac_part[..take], 0, &mut bad);
        // Digits past the scale are dropped, but only digits.
        append_digits(&frac_part[take..], 0, &mut bad);
        let frac_scaled = frac.checked_mul(10i64.checked_pow(scale - take as u32)?)?;
        abs_int
            .checked_mul(10i64.checked_pow(scale)?)?
            .checked_add(frac_scaled)?
    };
    (!bad).then(|| if negative { -abs } else { abs })
}

#[inline]
fn parse_i128_from_bytes(bytes: &[u8], scale: u32) -> Result<i128, ArrowError> {
    let too_wide = || {
        ArrowError::InvalidArgumentError(format!(
            "numeric value does not fit 38 digits at scale {scale}"
        ))
    };
    let (int_part, frac_part) = match memchr::memchr(b'.', bytes) {
        Some(pos) if scale != 0 => (&bytes[..pos], &bytes[pos + 1..]),
        _ => (bytes, &[] as &[u8]),
    };
    let negative = !int_part.is_empty() && int_part[0] == b'-';
    let digits = if negative { &int_part[1..] } else { int_part };
    // Every 38-digit number fits in i128, and the column's scale is at most
    // 38; the unchecked accumulation and fraction padding below rely on both.
    if digits.len() > 38 {
        return Err(too_wide());
    }
    if scale == 0 {
        return parse_int_bytes::<i128>(bytes);
    }
    if digits.is_empty() && frac_part.is_empty() {
        return Err(ArrowError::InvalidArgumentError(
            "empty numeric value".into(),
        ));
    }
    let abs_int: i128 = parse_uint_bytes(digits)?;

    let frac_scaled: i128 = if frac_part.is_empty() {
        0
    } else {
        let scale_usize = scale as usize;
        if frac_part.len() >= scale_usize {
            parse_uint_bytes(fraction_within_scale(frac_part, scale_usize)?)?
        } else {
            let base: i128 = parse_uint_bytes(frac_part)?;
            base * 10i128.pow((scale_usize - frac_part.len()) as u32)
        }
    };

    let unscaled = 10i128
        .checked_pow(scale)
        .and_then(|unit| abs_int.checked_mul(unit))
        .and_then(|scaled| scaled.checked_add(frac_scaled))
        .ok_or_else(too_wide)?;
    Ok(if negative { -unscaled } else { unscaled })
}

/// The first `scale` digits of a fraction at least that long. Digits past the
/// scale are dropped, but only digits.
#[inline]
fn fraction_within_scale(frac_part: &[u8], scale: usize) -> Result<&[u8], ArrowError> {
    let (kept, dropped) = frac_part.split_at(scale);
    if !dropped.iter().all(u8::is_ascii_digit) {
        return Err(invalid_digit());
    }
    Ok(kept)
}

#[inline]
fn parse_int_bytes<T>(bytes: &[u8]) -> Result<T, ArrowError>
where
    T: From<u8>
        + std::ops::Mul<Output = T>
        + std::ops::Add<Output = T>
        + std::ops::Neg<Output = T>
        + Copy,
{
    let (negative, digits) = match bytes.split_first() {
        Some((b'-', rest)) => (true, rest),
        _ => (false, bytes),
    };
    if digits.is_empty() {
        return Err(ArrowError::InvalidArgumentError(
            "empty numeric value".into(),
        ));
    }
    let v: T = parse_uint_bytes(digits)?;
    Ok(if negative { -v } else { v })
}

#[inline]
fn parse_uint_bytes<T>(bytes: &[u8]) -> Result<T, ArrowError>
where
    T: From<u8> + std::ops::Mul<Output = T> + std::ops::Add<Output = T> + Copy,
{
    // The most digits that always fit, so the accumulation below cannot wrap.
    let max_digits = match std::mem::size_of::<T>() {
        4 => 9,
        8 => 18,
        _ => 38,
    };
    if bytes.len() > max_digits {
        return Err(out_of_range("numeric value"));
    }
    let ten = T::from(10u8);
    let mut result = T::from(0u8);
    for &b in bytes {
        if !b.is_ascii_digit() {
            return Err(invalid_digit());
        }
        result = result * ten + T::from(b - b'0');
    }
    Ok(result)
}

#[inline]
fn parse_i32_from_bytes(bytes: &[u8]) -> Result<i32, ArrowError> {
    parse_int_bytes::<i32>(bytes)
}

#[inline]
fn split_tz(cell: &[u8]) -> Result<(&[u8], i32), ArrowError> {
    match memchr::memchr(b' ', cell) {
        Some(pos) => {
            // Minutes from UTC biased by 1440, so -24:00 to +24:00.
            let tz = parse_i32_from_bytes(&cell[pos + 1..])?;
            if !(0..=2880).contains(&tz) {
                return Err(out_of_range("timezone offset"));
            }
            Ok((&cell[..pos], tz))
        }
        None => Ok((cell, 1440)),
    }
}

fn parse_epoch_fraction(bytes: &[u8], scale: u64) -> Result<(i64, i32), ArrowError> {
    // The column's scale is at most nanoseconds; the i32 arithmetic below
    // relies on it.
    let negative = bytes.first() == Some(&b'-');
    let (epoch_part, frac_part) = match memchr::memchr(b'.', bytes) {
        Some(pos) => (&bytes[..pos], &bytes[pos + 1..]),
        None => (bytes, &[] as &[u8]),
    };
    let mut epoch: i64 = parse_int_bytes(epoch_part)?;
    let mut fraction: i32 = if frac_part.is_empty() {
        0
    } else {
        let scale_usize = scale as usize;
        if frac_part.len() >= scale_usize {
            parse_uint_bytes(fraction_within_scale(frac_part, scale_usize)?)?
        } else {
            let base: i32 = parse_uint_bytes(frac_part)?;
            base * 10i32.pow((scale_usize - frac_part.len()) as u32)
        }
    };
    if negative && fraction != 0 {
        epoch -= 1;
        fraction = 10i32.pow(scale as u32) - fraction;
    }
    Ok((epoch, fraction))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray};

    fn parse(row_types: Vec<RowType>, data: &[u8]) -> Vec<RecordBatch> {
        let parser = JsonChunkParser { row_types };
        parser
            .parse_chunk(data.to_vec(), None)
            .expect("parse_chunk failed")
    }

    #[test]
    fn parse_chunk_with_row_count_rejects_mismatch() {
        let parser = JsonChunkParser {
            row_types: vec![RowType::text("t", true, 64, 256)],
        };
        for expected_rows in [0, 1, 3] {
            let err = parser
                .parse_chunk(br#"["1"],["2"]"#.to_vec(), Some(expected_rows))
                .unwrap_err();
            assert_eq!(
                err.to_string(),
                format!(
                    "Json error: Malformed JSON chunk: expected {expected_rows} rows but got 2"
                ),
            );
        }
        // No body can match it, empty or not, so it is not reported as a
        // damaged one.
        for body in [br#"["1"],["2"]"#.as_slice(), b"", b" \n"] {
            assert_eq!(
                parser
                    .parse_chunk(body.to_vec(), Some(-1))
                    .unwrap_err()
                    .to_string(),
                "Invalid argument error: advertised row count is negative",
            );
        }
        for expected_rows in [Some(2), None] {
            let batches = parser
                .parse_chunk(br#"["1"],["2"]"#.to_vec(), expected_rows)
                .unwrap();
            assert_eq!(batches[0].num_rows(), 2);
        }
        let batches = parser.parse_chunk(vec![], Some(0)).unwrap();
        assert_eq!(batches[0].num_rows(), 0);
        assert_eq!(
            parser.parse_chunk(vec![], Some(1)).unwrap_err().to_string(),
            "Json error: Malformed JSON chunk: expected 1 rows but got 0",
        );
    }

    #[test]
    fn empty_chunk_has_the_schema_of_a_chunk_with_rows() {
        let parser = JsonChunkParser {
            row_types: vec![
                RowType::fixed("n", true, 10, 0),
                RowType::fixed("d", true, 10, 2),
                RowType::text("t", true, 64, 256),
            ],
        };
        let with_rows = parser
            .parse_chunk(br#"["1","1.50","a"]"#.to_vec(), Some(1))
            .unwrap();
        for data in [&b""[..], b"\n"] {
            let empty = parser.parse_chunk(data.to_vec(), Some(0)).unwrap();
            assert_eq!(empty.len(), 1);
            assert_eq!(empty[0].num_rows(), 0);
            assert_eq!(empty[0].schema(), with_rows[0].schema());
        }
    }

    #[test]
    fn chunk_data_without_column_metadata_is_rejected() {
        let parser = JsonChunkParser { row_types: vec![] };
        for data in [&b"garbage"[..], br#"["1"]"#, b"[]", b" \x0c"] {
            let err = parser.parse_chunk(data.to_vec(), None).unwrap_err();
            assert_eq!(
                err.to_string(),
                "Invalid argument error: chunk has data but no column metadata",
            );
        }
        for data in [&b""[..], b" \t\r\n"] {
            let batches = parser.parse_chunk(data.to_vec(), Some(0)).unwrap();
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
        }
    }

    #[test]
    fn truncated_final_row_returns_error() {
        let parser = JsonChunkParser {
            row_types: vec![RowType::text("t", true, 64, 256)],
        };
        let err = parser
            .parse_chunk(br#"["1"],["2""#.to_vec(), None)
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Json error: Malformed JSON chunk: truncated row"
        );
    }

    #[test]
    fn unterminated_string_returns_error() {
        let parser = JsonChunkParser {
            row_types: vec![RowType::text("t", true, 64, 256)],
        };
        for data in [br#"["1"],["2"#.as_slice(), br#"["ends with \"#.as_slice()] {
            let err = parser.parse_chunk(data.to_vec(), None).unwrap_err();
            assert_eq!(
                err.to_string(),
                "Json error: Malformed JSON chunk: truncated row"
            );
        }
    }

    #[test]
    fn wrong_cell_count_in_a_row_returns_error() {
        let parser = JsonChunkParser {
            row_types: vec![
                RowType::text("a", true, 64, 256),
                RowType::text("b", true, 64, 256),
            ],
        };
        for (data, message) in [
            (
                r#"["1"]"#,
                "Invalid argument error: Expected 2 columns but got 1",
            ),
            (
                r#"[]"#,
                "Invalid argument error: Expected 2 columns but got 0",
            ),
            (
                r#"["1","2","3"]"#,
                "Invalid argument error: Row has more columns than expected (2)",
            ),
        ] {
            assert_eq!(
                parser
                    .parse_chunk(data.as_bytes().to_vec(), None)
                    .unwrap_err()
                    .to_string(),
                message,
            );
        }
    }

    #[test]
    fn vector_elements_outside_their_width_are_rejected() {
        for (element_type, cell) in [
            (VectorElementType::Int32, "[4294967297]"),
            (VectorElementType::Int32, "[-2147483649]"),
            (VectorElementType::Float32, "[1e100]"),
            (VectorElementType::Float32, "[1e-100]"),
            // Zero and infinity as f64 already.
            (VectorElementType::Float32, "[1e-400]"),
            (VectorElementType::Float32, "[-1e400]"),
        ] {
            let parser = JsonChunkParser {
                row_types: vec![RowType::vector("v", true, 1, element_type)],
            };
            assert_eq!(
                parser
                    .parse_chunk(format!(r#"["{cell}"]"#).into_bytes(), None)
                    .unwrap_err()
                    .to_string(),
                "Invalid argument error: VECTOR element out of range",
                "{cell}",
            );
        }
        // The widest values, and ordinary f32 rounding, still decode.
        for (element_type, cell) in [
            (VectorElementType::Int32, "[2147483647]"),
            (VectorElementType::Int32, "[-2147483648]"),
            (VectorElementType::Float32, "[3.4028234e38]"),
            (VectorElementType::Float32, "[0.1]"),
            (VectorElementType::Float32, "[0.0]"),
            (VectorElementType::Float32, "[-0.0]"),
            (VectorElementType::Float32, "[0e10]"),
            (VectorElementType::Int32, "[ 1 ]"),
            // Subnormal in f32.
            (VectorElementType::Float32, "[1e-45]"),
        ] {
            let batches = parse(
                vec![RowType::vector("v", true, 1, element_type)],
                format!(r#"["{cell}"]"#).as_bytes(),
            );
            assert_eq!(batches[0].num_rows(), 1, "{cell}");
        }
    }

    #[test]
    fn inline_rowset_with_no_rows_and_no_columns_is_an_empty_batch() {
        let mut reader = convert_string_rowset_to_arrow_reader(&[], &[]).unwrap();
        assert!(reader.schema().fields().is_empty());
        assert_eq!(reader.next().unwrap().unwrap().num_rows(), 0);
        assert!(reader.next().is_none());
    }

    #[test]
    fn decode_errors_do_not_quote_the_row() {
        for (row_type, data) in [
            (RowType::text("t", true, 64, 256), r#"["SECRET\u12"]"#),
            (RowType::text("t", true, 64, 256), r#"["SECRET" x]"#),
            (RowType::boolean("b", true), r#"["SECRET"]"#),
            (RowType::fixed("n", true, 10, 0), r#"["1SECRET"]"#),
            (RowType::binary("b", true, 64, 64), r#"["SECRET"]"#),
            (
                RowType::vector("v", true, 1, VectorElementType::Int32),
                r#"["\"SECRET\""]"#,
            ),
        ] {
            let parser = JsonChunkParser {
                row_types: vec![row_type],
            };
            let err = parser
                .parse_chunk(data.as_bytes().to_vec(), None)
                .unwrap_err()
                .to_string();
            assert!(!err.contains("SECRET"), "{err}");
        }
    }

    /// gosnowflake replaces a lone surrogate escape with U+FFFD; both scanners
    /// here reject it, along with every other malformed `\u` escape. An error
    /// raised by the JSON library itself is pinned by variant only, because its
    /// category names belong to the library.
    #[test]
    fn malformed_unicode_escapes_are_rejected() {
        let parser = JsonChunkParser {
            row_types: vec![RowType::text("t", true, 64, 256)],
        };
        for data in [
            r#"["\ud800"]"#,
            r#"["\udc00"]"#,
            r#"["\ud800\u0041"]"#,
            r#"["\uzzzz"]"#,
        ] {
            let err = parser
                .parse_chunk(data.as_bytes().to_vec(), None)
                .unwrap_err();
            #[cfg(feature = "sonic-json")]
            assert_eq!(
                err.to_string(),
                "Json error: Invalid string escape at column 0",
                "{data}",
            );
            #[cfg(not(feature = "sonic-json"))]
            assert!(matches!(err, ArrowError::JsonError(_)), "{data}: {err}");
        }
        let err = parser
            .parse_chunk(br#"["\u12"]"#.to_vec(), None)
            .unwrap_err();
        assert!(matches!(err, ArrowError::JsonError(_)), "{err}");
        let batches = parse(
            vec![RowType::text("t", true, 64, 256)],
            br#"["\ud83d\ude00"]"#,
        );
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(col.value(0), "\u{1f600}");
    }

    #[test]
    fn garbage_outside_rows_returns_error() {
        let parser = JsonChunkParser {
            row_types: vec![RowType::text("t", true, 64, 256)],
        };
        for (data, offset) in [
            (br#"["1"] xyz ["2"]"#.as_slice(), 6),
            (br#""ignored",["1"]"#.as_slice(), 0),
            (br#"["1"] null"#.as_slice(), 6),
            (br#"["1"]]"#.as_slice(), 5),
        ] {
            assert_eq!(
                parser
                    .parse_chunk(data.to_vec(), None)
                    .unwrap_err()
                    .to_string(),
                format!("Json error: Malformed JSON chunk: unexpected byte at offset {offset}"),
            );
        }
    }

    #[test]
    fn invalid_top_level_commas_return_error() {
        let parser = JsonChunkParser {
            row_types: vec![RowType::text("t", true, 64, 256)],
        };
        for (data, expected_rows, offset) in [
            (r#",["1"],["2"]"#, 2, 0),
            (r#"["1"],,["2"]"#, 2, 6),
            ("[\"1\"], \n , [\"2\"]", 2, 9),
            (r#"["1"],,"#, 1, 6),
            (",", 0, 0),
            (" \n , \t ", 0, 3),
        ] {
            assert_eq!(
                parser
                    .parse_chunk(data.as_bytes().to_vec(), Some(expected_rows))
                    .unwrap_err()
                    .to_string(),
                format!("Json error: Malformed JSON chunk: unexpected byte at offset {offset}"),
            );
        }
    }

    #[test]
    fn rows_without_comma_or_newline_return_error() {
        let parser = JsonChunkParser {
            row_types: vec![RowType::text("t", true, 64, 256)],
        };
        for (data, offset) in [
            (r#"["1"]["2"]"#, 5),
            (r#"["1"] ["2"]"#, 6),
            ("[\"1\"]\t [\"2\"]", 7),
            ("\n[\"1\"][\"2\"]", 6),
            ("[\n\"1\"][\"2\"]", 6),
            ("[\"1\"]\r[\"2\"]", 6),
        ] {
            assert_eq!(
                parser
                    .parse_chunk(data.as_bytes().to_vec(), Some(2))
                    .unwrap_err()
                    .to_string(),
                format!("Json error: Malformed JSON chunk: unexpected byte at offset {offset}"),
            );
        }
    }

    #[test]
    fn supported_row_delimiters_preserve_values() {
        let parser = JsonChunkParser {
            row_types: vec![RowType::text("t", true, 64, 256)],
        };
        for data in [
            r#"["1"],["2"]"#,
            "[\"1\"]\n[\"2\"]",
            "[\"1\"]\r\n[\"2\"],\r\n",
            " \n [\"1\"] \n , \t [\"2\"] \n , \t ",
        ] {
            let batches = parser
                .parse_chunk(data.as_bytes().to_vec(), Some(2))
                .unwrap();
            let col = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            assert_eq!(col.len(), 2);
            assert_eq!(col.value(0), "1");
            assert_eq!(col.value(1), "2");
        }
        for data in ["", " \t\r\n"] {
            let batches = parser
                .parse_chunk(data.as_bytes().to_vec(), Some(0))
                .unwrap();
            assert_eq!(batches[0].num_rows(), 0);
        }
    }

    #[test]
    fn form_feed_and_bom_are_rejected() {
        let parser = JsonChunkParser {
            row_types: vec![RowType::text("t", true, 64, 256)],
        };
        for (data, offset) in [
            (b"[\"1\"]\x0c,[\"2\"]".as_slice(), 5),
            (b"\xef\xbb\xbf[\"1\"]".as_slice(), 0),
        ] {
            assert_eq!(
                parser
                    .parse_chunk(data.to_vec(), None)
                    .unwrap_err()
                    .to_string(),
                format!("Json error: Malformed JSON chunk: unexpected byte at offset {offset}"),
            );
        }
    }

    #[test]
    fn escaped_quote_and_delimiters_inside_string_preserve_value() {
        let batches = parse(
            vec![RowType::text("t", true, 64, 256)],
            br#"["a\"],b"],["next"]"#,
        );
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(col.len(), 2);
        assert_eq!(col.value(0), "a\"],b");
        assert_eq!(col.value(1), "next");
    }

    #[test]
    fn nested_array_value_is_rejected() {
        let parser = JsonChunkParser {
            row_types: vec![RowType::text("t", true, 64, 256)],
        };
        assert_eq!(
            parser
                .parse_chunk(br#"[["nested"]]"#.to_vec(), None)
                .unwrap_err()
                .to_string(),
            "Json error: Expected string or null at column 0",
        );
    }

    #[test]
    fn string_rowset_wrong_cell_count_returns_error() {
        let row_types = vec![RowType::text("t", true, 64, 256)];
        for (row, message) in [
            (
                vec![Some("first".to_string()), None],
                "Invalid argument error: Row has more columns than expected (1)",
            ),
            (
                vec![Some("first".to_string()), Some("extra".to_string())],
                "Invalid argument error: Row has more columns than expected (1)",
            ),
            (
                vec![],
                "Invalid argument error: Expected 1 columns but got 0",
            ),
        ] {
            let rowset = vec![vec![Some("full".to_string())], row];
            let Err(ChunkError::ChunkRead { source, .. }) =
                convert_string_rowset_to_arrow_reader(&rowset, &row_types)
            else {
                panic!("expected a column-count error");
            };
            assert_eq!(source.to_string(), message);
        }
    }

    #[test]
    fn invalid_utf8_outside_strings_is_rejected() {
        let parser = JsonChunkParser {
            row_types: vec![RowType::text("t", true, 64, 256)],
        };
        // The offset counts original bytes: the replaced row before it is two
        // bytes longer once `\xff` becomes U+FFFD.
        for (data, message) in [
            (
                b"[\"\xff\"]\xff".as_slice(),
                "Json error: Malformed JSON chunk: unexpected byte at offset 5",
            ),
            (
                b"[\"\xff\"],\xff[\"1\"]".as_slice(),
                "Json error: Malformed JSON chunk: unexpected byte at offset 6",
            ),
        ] {
            assert_eq!(
                parser
                    .parse_chunk(data.to_vec(), None)
                    .unwrap_err()
                    .to_string(),
                message,
            );
        }
        // Inside a row the byte becomes U+FFFD, which the JSON library rejects
        // with its own message.
        let err = parser
            .parse_chunk(b"[\xff\"1\"]".to_vec(), None)
            .unwrap_err();
        assert!(matches!(err, ArrowError::JsonError(_)), "{err}");
    }

    #[test]
    fn malformed_numeric_cells_are_rejected() {
        // The scaled parsers report the part of the cell they could not read.
        for (row_type, data, digits) in [
            (
                RowType::fixed("n", true, 10, 0),
                b"[\"1x\"]".as_slice(),
                "1x",
            ),
            (
                RowType::fixed("n", true, 10, 2),
                b"[\"1.23x\"]".as_slice(),
                "23x",
            ),
            (
                RowType::fixed("n", true, 10, 2),
                b"[\"1.2399\"]".as_slice(),
                "",
            ),
            (
                RowType::fixed("n", true, 38, 18),
                b"[\"1.\xff\"]".as_slice(),
                "\u{fffd}",
            ),
            (
                RowType::timestamp_ntz("ts", true, 3),
                b"[\"1609459200.123\xff\"]".as_slice(),
                "123\u{fffd}",
            ),
            (
                RowType::fixed("n", true, 10, 0),
                b"[\"1\xff\"]".as_slice(),
                "1\u{fffd}",
            ),
            (
                RowType::fixed("n", true, 10, 2),
                b"[\"1.\xff\"]".as_slice(),
                "\u{fffd}",
            ),
            (
                RowType::fixed("n", true, 10, 2),
                b"[\"1.23\xff\"]".as_slice(),
                "23\u{fffd}",
            ),
        ] {
            let parser = JsonChunkParser {
                row_types: vec![row_type],
            };
            let parsed = parser.parse_chunk(data.to_vec(), None);
            // Extra digits past the scale are still dropped.
            if digits.is_empty() {
                let batches = parsed.unwrap();
                let col = batches[0]
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                assert_eq!(col.value(0), 123);
                continue;
            }
            assert_eq!(
                parsed.unwrap_err().to_string(),
                "Invalid argument error: invalid digit in numeric value",
                "{digits:?}",
            );
        }
    }

    #[test]
    fn column_metadata_the_builders_cannot_hold_is_rejected() {
        for (row_type, message) in [
            (
                // Truncates to scale 2 as a u32.
                RowType::fixed("n", true, 10, 4_294_967_298),
                "FIXED column 'n' has precision 10 and scale 4294967298; \
                 precision must be 1 to 38 and scale at most the precision",
            ),
            (
                RowType::fixed("n", true, 38, 40),
                "FIXED column 'n' has precision 38 and scale 40; \
                 precision must be 1 to 38 and scale at most the precision",
            ),
            (
                RowType::timestamp_ntz("ts", true, 10),
                "TIMESTAMP_NTZ column 'ts' has scale 10; the most is 9",
            ),
            (
                RowType::vector("v", true, 4097, VectorElementType::Int32),
                "VECTOR column 'v' has dimension 4097; the most is 4096",
            ),
        ] {
            let message = format!("Invalid argument error: {message}");
            let parser = JsonChunkParser {
                row_types: vec![row_type.clone()],
            };
            // With a null cell, with no rows, and through the inline rowset.
            for data in [b"[null]".as_slice(), b""] {
                assert_eq!(
                    parser
                        .parse_chunk(data.to_vec(), None)
                        .unwrap_err()
                        .to_string(),
                    message,
                );
            }
            let Err(ChunkError::ChunkRead { source, .. }) =
                convert_string_rowset_to_arrow_reader(&[vec![None]], &[row_type])
            else {
                panic!("expected a chunk read error");
            };
            assert_eq!(source.to_string(), message);
        }
    }

    #[test]
    fn temporal_cells_outside_their_range_are_rejected() {
        for (row_type, cell, message) in [
            (
                RowType::time("t", true, 0),
                "4294967297",
                "time of day out of range",
            ),
            (
                RowType::time("t", true, 0),
                "86400",
                "time of day out of range",
            ),
            (
                RowType::time("t", true, 9),
                "-0.5",
                "time of day out of range",
            ),
            // The fraction is below the scale and dropped; the sign is not.
            (
                RowType::time("t", true, 0),
                "-0.5",
                "time of day out of range",
            ),
            (
                RowType::time("t", true, 3),
                "-0.0001",
                "time of day out of range",
            ),
            (
                RowType::timestamp_ntz("ts", true, 3),
                "18446744073709552",
                "timestamp out of range",
            ),
            (
                RowType::timestamp_tz("ts", true, 3),
                "18446744073709552 1440",
                "timestamp out of range",
            ),
            (
                RowType::timestamp_ntz("ts", true, 0),
                "18446744073709551617",
                "numeric value out of range",
            ),
            (
                RowType::date("d", true),
                "4294967297",
                "numeric value out of range",
            ),
            (
                RowType::timestamp_tz("ts", true, 3),
                "0 2881",
                "timezone offset out of range",
            ),
            (
                RowType::timestamp_tz("ts", true, 9),
                "0 2881",
                "timezone offset out of range",
            ),
            (
                RowType::timestamp_tz("ts", true, 3),
                "0 -1",
                "timezone offset out of range",
            ),
        ] {
            let parser = JsonChunkParser {
                row_types: vec![row_type],
            };
            assert_eq!(
                parser
                    .parse_chunk(format!(r#"["{cell}"]"#).into_bytes(), None)
                    .unwrap_err()
                    .to_string(),
                format!("Invalid argument error: {message}"),
            );
        }
        // The last instant of a day, and a pre-epoch fraction, still decode.
        for (row_type, cell) in [
            (RowType::time("t", true, 9), "86399.999999999"),
            (RowType::time("t", true, 0), "86399"),
            (RowType::time("t", true, 0), "0.5"),
            (RowType::timestamp_ntz("ts", true, 3), "-1.5"),
            (RowType::timestamp_tz("ts", true, 3), "0 0"),
            (RowType::timestamp_tz("ts", true, 9), "0 2880"),
            (RowType::timestamp_tz("ts", true, 3), "0"),
        ] {
            let batches = parse(vec![row_type], format!(r#"["{cell}"]"#).as_bytes());
            assert_eq!(batches[0].num_rows(), 1, "{cell}");
        }
    }

    #[test]
    fn numeric_cells_without_digits_are_rejected() {
        for scale in [0, 2] {
            let parser = JsonChunkParser {
                row_types: vec![RowType::fixed("n", true, 10, scale)],
            };
            for data in [r#"[""]"#, r#"["-"]"#] {
                assert_eq!(
                    parser
                        .parse_chunk(data.as_bytes().to_vec(), None)
                        .unwrap_err()
                        .to_string(),
                    "Invalid argument error: empty numeric value",
                    "{data} at scale {scale}",
                );
            }
        }
    }

    #[test]
    fn fixed_column_type_follows_the_declared_precision() {
        // A small chunk, a large one and an empty one of the same column must
        // agree, or the stream that carries them fails.
        for (precision, small, large) in [
            (18, "1", "999999999999999999"),
            (19, "1", "9999999999999999999"),
            (38, "1", "10000000000000000000"),
        ] {
            let parser = JsonChunkParser {
                row_types: vec![RowType::fixed("n", true, precision, 0)],
            };
            let schemas: Vec<_> = [format!(r#"["{small}"]"#), format!(r#"["{large}"]"#)]
                .into_iter()
                .map(|chunk| parser.parse_chunk(chunk.into_bytes(), Some(1)).unwrap()[0].schema())
                .chain([parser.parse_chunk(vec![], Some(0)).unwrap()[0].schema()])
                .chain([convert_string_rowset_to_arrow_reader(
                    &[vec![Some(small.to_string())]],
                    &parser.row_types,
                )
                .unwrap()
                .schema()])
                .collect();
            let expected = if precision <= 18 {
                DataType::Int64
            } else {
                DataType::Decimal128(precision as u8, 0)
            };
            for schema in schemas {
                assert_eq!(
                    schema.field(0).data_type(),
                    &expected,
                    "precision {precision}"
                );
            }
        }
    }

    #[test]
    fn day_time_interval_type_follows_the_metadata() {
        // 120000 days in nanoseconds, beyond i64.
        const LARGE: &str = "10368000000000000000";
        for (precision, expected) in [
            (9, DataType::Decimal128(38, 0)),
            (147, DataType::Int64),
            (149, DataType::Int64),
            (153, DataType::Decimal128(38, 0)),
        ] {
            let parser = JsonChunkParser {
                row_types: vec![RowType::interval_day_second("i", true, precision, 9)],
            };
            for data in [br#"["86400000000000"]"#.as_slice(), b""] {
                let batches = parser.parse_chunk(data.to_vec(), None).unwrap();
                assert_eq!(
                    batches[0].schema().field(0).data_type(),
                    &expected,
                    "precision {precision}"
                );
            }
            let large = parser.parse_chunk(format!(r#"["{LARGE}"]"#).into_bytes(), None);
            if expected == DataType::Int64 {
                assert_eq!(
                    large.unwrap_err().to_string(),
                    "Invalid argument error: interval out of range"
                );
                // 99999 days: the 19-digit top of DAY(5) TO SECOND.
                let widest = br#"["8639913600000000000"]"#.to_vec();
                assert_eq!(parser.parse_chunk(widest, None).unwrap()[0].num_rows(), 1);
            } else {
                assert_eq!(large.unwrap()[0].schema().field(0).data_type(), &expected);
            }
        }
    }

    #[test]
    fn short_fixed_cell_that_overflows_i64_once_scaled_is_promoted() {
        let batches = parse(vec![RowType::fixed("n", true, 38, 18)], br#"["10.5"]"#);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Decimal128Array>()
            .unwrap();
        assert_eq!(col.value(0), 10_500_000_000_000_000_000);
    }

    #[test]
    fn fixed_cell_outside_the_declared_precision_is_rejected() {
        for (precision, scale, cell) in [
            (38, 37, "10"),
            (38, 37, "-10"),
            (20, 0, "100000000000000000000"),
        ] {
            let parser = JsonChunkParser {
                row_types: vec![RowType::fixed("n", true, precision, scale)],
            };
            assert_eq!(
                parser
                    .parse_chunk(format!(r#"["{cell}"]"#).into_bytes(), None)
                    .unwrap_err()
                    .to_string(),
                format!("Invalid argument error: numeric value exceeds precision {precision}"),
                "{cell}",
            );
        }
        // The largest magnitudes each column can hold.
        for (precision, scale, cell) in [
            (38, 37, "9.9999999999999999999999999999999999999"),
            (10, 0, "-9999999999"),
            (10, 2, "99999999.99"),
            // Up to 18 digits the storage is the only bound, as in gosnowflake.
            (10, 0, "10000000000"),
            (10, 2, "100000000.00"),
            (18, 0, "9223372036854775807"),
        ] {
            let batches = parse(
                vec![RowType::fixed("n", true, precision, scale)],
                format!(r#"["{cell}"]"#).as_bytes(),
            );
            assert_eq!(batches[0].num_rows(), 1, "{cell}");
        }
        let parser = JsonChunkParser {
            row_types: vec![RowType::fixed("n", true, 18, 0)],
        };
        assert_eq!(
            parser
                .parse_chunk(br#"["9223372036854775808"]"#.to_vec(), None)
                .unwrap_err()
                .to_string(),
            "Invalid argument error: numeric value out of range",
        );
    }

    #[test]
    fn negative_fractional_timestamp_at_the_i64_floor_decodes() {
        // The floored epoch times 10^7 is below i64::MIN; the sum is exactly it.
        let batches = parse(
            vec![RowType::timestamp_ntz("ts", true, 7)],
            br#"["-922337203685.4775808"]"#,
        );
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(col.value(0), i64::MIN);
        let parser = JsonChunkParser {
            row_types: vec![RowType::timestamp_ntz("ts", true, 7)],
        };
        assert_eq!(
            parser
                .parse_chunk(br#"["-922337203685.4775809"]"#.to_vec(), None)
                .unwrap_err()
                .to_string(),
            "Invalid argument error: timestamp out of range",
        );
    }

    #[test]
    fn vector_with_the_wrong_element_count_reports_the_count() {
        let parser = JsonChunkParser {
            row_types: vec![RowType::vector("v", true, 2, VectorElementType::Int32)],
        };
        for (cell, count) in [
            ("[1]", 1),
            ("[1,2,3]", 3),
            ("[1,2,3,4,5,6,7]", 7),
            ("[]", 0),
        ] {
            assert_eq!(
                parser
                    .parse_chunk(format!(r#"["{cell}"]"#).into_bytes(), None)
                    .unwrap_err()
                    .to_string(),
                format!("Invalid argument error: VECTOR expected 2 elements, got {count}"),
            );
        }
        // Past the kept elements the array is still checked as JSON.
        assert_eq!(
            parser
                .parse_chunk(br#"["[1,2,3,x]"]"#.to_vec(), None)
                .unwrap_err()
                .to_string(),
            "Invalid argument error: VECTOR value must be a JSON array",
        );
    }

    #[test]
    fn vector_float_rounds_once() {
        // Just above the midpoint between 1.0f32 and its successor; through
        // f64 it lands on the midpoint and rounds down.
        let batches = parse(
            vec![RowType::vector("v", true, 1, VectorElementType::Float32)],
            br#"["[1.0000000596046448]"]"#,
        );
        let list = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::FixedSizeListArray>()
            .unwrap();
        let values = list
            .values()
            .as_any()
            .downcast_ref::<arrow::array::Float32Array>()
            .unwrap();
        assert_eq!(values.value(0), f32::from_bits(1.0f32.to_bits() + 1));
    }

    #[test]
    fn null_vectors_cannot_outgrow_one_array() {
        // 2 GiB of child values is 131072 rows of 4096 four-byte elements; the
        // check is on the builder, so a few rows show it without the memory.
        let mut values =
            VectorValuesBuilder::Int32(arrow::array::PrimitiveBuilder::with_capacity(0));
        check_vector_room(&values, 4096).unwrap();
        push_vector_placeholders(&mut values, 4096);
        assert_eq!(
            check_vector_room(&values, i32::MAX as usize / 4)
                .unwrap_err()
                .to_string(),
            "Invalid argument error: VECTOR column exceeds 2 GiB in one chunk",
        );
    }

    #[test]
    fn truncated_multibyte_sequence_is_replaced_per_byte() {
        // Go's JSON decoder writes one U+FFFD for each invalid byte.
        let batches = parse(
            vec![RowType::text("t", true, 64, 256)],
            b"[\"a\xe2\x82b\"],[\"\xf0\x9f\x98\"],[\"\xff\"]",
        );
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(col.value(0), "a\u{fffd}\u{fffd}b");
        assert_eq!(col.value(1), "\u{fffd}\u{fffd}\u{fffd}");
        assert_eq!(col.value(2), "\u{fffd}");
    }

    #[test]
    fn fixed_cell_wider_than_38_digits_is_rejected() {
        // 2^128 + 1, which wraps to 1 in an unchecked i128 accumulation.
        const WRAPS_TO_ONE: &str = "340282366920938463463374607431768211457";
        for (scale, cell) in [
            (37, "100".to_string()),
            (2, format!("{WRAPS_TO_ONE}.0")),
            (0, WRAPS_TO_ONE.to_string()),
            (0, format!("-{WRAPS_TO_ONE}")),
        ] {
            let parser = JsonChunkParser {
                row_types: vec![RowType::fixed("n", true, 38, scale)],
            };
            assert_eq!(
                parser
                    .parse_chunk(format!(r#"["{cell}"]"#).into_bytes(), None)
                    .unwrap_err()
                    .to_string(),
                format!(
                    "Invalid argument error: numeric value does not fit 38 digits at scale {scale}"
                ),
                "{cell}",
            );
        }
    }

    #[test]
    fn invalid_utf8_is_replaced() {
        let batches = parse(
            vec![RowType::text("t", true, 64, 256)],
            b"[\"a\xffb\"],[\"\xc3\"],[\"valid\"]",
        );
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(col.len(), 3);
        assert_eq!(col.value(0), "a\u{fffd}b");
        assert_eq!(col.value(1), "\u{fffd}");
        assert_eq!(col.value(2), "valid");
    }

    #[test]
    fn fixed_integers_scale0() {
        let rt = vec![RowType::fixed("n", true, 10, 0)];
        let data = b"[\"42\"],\n[\"-7\"],\n[\"0\"],\n[null],\n";
        let batches = parse(rt, data);
        assert_eq!(batches.len(), 1);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(col.len(), 4);
        assert_eq!(col.value(0), 42);
        assert_eq!(col.value(1), -7);
        assert_eq!(col.value(2), 0);
        assert!(col.is_null(3));
    }

    #[test]
    fn fixed_decimals_scale2() {
        let rt = vec![RowType::fixed("d", true, 10, 2)];
        let data = b"[\"3.14\"],\n[\"-0.01\"],\n[null],\n";
        let batches = parse(rt, data);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(col.value(0), 314);
        assert_eq!(col.value(1), -1);
        assert!(col.is_null(2));
    }

    #[test]
    fn fixed_i64_to_i128_promotion() {
        let rt = vec![RowType::fixed("big", true, 38, 0)];
        let data = b"[\"5\"],\n[\"99999999999999999999\"],\n[null],\n";
        let batches = parse(rt, data);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Decimal128Array>()
            .unwrap();
        assert_eq!(col.len(), 3);
        assert_eq!(col.value(0), 5);
        assert_eq!(col.value(1), 99999999999999999999i128);
        assert!(col.is_null(2));
    }

    #[test]
    fn text_values_and_nulls() {
        let rt = vec![RowType::text("t", true, 64, 256)];
        let data = b"[\"hello\"],\n[null],\n[\"world\"],\n";
        let batches = parse(rt, data);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(col.value(0), "hello");
        assert!(col.is_null(1));
        assert_eq!(col.value(2), "world");
    }

    #[test]
    fn ip_address_values_stay_canonical_text() {
        let rt = vec![RowType::ip_address("ip", true)];
        let data = b"[\"192.168.0.1\"],\n[null],\n[\"2001:db8::1\"],\n";
        let batches = parse(rt, data);
        let field = batches[0].schema().field(0).clone();
        assert_eq!(
            field.metadata().get("logicalType"),
            Some(&"IPADDRESS".to_string())
        );
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(col.value(0), "192.168.0.1");
        assert!(col.is_null(1));
        assert_eq!(col.value(2), "2001:db8::1");
    }

    #[test]
    fn single_line_comma_separated_rows() {
        // Real Snowflake JSON result chunks are a single line of comma-separated
        // row arrays with NO newline delimiters and spaces inside the arrays.
        // The parser must emit every row, not just the first.
        let rt = vec![
            RowType::text("name", true, 64, 256),
            RowType::text("size", true, 64, 256),
        ];
        let data = br#"[ "a/f0.csv", "32" ], [ "a/f1.csv", "64" ], [ "a/f2.csv", null ]"#;
        let batches = parse(rt, data);
        let total: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total, 3, "all single-line rows must be parsed");
        let names = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(0), "a/f0.csv");
        assert_eq!(names.value(1), "a/f1.csv");
        assert_eq!(names.value(2), "a/f2.csv");
        let sizes = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(sizes.value(0), "32");
        assert_eq!(sizes.value(1), "64");
        assert!(sizes.is_null(2));
    }

    #[test]
    fn brackets_inside_string_values_do_not_split_rows() {
        // A `]` or `[` inside a quoted value must not be treated as a row
        // boundary by the depth scanner.
        let rt = vec![RowType::text("t", true, 64, 256)];
        let data = br#"[ "a]b[c" ], [ "x,y]z" ]"#;
        let batches = parse(rt, data);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(col.len(), 2);
        assert_eq!(col.value(0), "a]b[c");
        assert_eq!(col.value(1), "x,y]z");
    }

    #[test]
    fn boolean_values() {
        let rt = vec![RowType::boolean("b", true)];
        let data = b"[\"true\"],\n[\"false\"],\n[\"1\"],\n[\"0\"],\n[null],\n";
        let batches = parse(rt, data);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(col.value(0));
        assert!(!col.value(1));
        assert!(col.value(2));
        assert!(!col.value(3));
        assert!(col.is_null(4));
    }

    #[test]
    fn malformed_decfloat_values_are_rejected() {
        for (cell, message) in [
            ("--1", "invalid DECFLOAT value"),
            ("-", "invalid DECFLOAT value"),
            ("1.2.3", "invalid DECFLOAT value"),
            ("1x", "invalid DECFLOAT value"),
            ("1e", "invalid DECFLOAT value"),
            ("+1", "invalid DECFLOAT value"),
            // The trailing zero carries the exponent past i16.
            ("10e32767", "DECFLOAT exponent out of range"),
            ("1e-32769", "DECFLOAT exponent out of range"),
            ("0.1e-32768", "DECFLOAT exponent out of range"),
        ] {
            assert_eq!(
                parse_decfloat_str(cell).unwrap_err().to_string(),
                format!("Invalid argument error: {message}"),
                "{cell}",
            );
        }
        assert_eq!(parse_decfloat_str("-1.50E2").unwrap(), (1, vec![0xF1]));
        assert_eq!(parse_decfloat_str("1e32767").unwrap(), (32767, vec![1]));
    }

    #[test]
    fn real_values_outside_f64_are_rejected() {
        let parser = JsonChunkParser {
            row_types: vec![RowType::real("r", true)],
        };
        for cell in ["1e400", "-1e400", "1e-400", "-0.1e-400"] {
            assert_eq!(
                parser
                    .parse_chunk(format!(r#"["{cell}"]"#).into_bytes(), None)
                    .unwrap_err()
                    .to_string(),
                "Invalid argument error: real value out of range",
                "{cell}",
            );
        }
        let batches = parse(
            vec![RowType::real("r", true)],
            br#"["inf"],["-inf"],["NaN"],["0"],["-0.0"],["0e400"],["5e-324"]"#,
        );
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(col.value(0), f64::INFINITY);
        assert_eq!(col.value(1), f64::NEG_INFINITY);
        assert!(col.value(2).is_nan());
        assert_eq!(col.value(5), 0.0);
        assert_eq!(col.value(6), 5e-324);
    }

    #[test]
    fn real_values() {
        let rt = vec![RowType::real("r", true)];
        let data = b"[\"1.5\"],\n[\"-2.25\"],\n[null],\n";
        let batches = parse(rt, data);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!((col.value(0) - 1.5).abs() < f64::EPSILON);
        assert!((col.value(1) + 2.25).abs() < f64::EPSILON);
        assert!(col.is_null(2));
    }

    #[test]
    fn date_values() {
        let rt = vec![RowType::date("d", true)];
        let data = b"[\"19000\"],\n[null],\n[\"0\"],\n";
        let batches = parse(rt, data);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::PrimitiveArray<arrow::datatypes::Date32Type>>()
            .unwrap();
        assert_eq!(col.value(0), 19000);
        assert!(col.is_null(1));
        assert_eq!(col.value(2), 0);
    }

    #[test]
    fn timestamp_i64_scale3() {
        let rt = vec![RowType::timestamp_ntz("ts", true, 3)];
        let data = b"[\"1609459200.123\"],\n[null],\n";
        let batches = parse(rt, data);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(col.value(0), 1609459200 * 1000 + 123);
        assert!(col.is_null(1));
    }

    #[test]
    fn timestamp_tz2_scale3() {
        let rt = vec![RowType::timestamp_tz("ts", true, 3)];
        let data = b"[\"1609459200.123 1500\"],\n[null],\n";
        let batches = parse(rt, data);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::StructArray>()
            .unwrap();
        assert_eq!(col.len(), 2);
        assert!(!col.is_null(0));
        assert!(col.is_null(1));
        let epoch = col.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(epoch.value(0), 1609459200 * 1000 + 123);
        let tz = col.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(tz.value(0), 1500);
    }

    #[test]
    fn timestamp_tz3_pre_epoch_fraction_floors_the_epoch() {
        let rt = vec![RowType::timestamp_tz("ts", true, 9)];
        let data = b"[\"-1.250000000 1440\"],\n";
        let batches = parse(rt, data);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::StructArray>()
            .unwrap();
        let epoch = col.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let frac = col.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(epoch.value(0), -2);
        assert_eq!(frac.value(0), 750_000_000);
    }

    #[test]
    fn timestamp_i64_negative_subsecond_scale3() {
        let rt = vec![RowType::timestamp_ntz("ts", true, 3)];
        let data = b"[\"-1.750\"],\n[\"-0.001\"],\n";
        let batches = parse(rt, data);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(col.value(0), -1750);
        assert_eq!(col.value(1), -1);
    }

    #[test]
    fn timestamp_struct_negative_subsecond_scale9() {
        let rt = vec![RowType::timestamp_ntz("ts", true, 9)];
        let data = b"[\"-0.999999999\"],\n[\"-62030905199.000000001\"],\n";
        let batches = parse(rt, data);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::StructArray>()
            .unwrap();
        let epoch = col.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let frac = col.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(epoch.value(0), -1);
        assert_eq!(frac.value(0), 1);
        assert_eq!(epoch.value(1), -62030905200);
        assert_eq!(frac.value(1), 999999999);
    }

    #[test]
    fn timestamp_tz2_pre_epoch_fraction_is_a_combined_scaled_epoch() {
        let rt = vec![RowType::timestamp_tz("ts", true, 3)];
        let data = b"[\"-1.250 1440\"],\n";
        let batches = parse(rt, data);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::StructArray>()
            .unwrap();
        let epoch = col.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(epoch.value(0), -1250);
    }

    #[test]
    fn timestamp_tz2_negative_subsecond_scale3() {
        let rt = vec![RowType::timestamp_tz("ts", true, 3)];
        let data = b"[\"-1.750 1500\"],\n";
        let batches = parse(rt, data);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::StructArray>()
            .unwrap();
        let epoch = col.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let tz = col.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(epoch.value(0), -1750);
        assert_eq!(tz.value(0), 1500);
    }

    #[test]
    fn timestamp_tz2_negative_fraction_only_floors_past_zero() {
        let rt = vec![RowType::timestamp_tz("ts", true, 3)];
        let data = b"[\"-0.250 1440\"],\n";
        let batches = parse(rt, data);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::StructArray>()
            .unwrap();
        let epoch = col.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(epoch.value(0), -250);
    }

    #[test]
    fn timestamp_tz3_negative_subsecond_scale9() {
        let rt = vec![RowType::timestamp_tz("ts", true, 9)];
        let data = b"[\"-0.999999999 1500\"],\n";
        let batches = parse(rt, data);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::StructArray>()
            .unwrap();
        let epoch = col.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let frac = col.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
        let tz = col.column(2).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(epoch.value(0), -1);
        assert_eq!(frac.value(0), 1);
        assert_eq!(tz.value(0), 1500);
    }

    #[test]
    fn empty_data_returns_empty_batch() {
        let rt = vec![RowType::text("c", false, 16, 64)];
        let batches = parse(rt, b"");
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 0);
    }

    #[test]
    fn column_count_mismatch_returns_error() {
        let rt = vec![
            RowType::text("a", false, 16, 64),
            RowType::text("b", false, 16, 64),
        ];
        let parser = JsonChunkParser { row_types: rt };
        let result = parser.parse_chunk(b"[\"only_one\"],\n".to_vec(), None);
        assert!(result.is_err());
    }

    #[test]
    fn multi_row_multi_column() {
        let rt = vec![
            RowType::text("name", false, 64, 256),
            RowType::fixed("age", true, 5, 0),
        ];
        let data = b"[\"alice\",\"30\"],\n[\"bob\",null],\n[\"carol\",\"25\"],\n";
        let batches = parse(rt, data);
        assert_eq!(batches[0].num_rows(), 3);
        let names = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(0), "alice");
        assert_eq!(names.value(1), "bob");
        assert_eq!(names.value(2), "carol");
        let ages = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ages.value(0), 30);
        assert!(ages.is_null(1));
        assert_eq!(ages.value(2), 25);
    }

    #[test]
    fn vector_int_values_and_nulls() {
        let rt = vec![RowType::vector(
            "v",
            true,
            3,
            crate::query_types::VectorElementType::Int32,
        )];
        let data = b"[\"[1,2,3]\"],\n[null],\n[\"[-5,0,7]\"],\n";
        let batches = parse(rt, data);
        assert_eq!(batches.len(), 1);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::FixedSizeListArray>()
            .unwrap();
        assert_eq!(col.len(), 3);
        assert!(!col.is_null(0));
        assert!(col.is_null(1));
        assert!(!col.is_null(2));

        let row0 = col.value(0);
        let row0 = row0.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(row0.values(), &[1, 2, 3]);
        let row2 = col.value(2);
        let row2 = row2.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(row2.values(), &[-5, 0, 7]);
    }

    #[test]
    fn vector_float_values_and_nulls() {
        let rt = vec![RowType::vector(
            "v",
            true,
            3,
            crate::query_types::VectorElementType::Float32,
        )];
        let data = b"[\"[1.5,2.5,3.5]\"],\n[null],\n";
        let batches = parse(rt, data);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::FixedSizeListArray>()
            .unwrap();
        assert_eq!(col.len(), 2);
        assert!(!col.is_null(0));
        assert!(col.is_null(1));
        let row0 = col.value(0);
        let row0 = row0
            .as_any()
            .downcast_ref::<arrow::array::Float32Array>()
            .unwrap();
        assert_eq!(row0.values(), &[1.5f32, 2.5f32, 3.5f32]);
    }

    #[test]
    fn vector_dimension_mismatch_is_error() {
        let rt = vec![RowType::vector(
            "v",
            false,
            3,
            crate::query_types::VectorElementType::Int32,
        )];
        let data = b"[\"[1,2]\"],\n";
        let parser = JsonChunkParser { row_types: rt };
        let result = parser.parse_chunk(data.to_vec(), None);
        assert!(result.is_err());
    }

    #[test]
    fn vector_int_rejects_non_integer_element() {
        let rt = vec![RowType::vector(
            "v",
            false,
            2,
            crate::query_types::VectorElementType::Int32,
        )];
        let parser = JsonChunkParser { row_types: rt };
        let result = parser.parse_chunk(b"[\"[1,\\\"foo\\\"]\"],\n".to_vec(), None);
        assert!(result.is_err());
    }

    #[test]
    fn vector_rejects_malformed_json_cell() {
        let rt = vec![RowType::vector(
            "v",
            false,
            2,
            crate::query_types::VectorElementType::Int32,
        )];
        let parser = JsonChunkParser { row_types: rt };
        let result = parser.parse_chunk(b"[\"not-json\"],\n".to_vec(), None);
        assert!(result.is_err());
    }

    #[test]
    fn binary_hex_values() {
        let rt = vec![RowType::binary("bin", true, 16, 16)];
        let data = b"[\"48656C6C6F\"],\n[null],\n";
        let batches = parse(rt, data);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::BinaryArray>()
            .unwrap();
        assert_eq!(col.value(0), b"Hello");
        assert!(col.is_null(1));
    }
}
