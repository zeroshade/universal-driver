use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray};
use arrow::datatypes::{DECIMAL128_MAX_PRECISION, DataType, Decimal128Type, Field, FieldRef};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use snafu::ResultExt;

use super::{fixed, int_values, logical_type, utils};
use crate::arrow::error::{ColumnConvertSnafu, InvalidMetadataSnafu, PlanError};
use crate::arrow::fixed_i64::{decimal128_fits_i64, is_simple_day_time_precision};
use crate::arrow::plan::interval_day_time_precision;

#[derive(Default)]
pub(super) enum DecimalWidth {
    #[default]
    PerBatch,
    Narrow(DataType),
    Exact(FieldRef),
}

impl DecimalWidth {
    pub(super) fn resolve(batches: &[RecordBatch]) -> Result<Vec<Self>, PlanError> {
        let mut widths = Vec::new();
        for batch in batches {
            for (index, (field, column)) in batch
                .schema_ref()
                .fields()
                .iter()
                .zip(batch.columns())
                .enumerate()
            {
                let simple_interval = match logical_type(field) {
                    Some("FIXED") => false,
                    Some("INTERVAL_DAY_TIME")
                        if is_simple_day_time_precision(interval_day_time_precision(field)) =>
                    {
                        true
                    }
                    _ => continue,
                };
                if widths.len() <= index {
                    widths.resize_with(batch.num_columns(), Self::default);
                }
                let width = &mut widths[index];
                if matches!(width, Self::Exact(_)) {
                    continue;
                }
                let narrow_type = match field.data_type() {
                    DataType::Decimal128(_, scale) => {
                        let scale_matches = if simple_interval {
                            *scale == 0
                        } else {
                            fixed::decimal_scale(field, *scale).is_some()
                        };
                        if !scale_matches
                            || !decimal128_fits_i64(column.as_primitive::<Decimal128Type>())
                        {
                            *width = Self::Exact(Arc::clone(field));
                            continue;
                        }
                        &DataType::Int64
                    }
                    data_type @ (DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64) => data_type,
                    _ => continue,
                };
                match width {
                    Self::PerBatch => *width = Self::Narrow(narrow_type.clone()),
                    Self::Narrow(previous) if previous != narrow_type => {
                        *previous = DataType::Int64
                    }
                    _ => {}
                }
            }
        }

        // A typed reader can change physical widths across batches. Once a column must
        // stay exact, use a common scale that does not discard any fractional digits.
        for (index, width) in widths.iter_mut().enumerate() {
            let Self::Exact(output) = width else { continue };
            let mut scale = i8::MIN;
            let mut integral_digits = i16::MIN;
            for field in batches
                .iter()
                .filter_map(|batch| batch.schema_ref().fields().get(index))
            {
                let (precision, field_scale) = decimal_format(field)?;
                scale = scale.max(field_scale);
                integral_digits =
                    integral_digits.max(i16::from(precision) - i16::from(field_scale));
            }
            let precision =
                (integral_digits + i16::from(scale)).min(i16::from(DECIMAL128_MAX_PRECISION)) as u8;
            let data_type = DataType::Decimal128(precision, scale);
            if output.data_type() != &data_type {
                *output = Arc::new(output.as_ref().clone().with_data_type(data_type));
            }
        }
        Ok(widths)
    }
}

pub(super) fn convert_exact(
    field: &Field,
    column: ArrayRef,
    output: &FieldRef,
) -> Result<(FieldRef, ArrayRef), PlanError> {
    if column.data_type() == output.data_type() {
        return Ok((Arc::clone(output), column));
    }
    let DataType::Decimal128(precision, scale) = *output.data_type() else {
        unreachable!("an exact collection field must be Decimal128");
    };
    let (source_precision, source_scale) = decimal_format(field)?;
    let shift = i16::from(scale) - i16::from(source_scale);
    let decimals = if shift == 0 {
        if let Some(decimals) = column.as_primitive_opt::<Decimal128Type>() {
            decimals.clone()
        } else {
            int_values::map_primitive::<Decimal128Type>(
                &column,
                logical_type(field).unwrap_or("FIXED"),
                |coefficient| Ok(i128::from(coefficient)),
            )?
        }
    } else {
        let multiplier = 10_i128.checked_pow(shift as u32);
        int_values::map_mantissa::<Decimal128Type>(
            &column,
            logical_type(field).unwrap_or("FIXED"),
            |coefficient| {
                if coefficient == 0 {
                    return Ok(0);
                }
                multiplier
                    .and_then(|multiplier| coefficient.checked_mul(multiplier))
                    .ok_or_else(|| {
                        ArrowError::CastError(format!(
                            "Value {coefficient} does not fit {}",
                            output.data_type()
                        ))
                    })
                    .context(ColumnConvertSnafu)
            },
        )?
    };
    let decimals = decimals
        .with_precision_and_scale(precision, scale)
        .context(ColumnConvertSnafu)?;
    if i16::from(source_precision) + shift > i16::from(precision) {
        decimals
            .validate_decimal_precision(precision)
            .context(ColumnConvertSnafu)?;
    }
    Ok((Arc::clone(output), Arc::new(decimals)))
}

fn decimal_format(field: &Field) -> Result<(u8, i8), PlanError> {
    let precision = match field.data_type() {
        DataType::Decimal128(precision, scale) => return Ok((*precision, *scale)),
        DataType::Int8 => 3,
        DataType::Int16 => 5,
        DataType::Int32 => 10,
        DataType::Int64 => 19,
        other => {
            return Err(ArrowError::CastError(format!(
                "Cannot collect {other} as Decimal128"
            )))
            .context(ColumnConvertSnafu);
        }
    };
    // The interval metadata scale is a fractional-second precision, not the
    // scale of the integer nanosecond coefficient.
    let scale = if logical_type(field) == Some("INTERVAL_DAY_TIME") {
        0
    } else {
        let scale = utils::scale_or(field, 0)?;
        i8::try_from(scale).map_err(|_| {
            InvalidMetadataSnafu {
                key: "scale".to_string(),
                value: scale.to_string(),
            }
            .build()
        })?
    };
    Ok((precision, scale))
}
