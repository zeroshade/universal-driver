use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Decimal128Array, Int64Array};
use arrow::datatypes::{
    DECIMAL128_MAX_PRECISION, DataType, Decimal128Type, Field, FieldRef, Float64Type, Int64Type,
};
use snafu::ResultExt;

use super::utils;
use super::{collection, int_values};
use crate::arrow::error::{ColumnConvertSnafu, InvalidMetadataSnafu, PlanError};
use crate::arrow::fixed_i64::{decimal128_fits_i64, decimal128_scale_matches};
use crate::arrow::scaled_f64::scaled_f64;

pub(super) fn exceeds_exact_float64_int(column: &ArrayRef) -> bool {
    const LIMIT: i64 = 1 << 53;
    if let Some(array) = column.as_primitive_opt::<Int64Type>() {
        array
            .iter()
            .flatten()
            .any(|n| !(-LIMIT..=LIMIT).contains(&n))
    } else if let Some(array) = column.as_primitive_opt::<Decimal128Type>() {
        let limit = i128::from(LIMIT);
        array
            .iter()
            .flatten()
            .any(|n| !(-limit..=limit).contains(&n))
    } else {
        false
    }
}

pub(super) fn nullable_unscaled_with_nulls(
    field: &Field,
    column: &ArrayRef,
    scale: Option<i32>,
) -> bool {
    field.is_nullable()
        && (matches!(field.data_type(), DataType::Decimal128(_, 0))
            || (field.data_type() == &DataType::Int64 && scale == Some(0)))
        && column.null_count() != 0
}

pub(super) fn unscaled_exact_field(
    field: &FieldRef,
    fallback_precision: impl FnOnce() -> u8,
) -> FieldRef {
    let precision = field
        .metadata()
        .get("precision")
        .and_then(|precision| precision.parse().ok())
        .filter(|&precision| (1..=DECIMAL128_MAX_PRECISION).contains(&precision))
        .unwrap_or_else(fallback_precision);
    let data_type = DataType::Decimal128(precision, 0);
    if field.data_type() == &data_type {
        Arc::clone(field)
    } else {
        Arc::new(field.as_ref().clone().with_data_type(data_type))
    }
}

pub(super) fn convert(
    field: &FieldRef,
    column: ArrayRef,
    number_to_decimal: bool,
    known_fits_i64: bool,
    force_int64: bool,
) -> Result<(FieldRef, ArrayRef), PlanError> {
    let scale = conversion_scale(field)?;
    let nullable_unscaled = !known_fits_i64 && nullable_unscaled_with_nulls(field, &column, scale);
    if nullable_unscaled && exceeds_exact_float64_int(&column) {
        // Pandas promotes nullable integer columns to float64, losing large coefficients.
        let output = unscaled_exact_field(field, || {
            collection::decimal_precision(field.data_type()).expect("checked coefficient type")
        });
        return collection::convert_exact(field, column, &output);
    }
    let Some(scale) = scale else {
        return Ok((Arc::clone(field), column));
    };
    let decimal = column.as_any().downcast_ref::<Decimal128Array>();
    if !known_fits_i64 && !nullable_unscaled && decimal.is_some_and(|a| !decimal128_fits_i64(a)) {
        return Ok((Arc::clone(field), column));
    }

    let field = integer_output_field(field, scale, number_to_decimal, force_int64)?;
    let column = if scale <= 0 {
        if let Some(decimal) = decimal {
            let values: Vec<i64> = decimal.values().iter().map(|&n| n as i64).collect();
            Arc::new(Int64Array::new(values.into(), decimal.nulls().cloned()))
        } else if field.data_type() != column.data_type() {
            Arc::new(int_values::map_primitive::<Int64Type>(
                &column, "FIXED", Ok,
            )?)
        } else {
            column
        }
    } else if let DataType::Decimal128(precision, scale) = *field.data_type() {
        if decimal.is_some() && field.data_type() == column.data_type() {
            column
        } else {
            let mantissas = if let Some(decimal) = decimal {
                decimal.clone()
            } else {
                int_values::map_primitive::<Decimal128Type>(&column, "FIXED", |n| {
                    Ok(i128::from(n))
                })?
            };
            Arc::new(
                mantissas
                    .with_precision_and_scale(precision, scale)
                    .context(ColumnConvertSnafu)?,
            )
        }
    } else {
        Arc::new(int_values::map_mantissa::<Float64Type>(
            &column,
            "FIXED",
            |n| Ok(scaled_f64(n, -scale)),
        )?)
    };
    Ok((field, column))
}

pub(super) fn empty_field(
    field: &FieldRef,
    number_to_decimal: bool,
) -> Result<FieldRef, PlanError> {
    match conversion_scale(field)? {
        Some(scale) => integer_output_field(field, scale, number_to_decimal, false),
        None => Ok(Arc::clone(field)),
    }
}

pub(super) fn conversion_scale(field: &Field) -> Result<Option<i32>, PlanError> {
    if let DataType::Decimal128(_, physical_scale) = *field.data_type() {
        // Metadata is required to use the integer path without reinterpreting the mantissa.
        return Ok(decimal_scale(field, physical_scale));
    }
    utils::scale_or(field, 0).map(Some)
}

pub(super) fn decimal_scale(field: &Field, physical_scale: i8) -> Option<i32> {
    let logical_scale = field
        .metadata()
        .get("scale")
        .and_then(|scale| scale.parse().ok());
    decimal128_scale_matches(logical_scale, physical_scale).then_some(i32::from(physical_scale))
}

fn integer_output_field(
    field: &FieldRef,
    scale: i32,
    number_to_decimal: bool,
    force_int64: bool,
) -> Result<FieldRef, PlanError> {
    if scale <= 0 {
        return Ok(
            if matches!(field.data_type(), DataType::Decimal128(_, _))
                || (force_int64
                    && matches!(
                        field.data_type(),
                        DataType::Int8 | DataType::Int16 | DataType::Int32
                    ))
            {
                Arc::new(field.as_ref().clone().with_data_type(DataType::Int64))
            } else {
                Arc::clone(field)
            },
        );
    }
    let data_type = if number_to_decimal {
        let scale = i8::try_from(scale).map_err(|_| {
            InvalidMetadataSnafu {
                key: "scale".to_string(),
                value: scale.to_string(),
            }
            .build()
        })?;
        DataType::Decimal128(38, scale)
    } else {
        DataType::Float64
    };
    // Match scaled Int64 conversion even when the source already has this Decimal128 type.
    Ok(Arc::new(Field::new(
        field.name(),
        data_type,
        field.is_nullable(),
    )))
}
