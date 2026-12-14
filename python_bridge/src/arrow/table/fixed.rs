use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Decimal128Array, Int64Array};
use arrow::datatypes::{DataType, Decimal128Type, Field, FieldRef, Float64Type};
use snafu::ResultExt;

use super::int_values;
use super::utils;
use crate::arrow::error::{ColumnConvertSnafu, InvalidMetadataSnafu, PlanError};
use crate::arrow::fixed_i64::decimal128_fits_i64;
use crate::arrow::scaled_f64::scaled_f64;

pub(super) fn convert(
    field: &FieldRef,
    column: ArrayRef,
    number_to_decimal: bool,
) -> Result<(FieldRef, ArrayRef), PlanError> {
    let scale = utils::scale_or(field, 0)?;
    let decimal = column.as_any().downcast_ref::<Decimal128Array>();
    if decimal.is_some_and(|array| !decimal128_fits_i64(array)) {
        return Ok((Arc::clone(field), column));
    }

    let field = integer_output_field(field, scale, number_to_decimal)?;
    let column = if scale <= 0 {
        if let Some(decimal) = decimal {
            let values: Vec<i64> = decimal.values().iter().map(|&n| n as i64).collect();
            Arc::new(Int64Array::new(values.into(), decimal.nulls().cloned()))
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
    integer_output_field(field, utils::scale_or(field, 0)?, number_to_decimal)
}

fn integer_output_field(
    field: &FieldRef,
    scale: i32,
    number_to_decimal: bool,
) -> Result<FieldRef, PlanError> {
    if scale <= 0 {
        return Ok(if matches!(field.data_type(), DataType::Decimal128(_, _)) {
            Arc::new(field.as_ref().clone().with_data_type(DataType::Int64))
        } else {
            Arc::clone(field)
        });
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
