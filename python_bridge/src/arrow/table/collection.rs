use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray};
use arrow::datatypes::{DataType, Decimal128Type, Field, FieldRef, SchemaRef};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use snafu::ResultExt;

use super::{fixed, int_values, logical_type, utils};
use crate::arrow::error::{ColumnConvertSnafu, PlanError};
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
    pub(super) fn resolve(
        wire_schema: &SchemaRef,
        batches: &[RecordBatch],
    ) -> Result<Vec<Self>, PlanError> {
        for batch in batches {
            validate_fields(wire_schema, batch.schema_ref())?;
        }

        let mut widths = Vec::new();
        for batch in batches {
            for (index, (field, column)) in batch
                .schema_ref()
                .fields()
                .iter()
                .zip(batch.columns())
                .enumerate()
            {
                let Some(logical) = width_logical_type(field) else {
                    continue;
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
                        let scale_matches = if logical == "FIXED" {
                            fixed::decimal_scale(field, *scale).is_some()
                        } else {
                            *scale == 0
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

        // Every coefficient already has the same scale; widen precision without rescaling.
        for (index, width) in widths.iter_mut().enumerate() {
            let Self::Exact(output) = width else { continue };
            let DataType::Decimal128(mut precision, scale) = *output.data_type() else {
                unreachable!("an exact collection field must be Decimal128");
            };
            for batch in batches {
                let data_type = batch.schema_ref().field(index).data_type();
                precision =
                    precision.max(decimal_precision(data_type).expect("validated column width"));
            }
            let data_type = DataType::Decimal128(precision, scale);
            if output.data_type() != &data_type {
                *output = Arc::new(output.as_ref().clone().with_data_type(data_type));
            }
        }
        Ok(widths)
    }
}

fn validate_fields(expected: &SchemaRef, schema: &SchemaRef) -> Result<(), PlanError> {
    if Arc::ptr_eq(expected, schema) {
        return Ok(());
    }
    if expected.fields().len() != schema.fields().len() {
        return Err(ArrowError::CastError(format!(
            "incompatible Arrow batch column count: expected {}, got {}",
            expected.fields().len(),
            schema.fields().len()
        )))
        .context(ColumnConvertSnafu);
    }

    // An exact output field can replace a batch field, so only physical width may differ.
    for (index, (expected, field)) in expected.fields().iter().zip(schema.fields()).enumerate() {
        if expected != field
            && (expected.name() != field.name()
                || expected.is_nullable() != field.is_nullable()
                || expected.metadata() != field.metadata()
                || !compatible_widths(expected, field))
        {
            return Err(ArrowError::CastError(format!(
                "incompatible Arrow batch field metadata at column {index}"
            )))
            .context(ColumnConvertSnafu);
        }
    }
    Ok(())
}

fn width_logical_type(field: &Field) -> Option<&str> {
    match logical_type(field) {
        Some("FIXED") => Some("FIXED"),
        Some("INTERVAL_DAY_TIME")
            if is_simple_day_time_precision(interval_day_time_precision(field)) =>
        {
            Some("INTERVAL_DAY_TIME")
        }
        _ => None,
    }
}

fn compatible_widths(expected: &Field, field: &Field) -> bool {
    // Only FIXED and simple-interval fields are ever replaced. Any other
    // column keeps its own field, and its converter decides which physical
    // types it takes.
    let Some(logical) = width_logical_type(expected) else {
        return true;
    };
    let Some(scale) = coefficient_scale(expected, logical) else {
        return false;
    };
    coefficient_scale(field, logical) == Some(scale)
}

fn coefficient_scale(field: &Field, logical: &str) -> Option<i32> {
    if let DataType::Decimal128(_, scale) = field.data_type() {
        return Some(i32::from(*scale));
    }
    decimal_precision(field.data_type())?;
    // Interval metadata scale describes fractional seconds, not the nanosecond coefficient.
    if logical == "INTERVAL_DAY_TIME" {
        Some(0)
    } else {
        utils::scale_or(field, 0).ok()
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
    let decimals = if let Some(decimals) = column.as_primitive_opt::<Decimal128Type>() {
        decimals.clone()
    } else {
        int_values::map_primitive::<Decimal128Type>(
            &column,
            logical_type(field).unwrap_or("FIXED"),
            |coefficient| Ok(i128::from(coefficient)),
        )?
    };
    let decimals = decimals
        .with_precision_and_scale(precision, scale)
        .context(ColumnConvertSnafu)?;
    Ok((Arc::clone(output), Arc::new(decimals)))
}

fn decimal_precision(data_type: &DataType) -> Option<u8> {
    Some(match data_type {
        DataType::Decimal128(precision, _) => *precision,
        DataType::Int8 => 3,
        DataType::Int16 => 5,
        DataType::Int32 => 10,
        DataType::Int64 => 19,
        _ => return None,
    })
}
