use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray};
use arrow::datatypes::{DataType, Decimal128Type, Field, FieldRef, Int64Type, SchemaRef};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use snafu::ResultExt;

use super::{fixed, int_values, logical_type, utils};
use crate::arrow::error::{ColumnConvertSnafu, PlanError};
use crate::arrow::fixed_i64::{
    decimal128_fits_i64, is_simple_day_time_precision, validate_day_time_decimal_scale,
};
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
        if batches.is_empty() {
            return Ok(widths);
        }
        for (index, field) in wire_schema.fields().iter().enumerate() {
            let Some(logical) = width_logical_type(field) else {
                continue;
            };
            widths.resize_with(index, Self::default);
            widths.push(Self::resolve_column(logical, index, batches)?);
        }
        Ok(widths)
    }

    fn resolve_column(
        logical: &str,
        index: usize,
        batches: &[RecordBatch],
    ) -> Result<Self, PlanError> {
        let mut width = Self::PerBatch;
        let mut has_null = None;
        let mut nullable_decimal = None;
        for batch in batches {
            let field = &batch.schema_ref().fields()[index];
            let narrow_type = match field.data_type() {
                DataType::Decimal128(_, scale) => {
                    let array = batch.column(index).as_primitive::<Decimal128Type>();
                    let can_narrow = if logical == "FIXED" {
                        let Some(scale) = fixed::decimal_scale(field, *scale) else {
                            return Ok(Self::exact(field, index, batches));
                        };
                        let nullable_unscaled = scale == 0
                            && field.is_nullable()
                            && *has_null.get_or_insert_with(|| {
                                batches
                                    .iter()
                                    .any(|batch| batch.column(index).null_count() != 0)
                            });
                        if nullable_unscaled {
                            nullable_decimal.get_or_insert(field);
                        }
                        fixed::decimal128_fits_table_int64(array, nullable_unscaled)
                    } else {
                        validate_day_time_decimal_scale(field.data_type())?;
                        decimal128_fits_i64(array)
                    };
                    if !can_narrow {
                        return Ok(Self::exact(field, index, batches));
                    }
                    &DataType::Int64
                }
                data_type @ (DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64) => data_type,
                _ => continue,
            };
            match &mut width {
                Self::PerBatch => width = Self::Narrow(narrow_type.clone()),
                Self::Narrow(previous) if previous != narrow_type => *previous = DataType::Int64,
                _ => {}
            }
        }

        // The large value may be in an integer batch when another batch is Decimal128.
        let limit = fixed::MAX_EXACT_FLOAT64_INT;
        if let Some(field) = nullable_decimal
            && batches.iter().any(|batch| {
                batch
                    .column(index)
                    .as_primitive_opt::<Int64Type>()
                    .is_some_and(|array| {
                        array
                            .iter()
                            .flatten()
                            .any(|n| !(-limit..=limit).contains(&n))
                    })
            })
        {
            return Ok(Self::exact(field, index, batches));
        }
        Ok(width)
    }

    fn exact(field: &FieldRef, index: usize, batches: &[RecordBatch]) -> Self {
        let DataType::Decimal128(precision, scale) = *field.data_type() else {
            unreachable!("an exact collection field must be Decimal128");
        };
        // Every coefficient already has the same scale; widen precision without rescaling.
        let precision = batches.iter().fold(precision, |precision, batch| {
            let data_type = batch.schema_ref().field(index).data_type();
            precision.max(decimal_precision(data_type).expect("validated column width"))
        });
        let data_type = DataType::Decimal128(precision, scale);
        if field.data_type() == &data_type {
            Self::Exact(Arc::clone(field))
        } else {
            Self::Exact(Arc::new(field.as_ref().clone().with_data_type(data_type)))
        }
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

    for (index, (expected, field)) in expected.fields().iter().zip(schema.fields()).enumerate() {
        if expected != field
            && (expected.name() != field.name()
                || expected.is_nullable() != field.is_nullable()
                || logical_type(expected) != logical_type(field)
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
    // A shared exact field can replace either representation when the coefficients mean the same thing.
    let Some(logical) = width_logical_type(expected).or_else(|| width_logical_type(field)) else {
        return true;
    };
    if expected.metadata().get("precision") != field.metadata().get("precision") {
        return false;
    }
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
