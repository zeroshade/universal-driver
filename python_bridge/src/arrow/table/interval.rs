use std::sync::Arc;

use arrow::array::{ArrayRef, Decimal128Array};
use arrow::datatypes::{DataType, DurationNanosecondType, Field};

use super::int_values;
use super::utils;
use crate::arrow::error::PlanError;
use crate::arrow::fixed_i64::{decimal128_fits_i64, is_simple_day_time_precision};
use crate::arrow::plan::interval_day_time_precision;

pub(super) fn needs_conversion(field: &Field) -> bool {
    !matches!(field.data_type(), DataType::Decimal128(_, scale) if *scale != 0)
}

pub(super) fn convert(
    field: &Field,
    column: ArrayRef,
    known_fits_i64: bool,
) -> Result<ArrayRef, PlanError> {
    if !needs_conversion(field) {
        return Ok(column);
    }
    if !known_fits_i64
        && let Some(array) = column.as_any().downcast_ref::<Decimal128Array>()
        && is_simple_day_time_precision(interval_day_time_precision(field))
        && !decimal128_fits_i64(array)
    {
        return Ok(column);
    }
    utils::scale(field)?;
    Ok(Arc::new(
        int_values::map_mantissa::<DurationNanosecondType>(
            &column,
            "INTERVAL_DAY_TIME",
            |nanos| Ok(nanos as i64),
        )?,
    ))
}
