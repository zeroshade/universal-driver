use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, DurationNanosecondType, Field};

use super::int_values;
use super::utils;
use crate::arrow::error::PlanError;

pub(super) fn needs_conversion(field: &Field) -> bool {
    !matches!(field.data_type(), DataType::Decimal128(_, scale) if *scale != 0)
}

pub(super) fn convert(field: &Field, column: ArrayRef) -> Result<ArrayRef, PlanError> {
    if !needs_conversion(field) {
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
