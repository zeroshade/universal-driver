use arrow::array::Decimal128Array;
use arrow::datatypes::DataType;

use crate::arrow::error::{InvalidDayTimeDecimalScaleSnafu, PlanError};

pub(super) fn decimal128_fits_i64(array: &Decimal128Array) -> bool {
    array.iter().flatten().all(|n| i64::try_from(n).is_ok())
}

pub(super) fn decimal128_scale_matches(logical: Option<u32>, physical: i8) -> bool {
    logical.and_then(|scale| i8::try_from(scale).ok()) == Some(physical)
}

pub(super) fn is_simple_day_time_precision(precision: Option<u32>) -> bool {
    precision.is_some_and(|precision| precision < 147)
}

pub(super) fn validate_day_time_decimal_scale(data_type: &DataType) -> Result<(), PlanError> {
    if let DataType::Decimal128(_, scale) = *data_type
        && scale != 0
    {
        return InvalidDayTimeDecimalScaleSnafu { scale }.fail();
    }
    Ok(())
}
