use arrow::array::Decimal128Array;

pub(super) fn decimal128_fits_i64(array: &Decimal128Array) -> bool {
    array.iter().flatten().all(|n| i64::try_from(n).is_ok())
}
