use arrow::array::Decimal128Array;

// JSON FIXED used the integer path unless a non-null mantissa overflowed i64.
pub(super) fn decimal128_fits_i64(array: &Decimal128Array) -> bool {
    array.iter().flatten().all(|n| i64::try_from(n).is_ok())
}
