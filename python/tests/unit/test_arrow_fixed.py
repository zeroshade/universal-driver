from __future__ import annotations

import ctypes

from datetime import timedelta
from decimal import Decimal

import pytest

from snowflake.connector._internal.arrow_context import ArrowConverterContext
from snowflake.connector._internal.arrow_stream_iterator import ArrowStreamIterator, ArrowStreamTableIterator
from tests.helpers.arrow_stream import ArrowArrayStream


pa = pytest.importorskip("pyarrow")

INT64_MIN = -(2**63)
INT64_MAX = 2**63 - 1
SIMPLE_INTERVAL_PRECISION = 146
COMPOUND_INTERVAL_PRECISION = 153
WIDE_INTERVAL_NS = INT64_MAX + 1_000


def _scaled(value: int, scale: int) -> Decimal:
    return Decimal(f"{value}e-{scale}")


def _fixed_batch(values: list[int | None], scale: int, *, decimal: bool) -> pa.RecordBatch:
    data_type = pa.decimal128(20, scale) if decimal else pa.int64()
    field = pa.field("n", data_type, metadata={"logicalType": "FIXED", "precision": "20", "scale": str(scale)})
    data = [_scaled(n, scale) if n is not None else None for n in values] if decimal else values
    return pa.record_batch([pa.array(data, type=data_type)], schema=pa.schema([field]))


def _interval_batch(values: list[int | None], precision: int, *, decimal: bool) -> pa.RecordBatch:
    data_type = pa.decimal128(38, 0) if decimal else pa.int64()
    metadata = {"logicalType": "INTERVAL_DAY_TIME", "precision": str(precision), "scale": "9"}
    field = pa.field("iv", data_type, metadata=metadata)
    data = [Decimal(n) if n is not None else None for n in values] if decimal else values
    return pa.record_batch([pa.array(data, type=data_type)], schema=pa.schema([field]))


def _export_batches(*batches: pa.RecordBatch) -> ArrowArrayStream:
    stream = ArrowArrayStream()
    pa.RecordBatchReader.from_batches(batches[0].schema, list(batches))._export_to_c(ctypes.addressof(stream))
    return stream


def _rows(use_numpy: bool, *batches: pa.RecordBatch) -> list[tuple]:
    stream = _export_batches(*batches)
    return list(ArrowStreamIterator(ctypes.addressof(stream), ArrowConverterContext(), use_numpy=use_numpy))


def _table_iterator(stream: ArrowArrayStream, number_to_decimal: bool) -> ArrowStreamTableIterator:
    return ArrowStreamTableIterator(
        ctypes.addressof(stream), ArrowConverterContext(), number_to_decimal=number_to_decimal
    )


@pytest.mark.parametrize("scale", [0, 5])
@pytest.mark.parametrize("use_numpy", [False, True])
def test_cython_fixed_in_range_rows_match_int64(scale, use_numpy):
    if use_numpy:
        pytest.importorskip("numpy")
    values = [INT64_MIN, None, 123450, INT64_MAX]
    integer = _fixed_batch(values, scale, decimal=False)
    # A value outside the slice must not affect converter choice.
    decimal = _fixed_batch([INT64_MAX + 1, *values], scale, decimal=True).slice(1)
    expected = _rows(use_numpy, integer)
    actual = _rows(use_numpy, decimal)
    assert actual == expected
    assert [type(row[0]) for row in actual] == [type(row[0]) for row in expected]


@pytest.mark.parametrize("scale", [0, 5])
@pytest.mark.parametrize("number_to_decimal", [False, True])
@pytest.mark.parametrize("values", [[INT64_MIN, None, 123450, INT64_MAX], [None, None], []], ids=["range", "null", "empty"])
def test_cython_fixed_in_range_table_matches_int64(scale, number_to_decimal, values):
    integer = _export_batches(_fixed_batch(values, scale, decimal=False))
    decimal = _export_batches(_fixed_batch([INT64_MAX + 1, *values], scale, decimal=True).slice(1))
    expected = _table_iterator(integer, number_to_decimal)
    actual = _table_iterator(decimal, number_to_decimal)
    if values:
        assert next(actual).equals(next(expected), check_metadata=True)
    else:
        assert list(actual) == []
        assert actual.get_converted_schema().equals(expected.get_converted_schema(), check_metadata=True)


@pytest.mark.parametrize("scale", [0, 5])
@pytest.mark.parametrize("overflow", [INT64_MIN - 1, INT64_MAX + 1])
def test_cython_fixed_overflow_keeps_decimal_path_for_entire_batch(scale, overflow):
    np = pytest.importorskip("numpy")
    small = _fixed_batch([123450], scale, decimal=True)
    wide = _fixed_batch([123450, None, overflow], scale, decimal=True)
    rows = _rows(True, small, wide)
    if scale == 0:
        assert type(rows[0][0]) is np.int64
        assert rows[1:] == [(123450,), (None,), (overflow,)]
        assert type(rows[1][0]) is type(rows[3][0]) is int
    else:
        assert type(rows[0][0]) is np.float64
        assert rows[1:] == [(_scaled(123450, scale),), (None,), (_scaled(overflow, scale),)]
        assert type(rows[1][0]) is type(rows[3][0]) is Decimal

    for number_to_decimal in [False, True]:
        stream = _export_batches(small, wide)
        narrow_batch, wide_batch = list(_table_iterator(stream, number_to_decimal))
        expected_type = pa.int64() if scale == 0 else pa.decimal128(38, scale) if number_to_decimal else pa.float64()
        assert narrow_batch.column(0).type == expected_type
        assert wide_batch.equals(wide, check_metadata=True)


@pytest.mark.parametrize("use_numpy", [False, True])
def test_cython_simple_interval_in_range_rows_match_int64(use_numpy):
    np = pytest.importorskip("numpy") if use_numpy else None
    nanos = [INT64_MAX, None, -1, 1_234_567]
    integer = _interval_batch(nanos, SIMPLE_INTERVAL_PRECISION, decimal=False)
    decimal = _interval_batch([WIDE_INTERVAL_NS, *nanos], SIMPLE_INTERVAL_PRECISION, decimal=True).slice(1)

    expected = _rows(use_numpy, integer)
    actual = _rows(use_numpy, decimal)
    assert actual == expected
    assert [type(row[0]) for row in actual] == [type(row[0]) for row in expected]
    if np is not None:
        assert all(value.dtype == np.dtype("timedelta64[ns]") for (value,) in actual if value is not None)


@pytest.mark.parametrize(
    "precision, wide",
    [(COMPOUND_INTERVAL_PRECISION, False), (SIMPLE_INTERVAL_PRECISION, True)],
    ids=["compound", "simple-overflow"],
)
@pytest.mark.parametrize("use_numpy", [False, True])
def test_cython_decimal_interval_keeps_existing_rows(precision, wide, use_numpy):
    np = pytest.importorskip("numpy") if use_numpy else None
    nanos = [1_234_567, None, -1]
    if wide:
        nanos.append(WIDE_INTERVAL_NS)

    actual = _rows(use_numpy, _interval_batch(nanos, precision, decimal=True))
    if np is not None:
        assert actual == [(None if n is None else np.timedelta64(n // 1_000_000, "ms"),) for n in nanos]
        assert all(value.dtype == np.dtype("timedelta64[ms]") for (value,) in actual if value is not None)
    else:
        assert actual == [(None if n is None else timedelta(microseconds=n // 1000),) for n in nanos]


@pytest.mark.parametrize(
    "precision, wide",
    [(SIMPLE_INTERVAL_PRECISION, False), (COMPOUND_INTERVAL_PRECISION, False), (SIMPLE_INTERVAL_PRECISION, True)],
    ids=["simple", "compound", "simple-overflow"],
)
def test_cython_decimal_interval_table_keeps_duration_ns(precision, wide):
    nanos = [INT64_MAX, None, -1, 1_234_567]
    expected = [*nanos, WIDE_INTERVAL_NS - 2**64] if wide else nanos
    decimal = _interval_batch([*nanos, WIDE_INTERVAL_NS] if wide else nanos, precision, decimal=True)
    (actual,) = _table_iterator(_export_batches(decimal), number_to_decimal=False)

    assert actual.column(0).type == pa.duration("ns")
    assert actual.column(0).cast(pa.int64()).to_pylist() == expected

    if precision == SIMPLE_INTERVAL_PRECISION and not wide:
        integer = _interval_batch(nanos, precision, decimal=False)
        (integer_table,) = _table_iterator(_export_batches(integer), number_to_decimal=False)
        assert actual.equals(integer_table, check_metadata=True)
