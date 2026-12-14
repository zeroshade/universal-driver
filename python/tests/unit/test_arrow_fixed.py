from __future__ import annotations

import ctypes
import io
import locale
import logging
import re
import subprocess
import sys

from datetime import timedelta
from decimal import Decimal, Inexact, localcontext
from itertools import chain, repeat
from pathlib import Path

import pytest

from snowflake.connector._core import sf_core_python
from snowflake.connector._internal.arrow_context import ArrowConverterContext
from snowflake.connector._internal.arrow_stream_iterator import ArrowStreamIterator, ArrowStreamTableIterator
from snowflake.connector._internal.arrow_stream_utils import (
    collect_arrow_table,
    create_row_iterator,
    create_table_iterator,
)
from snowflake.connector._internal.native_blocking import OffloadedTableIterator
from snowflake.connector.errors import InterfaceError
from tests.helpers.arrow_stream import ArrowArrayStream


pa = pytest.importorskip("pyarrow")

INT64_MIN = -(2**63)
INT64_MAX = 2**63 - 1
SIMPLE_INTERVAL_PRECISION = 146
COMPOUND_INTERVAL_PRECISION = 153
WIDE_INTERVAL_NS = INT64_MAX + 1_000


def _scaled(value: int, scale: int) -> Decimal:
    return Decimal(f"{value}e-{scale}")


def _fixed_batch(values: list[int | None], scale: int, *, decimal: bool, precision: int = 20) -> pa.RecordBatch:
    data_type = pa.decimal128(precision, scale) if decimal else pa.int64()
    field = pa.field("n", data_type, metadata={"logicalType": "FIXED", "precision": str(precision), "scale": str(scale)})
    data = [_scaled(n, scale) if n is not None else None for n in values] if decimal else values
    return pa.record_batch([pa.array(data, type=data_type)], schema=pa.schema([field]))


def _interval_batch(values: list[int | None], precision: int, *, decimal: bool, physical_scale: int = 0) -> pa.RecordBatch:
    data_type = pa.decimal128(38, physical_scale) if decimal else pa.int64()
    metadata = {"logicalType": "INTERVAL_DAY_TIME", "precision": str(precision), "scale": "9"}
    field = pa.field("iv", data_type, metadata=metadata)
    data = [_scaled(n, physical_scale) if n is not None else None for n in values] if decimal else values
    return pa.record_batch([pa.array(data, type=data_type)], schema=pa.schema([field]))


def _export_batches(*batches: pa.RecordBatch) -> ArrowArrayStream:
    stream = ArrowArrayStream()
    pa.RecordBatchReader.from_batches(batches[0].schema, list(batches))._export_to_c(ctypes.addressof(stream))
    return stream


def _export_stream_with_late_error(
    batch: pa.RecordBatch, message: str = "second Arrow batch read failed"
) -> ArrowArrayStream:
    def batches():
        yield batch
        raise OSError(message)

    stream = ArrowArrayStream()
    pa.RecordBatchReader.from_batches(batch.schema, batches())._export_to_c(ctypes.addressof(stream))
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


@pytest.mark.parametrize("with_default", [False, True], ids=["next", "next-with-default"])
def test_cython_rows_raise_on_late_stream_error(with_default):
    batch = _fixed_batch([1], 0, decimal=False)
    stream = _export_stream_with_late_error(batch)
    iterator = ArrowStreamIterator(ctypes.addressof(stream), ArrowConverterContext())
    try:
        assert next(iterator) == (1,)
        default = (None,) if with_default else ()
        with pytest.raises(InterfaceError, match="second Arrow batch read failed"):
            next(iterator, *default)
    finally:
        del iterator

    stream = _export_batches(batch)
    iterator = ArrowStreamIterator(ctypes.addressof(stream), ArrowConverterContext())
    try:
        assert next(iterator) == (1,)
        with pytest.raises(StopIteration):
            next(iterator)
    finally:
        del iterator


def _check_cython_rows_after_empty_batches():
    batch = _fixed_batch([1], 0, decimal=False)
    empty = batch.slice(0, 0)
    batches = chain(repeat(empty, 32_768), (batch,), repeat(empty, 32_768))
    stream = ArrowArrayStream()
    pa.RecordBatchReader.from_batches(batch.schema, batches)._export_to_c(ctypes.addressof(stream))
    assert list(ArrowStreamIterator(ctypes.addressof(stream), ArrowConverterContext())) == [(1,)]


def _run_cython_check_in_child(check, *args):
    # Native crashes in these paths must not take down the rest of the test suite.
    name = check.__name__
    subprocess.run(
        [sys.executable, "-c", f"from tests.unit.test_arrow_fixed import {name}; {name}(*{args!r})"],
        cwd=Path(__file__).resolve().parents[2],
        check=True,
        timeout=30,
    )


def test_cython_rows_skip_long_runs_of_empty_batches():
    _run_cython_check_in_child(_check_cython_rows_after_empty_batches)


def _check_cython_stream_error_with_percent_signs(table):
    message = "second Arrow batch read failed: %s %n %d"
    stream = _export_stream_with_late_error(_fixed_batch([1], 0, decimal=False), message)
    iterator_type = ArrowStreamTableIterator if table else ArrowStreamIterator
    iterator = iterator_type(ctypes.addressof(stream), ArrowConverterContext())
    logger = logging.getLogger(f"snowflake.connector.C{iterator_type.__name__}")
    with io.StringIO() as output:
        handler = logging.StreamHandler(output)
        logger.addHandler(handler)
        try:
            next(iterator)
            with pytest.raises(InterfaceError, match=re.escape(message)):
                next(iterator)
            assert message in output.getvalue()
        finally:
            logger.removeHandler(handler)
            del iterator


@pytest.mark.parametrize("table", [False, True], ids=["rows", "table"])
def test_cython_stream_error_preserves_percent_signs(table):
    _run_cython_check_in_child(_check_cython_stream_error_with_percent_signs, table)


def _check_cython_row_converter_initialization():
    batch = _fixed_batch([1234], 2, decimal=True)
    field = batch.schema.field(0)
    for precision in [{}, {"precision": "malformed"}]:
        schema = pa.schema([field.with_metadata({"logicalType": "FIXED", "scale": "2", **precision})])
        fixed = pa.RecordBatch.from_arrays(batch.columns, schema=schema)
        assert _rows(False, fixed) == [(Decimal("12.34"),)]

    cases = [
        ({"logicalType": "INTERVAL_YEAR_MONTH", "scale": "999999999999999999999"}, "invalid scale metadata"),
        ({"logicalType": "UNKNOWN"}, "Failed to convert"),
    ]
    for metadata, match in cases:
        schema = pa.schema([pa.field("n", pa.int64(), metadata=metadata)])
        invalid = pa.record_batch([pa.array([1], type=pa.int64())], schema=schema)
        for fetch in [next, lambda it: it.fetch_many(1), lambda it: it.fetch_all()]:
            stream = _export_batches(invalid)
            iterator = ArrowStreamIterator(ctypes.addressof(stream), ArrowConverterContext())
            with pytest.raises(InterfaceError, match=match):
                fetch(iterator)
            del iterator


def test_cython_row_converter_initialization_reports_metadata_errors():
    _run_cython_check_in_child(_check_cython_row_converter_initialization)


@pytest.mark.parametrize("logical_type", ["TIME", "TIMESTAMP_NTZ", "TIMESTAMP_LTZ", "TIMESTAMP_TZ"])
@pytest.mark.parametrize("scale", [-1, 10])
def test_cython_row_converter_rejects_invalid_temporal_scale(logical_type, scale):
    metadata = {"logicalType": logical_type, "scale": str(scale)}
    arrow_type = pa.int64()
    if logical_type == "TIMESTAMP_TZ":
        arrow_type = pa.struct([("epoch", pa.int64()), ("timezone", pa.int32())])
        metadata["byteLength"] = "8"
    field = pa.field("t", arrow_type, metadata=metadata)
    batch = pa.record_batch([pa.array([None], type=arrow_type)], schema=pa.schema([field]))

    with pytest.raises(InterfaceError, match=rf"invalid scale value {scale} for {logical_type}.*0-9"):
        _rows(False, batch)


def _check_cython_missing_logical_type():
    item = pa.field("item", pa.int64(), metadata={"other": "metadata"})
    field = pa.field("arr", pa.list_(item), metadata={"logicalType": "ARRAY"})
    batch = pa.record_batch([pa.array([[1, 2, None]], type=field.type)], schema=pa.schema([field]))
    stream = _export_batches(batch)
    (actual,) = _table_iterator(stream, number_to_decimal=False)
    assert actual.equals(batch, check_metadata=True)

    field = pa.field("untyped", pa.decimal128(20, 0))
    batch = pa.record_batch([pa.array([Decimal(1)], type=field.type)], schema=pa.schema([field]))
    with pytest.raises(InterfaceError, match="missing 'logicalType'"):
        _rows(False, batch)
    stream = _export_batches(batch)
    with pytest.raises(InterfaceError, match="missing 'logicalType'"):
        collect_arrow_table(_table_iterator(stream, number_to_decimal=False))


def test_cython_missing_logical_type_passes_through_list_items_only():
    _run_cython_check_in_child(_check_cython_missing_logical_type)


def test_cython_invalid_arrow_type_reports_type_and_literal_column_name(caplog):
    field = pa.field("interval %d", pa.string(), metadata={"logicalType": "INTERVAL_DAY_TIME", "scale": "9"})
    batch = pa.record_batch([pa.array(["1"], type=field.type)], schema=pa.schema([field]))
    message = f"unknown arrow internal data type(NANOARROW_TYPE_STRING) for INTERVAL_DAY_TIME data in {field.name}"

    with pytest.raises(InterfaceError, match=re.escape(message)):
        _rows(False, batch)

    assert message in caplog.text


@pytest.mark.parametrize(
    "logical_type, byte_length, fields, match",
    [
        ("TIMESTAMP_NTZ", None, [("epoch", "int64"), ("other", "int32")], "missing 'fraction'"),
        ("TIMESTAMP_LTZ", None, [("epoch", "int32"), ("fraction", "int32")], "'epoch'.*must be int64"),
        ("TIMESTAMP_TZ", "8", [("epoch", "int64"), ("other", "int32")], "missing 'timezone'"),
        (
            "TIMESTAMP_TZ",
            "16",
            [("epoch", "int64"), ("fraction", "int32"), ("timezone", "int32"), ("fraction", "int32")],
            "duplicate 'fraction'",
        ),
    ],
)
def test_cython_structured_timestamp_rows_validate_required_fields(logical_type, byte_length, fields, match):
    arrow_type = pa.struct([(name, pa.type_for_alias(physical_type)) for name, physical_type in fields])
    metadata = {"logicalType": logical_type, "scale": "9"}
    if byte_length is not None:
        metadata["byteLength"] = byte_length
    field = pa.field("t", arrow_type, metadata=metadata)
    array = pa.StructArray.from_arrays(
        [pa.array([0], type=child.type) for child in arrow_type], fields=list(arrow_type), mask=pa.array([True])
    )
    batch = pa.record_batch([array], schema=pa.schema([field]))

    with pytest.raises(InterfaceError, match=match):
        _rows(False, batch)


def test_cython_compact_scale_seven_timestamp_rescales_to_output_unit():
    field = pa.field("t", pa.int64(), metadata={"logicalType": "TIMESTAMP_NTZ", "scale": "7"})

    def convert(coefficients, force_microseconds=False):
        batch = pa.record_batch([pa.array(coefficients, type=field.type)], schema=pa.schema([field]))
        stream = _export_batches(batch)
        (converted,) = ArrowStreamTableIterator(
            ctypes.addressof(stream), ArrowConverterContext(), force_microsecond_precision=force_microseconds
        )
        return converted.column(0)

    coefficients = [10_000_000, -1, None]
    micros = convert([*coefficients, INT64_MIN], force_microseconds=True)
    assert micros.type == pa.timestamp("us")
    assert micros.cast(pa.int64()).to_pylist() == [1_000_000, -1, None, INT64_MIN // 10]

    nanos = convert(coefficients)
    assert nanos.type == pa.timestamp("ns")
    assert nanos.cast(pa.int64()).to_pylist() == [1_000_000_000, -100, None]
    with pytest.raises(InterfaceError, match="nanoseconds overflows int64 range"):
        convert([INT64_MIN])


@pytest.mark.parametrize("decimal", [False, True], ids=["int64", "decimal128"])
@pytest.mark.parametrize("use_numpy", [False, True], ids=["decimal-context", "numpy"])
def test_cython_fixed_scaled_rows_ignore_decimal_context(decimal, use_numpy):
    np = pytest.importorskip("numpy") if use_numpy else None
    batch = _fixed_batch([12345, -12340, None], 2, decimal=decimal)
    with localcontext(prec=3) as context:
        context.traps[Inexact] = True
        rows = _rows(use_numpy, batch)

    if np is not None:
        assert rows == [(123.45,), (-123.4,), (None,)]
        assert all(isinstance(value, np.float64) for (value,) in rows[:2])
    else:
        assert rows == [(Decimal("123.45"),), (Decimal("-123.40"),), (None,)]
        assert rows[1][0].as_tuple() == Decimal("-123.40").as_tuple()


@pytest.mark.parametrize("decimal_comma", [False, True], ids=["decimal-point", "decimal-comma"])
def test_cython_fixed_scaled_doubles_round_once_irrespective_of_locale(decimal_comma):
    previous = locale.setlocale(locale.LC_NUMERIC)
    try:
        if decimal_comma:
            for candidate in ("de_DE.UTF-8", "fr_FR.UTF-8", "German_Germany"):
                try:
                    locale.setlocale(locale.LC_NUMERIC, candidate)
                except locale.Error:
                    continue
                if locale.localeconv()["decimal_point"] == ",":
                    break
            else:
                pytest.skip("decimal-comma locale unavailable")
        else:
            locale.setlocale(locale.LC_NUMERIC, "C")

        values = [9_007_199_254_740_995, -9_007_199_254_740_995, 1_234_567_890, INT64_MIN, None]
        for scale in (1, 9):
            for decimal in (False, True):
                stream = _export_batches(_fixed_batch(values, scale, decimal=decimal))
                (batch,) = _table_iterator(stream, number_to_decimal=False)
                assert batch.column(0).type == pa.float64()
                assert batch.column(0).to_pylist() == [
                    float(_scaled(n, scale)) if n is not None else None for n in values
                ]
    finally:
        locale.setlocale(locale.LC_NUMERIC, previous)


@pytest.mark.parametrize("scale", [0, 5])
@pytest.mark.parametrize("number_to_decimal", [False, True])
@pytest.mark.parametrize(
    "values",
    [[INT64_MIN, 123450, INT64_MAX], [-(2**53), None, 2**53], [None, None], []],
    ids=["range", "nullable-exact", "null", "empty"],
)
def test_cython_fixed_in_range_table_matches_int64(scale, number_to_decimal, values):
    integer = _export_batches(_fixed_batch(values, scale, decimal=False))
    decimal = _export_batches(_fixed_batch([INT64_MAX + 1, *values], scale, decimal=True).slice(1))
    if values:
        (expected,) = _table_iterator(integer, number_to_decimal)
        (actual,) = _table_iterator(decimal, number_to_decimal)
        assert actual.equals(expected, check_metadata=True)
    else:
        actual = _table_iterator(decimal, number_to_decimal)
        try:
            assert list(actual) == []
            assert actual.get_converted_schema().equals(
                _table_iterator(integer, number_to_decimal).get_converted_schema(), check_metadata=True
            )
        finally:
            del actual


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
    "precision",
    [SIMPLE_INTERVAL_PRECISION, COMPOUND_INTERVAL_PRECISION],
    ids=["simple", "compound"],
)
def test_cython_in_range_decimal_interval_table_keeps_duration_ns(precision):
    nanos = [INT64_MAX, None, -1, 1_234_567]
    decimal = _interval_batch(nanos, precision, decimal=True)
    decimal_stream = _export_batches(decimal)
    (actual,) = _table_iterator(decimal_stream, number_to_decimal=False)

    assert actual.column(0).type == pa.duration("ns")
    assert actual.column(0).cast(pa.int64()).to_pylist() == nanos

    if precision == SIMPLE_INTERVAL_PRECISION:
        integer = _interval_batch(nanos, precision, decimal=False)
        integer_stream = _export_batches(integer)
        (integer_table,) = _table_iterator(integer_stream, number_to_decimal=False)
        assert actual.equals(integer_table, check_metadata=True)


@pytest.fixture(params=[False, True], ids=["cython", "native"])
def use_core_arrow(request):
    if request.param and not sf_core_python.native_arrow_enabled():
        pytest.skip("native Arrow extension is unavailable")
    return request.param


def test_per_batch_simple_interval_preserves_wide_nanoseconds(use_core_arrow):
    small = _interval_batch([INT64_MIN, None, INT64_MAX], SIMPLE_INTERVAL_PRECISION, decimal=True)
    wide = _interval_batch([1, None, 10_368_000_000_000_000_000], SIMPLE_INTERVAL_PRECISION, decimal=True)
    stream = _export_batches(small, wide)

    narrow_batch, wide_batch = create_table_iterator(
        ctypes.addressof(stream), context=ArrowConverterContext(), use_core_arrow=use_core_arrow
    )

    assert narrow_batch.column(0).type == pa.duration("ns")
    assert narrow_batch.column(0).cast(pa.int64()).to_pylist() == [INT64_MIN, None, INT64_MAX]
    assert wide_batch.equals(wide, check_metadata=True)


@pytest.mark.parametrize("path", ["rows", "numpy", "table", "collection", "empty-schema"])
def test_scaled_simple_interval_is_rejected(use_core_arrow, path):
    # 1,000,000.0 ns is 1 ms; interpreting its coefficient as nanoseconds gives 10 ms.
    batch = _interval_batch([10_000_000], SIMPLE_INTERVAL_PRECISION, decimal=True, physical_scale=1)
    stream = _export_batches(batch.slice(0, 0) if path == "empty-schema" else batch)
    context = ArrowConverterContext()
    with pytest.raises(InterfaceError, match="INTERVAL_DAY_TIME Decimal128 requires a physical scale of 0, got 1"):
        if path in {"rows", "numpy"}:
            next(
                create_row_iterator(
                    ctypes.addressof(stream),
                    context=context,
                    use_numpy=path == "numpy",
                    use_core_arrow=use_core_arrow,
                )
            )
        else:
            iterator = create_table_iterator(ctypes.addressof(stream), context=context, use_core_arrow=use_core_arrow)
            if path == "table":
                next(iterator)
            else:
                collect_arrow_table(iterator, force_return_table=path == "empty-schema")


@pytest.mark.parametrize("logical_type", ["FIXED", "INTERVAL_DAY_TIME"])
def test_collect_nested_decimal_children_preserves_schema_and_values(use_core_arrow, logical_type):
    scalar = _fixed_batch([1], 0, decimal=True, precision=38)
    if logical_type == "INTERVAL_DAY_TIME":
        child = _interval_batch([1], SIMPLE_INTERVAL_PRECISION, decimal=True)
        wide = WIDE_INTERVAL_NS
    else:
        child = scalar
        wide = INT64_MAX + 1
    nested_type = pa.list_(child.schema.field(0).with_name("item"))
    # Native tables only accept structured arrays as pass-through fields without a logical type.
    metadata = None if use_core_arrow else {"logicalType": "ARRAY"}
    nested_field = pa.field("nested", nested_type, metadata=metadata)
    schema = pa.schema([scalar.schema.field(0), nested_field])
    values = [[Decimal(1), None], [Decimal(wide)]]
    batches = [
        pa.record_batch([scalar.column(0), pa.array([value], type=nested_type)], schema=schema) for value in values
    ]
    if logical_type == "INTERVAL_DAY_TIME" and not use_core_arrow:
        stream = _export_batches(*batches)
        small_batch, wide_batch = _table_iterator(stream, number_to_decimal=False)
        small = small_batch.column("nested").values
        assert small.type == pa.duration("ns")
        assert small.cast(pa.int64()).to_pylist() == [1, None]
        assert wide_batch.schema.field("nested").equals(nested_field, check_metadata=True)
        assert wide_batch.column("nested").to_pylist() == values[1:]

    stream = _export_batches(*batches)
    table = collect_arrow_table(
        create_table_iterator(ctypes.addressof(stream), context=ArrowConverterContext(), use_core_arrow=use_core_arrow)
    )

    assert table.column(0).type == pa.int64()
    assert table.schema.field("nested").equals(nested_field, check_metadata=True)
    assert table.column("nested").to_pylist() == values


@pytest.mark.parametrize("logical_type", ["FIXED", "INTERVAL_DAY_TIME"])
def test_nested_decimal_map_values_keep_row_types_with_numpy(use_core_arrow, logical_type):
    np = pytest.importorskip("numpy")
    if logical_type == "FIXED":
        item = _fixed_batch([123], 2, decimal=True)
        expected = Decimal("1.23")
    else:
        item = _interval_batch([1_234_567], SIMPLE_INTERVAL_PRECISION, decimal=True)
        expected = np.timedelta64(1, "ms")

    key_field = pa.field("key", pa.string(), nullable=False, metadata={"logicalType": "TEXT"})
    map_type = pa.map_(key_field, item.schema.field(0).with_name("value"))
    field = pa.field("nested", map_type, metadata={"logicalType": "MAP"})
    array = pa.MapArray.from_arrays([0, 1], pa.array(["a"]), item.column(0), type=map_type)
    stream = _export_batches(pa.record_batch([array], schema=pa.schema([field])))

    ((row,),) = create_row_iterator(
        ctypes.addressof(stream), context=ArrowConverterContext(), use_numpy=True, use_core_arrow=use_core_arrow
    )

    assert type(row["a"]) is type(expected)
    assert row["a"] == expected


@pytest.mark.parametrize("value", [2**53 + 1, -(2**53 + 1)], ids=["positive", "negative"])
@pytest.mark.parametrize("path", ["batch", "collection", "value-before-null", "null-before-value"])
def test_nullable_unscaled_fixed_is_exact_in_pandas(use_core_arrow, value, path):
    pytest.importorskip("pandas")
    values = [None, value] if path == "null-before-value" else [value, None]
    partials = [values[:1], values[1:]] if path in {"value-before-null", "null-before-value"} else [values]
    batches = [_fixed_batch(part, 0, decimal=True) for part in partials]
    stream = _export_batches(*batches)
    iterator = create_table_iterator(
        ctypes.addressof(stream), context=ArrowConverterContext(), use_core_arrow=use_core_arrow
    )

    converted = next(iterator) if path == "batch" else collect_arrow_table(iterator)
    assert converted.schema.field(0).type == pa.decimal128(20, 0)
    assert converted.to_pandas()["n"].tolist() == [None if n is None else Decimal(n) for n in values]


@pytest.mark.parametrize("path", ["batch", "value-before-null", "null-before-value"])
@pytest.mark.parametrize("precision", [20, None], ids=["declared-precision", "default-precision"])
def test_cython_nullable_unscaled_int64_fixed_is_exact_in_pandas(path, precision):
    pytest.importorskip("pandas")
    value = 2**53 + 1
    values = [None, value] if path == "null-before-value" else [value, None]
    parts = [values] if path == "batch" else [[n] for n in values]
    metadata = {"logicalType": "FIXED", "scale": "0"}
    if precision is not None:
        metadata["precision"] = str(precision)
    field = pa.field("n", pa.int64(), metadata=metadata)
    batches = [pa.record_batch([pa.array(part, type=field.type)], schema=pa.schema([field])) for part in parts]

    stream = _export_batches(*batches)
    iterator = _table_iterator(stream, number_to_decimal=False)
    try:
        converted = next(iterator) if path == "batch" else collect_arrow_table(iterator)
    finally:
        del iterator

    expected_field = field.with_type(pa.decimal128(precision or 38, 0))
    assert converted.schema.field(0).equals(expected_field, check_metadata=True)
    assert converted.to_pandas()["n"].tolist() == [None if n is None else Decimal(n) for n in values]


@pytest.mark.parametrize("wide_first", [False, True], ids=["narrow-first", "wide-first"])
@pytest.mark.parametrize("scale, number_to_decimal", [(0, False), (5, False), (5, True)])
def test_collect_fixed_keeps_exact_decimals_in_mixed_width_column(use_core_arrow, wide_first, scale, number_to_decimal):
    small = _fixed_batch([1 if scale == 0 else INT64_MAX, None], scale, decimal=True, precision=38)
    wide = _fixed_batch([INT64_MAX + 1], scale, decimal=True, precision=38)
    mixed = [wide, small] if wide_first else [small, wide]
    always_small = _fixed_batch([1, 2], 0, decimal=True, precision=38)
    batches = [
        pa.RecordBatch.from_arrays(
            [batch.column(0), always_small.column(0).slice(0, batch.num_rows)],
            schema=pa.schema([batch.schema.field(0), always_small.schema.field(0).with_name("small")]),
        )
        for batch in mixed
    ]
    stream = _export_batches(*batches)

    table = collect_arrow_table(
        create_table_iterator(
            ctypes.addressof(stream),
            context=ArrowConverterContext(),
            number_to_decimal=number_to_decimal,
            use_core_arrow=use_core_arrow,
        )
    )

    assert table.schema.field(0).equals(wide.schema.field(0), check_metadata=True)
    assert table.column(0).to_pylist() == [value for batch in mixed for value in batch.column(0).to_pylist()]
    assert table.column(1).type == pa.int64()
    assert table.column(1).to_pylist() == ([1, 1, 2] if wide_first else [1, 2, 1])


@pytest.mark.parametrize("wide_first", [False, True], ids=["narrow-first", "wide-first"])
def test_collect_simple_intervals_preserves_wide_nanoseconds(use_core_arrow, wide_first):
    small = _interval_batch([None, -1], SIMPLE_INTERVAL_PRECISION, decimal=True)
    wide = _interval_batch([WIDE_INTERVAL_NS], SIMPLE_INTERVAL_PRECISION, decimal=True)
    batches = [wide, small] if wide_first else [small, wide]
    stream = _export_batches(*batches)

    table = collect_arrow_table(
        create_table_iterator(ctypes.addressof(stream), context=ArrowConverterContext(), use_core_arrow=use_core_arrow)
    )

    assert table.equals(pa.Table.from_batches(batches), check_metadata=True)


def test_cython_failed_collection_preparation_cannot_be_retried():
    wide = _fixed_batch([INT64_MAX + 1], 0, decimal=True)
    stream = _export_stream_with_late_error(wide)
    iterator = _table_iterator(stream, number_to_decimal=False)
    try:
        with pytest.raises(InterfaceError, match="second Arrow batch read failed"):
            iterator.collect_batches()
        with pytest.raises(InterfaceError, match="earlier Arrow batch collection failed"):
            iterator.collect_batches()
    finally:
        del iterator


def test_failed_collection_drain_permanently_fails_iterator(use_core_arrow):
    batch = _fixed_batch([1], 0, decimal=False)
    stream = _export_stream_with_late_error(batch)
    context = ArrowConverterContext()
    iterator = create_table_iterator(ctypes.addressof(stream), context=context, use_core_arrow=use_core_arrow)
    try:
        with pytest.raises(InterfaceError, match="second Arrow batch read failed"):
            iterator.collect_batches()
        with pytest.raises(InterfaceError, match="earlier Arrow batch collection failed"):
            iterator.collect_batches()
        with pytest.raises(InterfaceError, match="earlier Arrow batch collection failed"):
            next(iterator, None)
    finally:
        del iterator

    stream = _export_batches(batch)
    iterator = create_table_iterator(ctypes.addressof(stream), context=context, use_core_arrow=use_core_arrow)
    try:
        assert iterator.collect_batches() == [batch]
        assert iterator.collect_batches() == []
        with pytest.raises(StopIteration):
            next(iterator)
    finally:
        del iterator


@pytest.mark.parametrize("offloaded", [False, True], ids=["direct", "offloaded"])
def test_failed_table_assembly_permanently_fails_iterator(use_core_arrow, offloaded):
    timestamp_type = pa.struct([("epoch", pa.int64()), ("fraction", pa.int32())])
    field = pa.field("ts", timestamp_type, metadata={"logicalType": "TIMESTAMP_NTZ", "scale": "9"})
    schema = pa.schema([field])
    # The later timestamp fits only at microsecond precision, so its converted schema differs.
    batches = [
        pa.record_batch([pa.array([{"epoch": epoch, "fraction": 123_456_000}], type=timestamp_type)], schema=schema)
        for epoch in (1_705_314_600, 253_402_300_799)
    ]
    stream = _export_batches(*batches)
    iterator = create_table_iterator(
        ctypes.addressof(stream), context=ArrowConverterContext(), use_core_arrow=use_core_arrow
    )
    if offloaded:
        iterator = OffloadedTableIterator(iterator)

    try:
        with pytest.raises(pa.ArrowInvalid, match="Schema at index 1 was different"):
            collect_arrow_table(iterator)
        with pytest.raises(InterfaceError, match="earlier Arrow batch collection failed"):
            collect_arrow_table(iterator)
        with pytest.raises(InterfaceError, match="earlier Arrow batch collection failed"):
            next(iterator, None)
    finally:
        del iterator


def test_failed_empty_table_assembly_permanently_fails_iterator():
    if not sf_core_python.native_arrow_enabled():
        pytest.skip("native Arrow extension is unavailable")
    field = pa.field("t", pa.int64(), metadata={"logicalType": "TIME", "scale": "10"})
    batch = pa.record_batch([pa.array([], type=field.type)], schema=pa.schema([field]))
    stream = _export_batches(batch)
    iterator = create_table_iterator(
        ctypes.addressof(stream), context=ArrowConverterContext(), use_core_arrow=True
    )
    try:
        with pytest.raises(InterfaceError, match="invalid scale value 10 for TIME"):
            collect_arrow_table(iterator, force_return_table=True)
        with pytest.raises(InterfaceError, match="earlier Arrow batch collection failed"):
            collect_arrow_table(iterator)
    finally:
        del iterator


@pytest.mark.parametrize("metadata_scale", [None, b"0", b"5"], ids=["missing", "zero", "nonzero"])
@pytest.mark.parametrize("use_numpy", [False, True])
def test_fixed_with_untrustworthy_metadata_scale_uses_arrow_decimal(use_core_arrow, metadata_scale, use_numpy):
    if use_numpy:
        pytest.importorskip("numpy")
    batch = _fixed_batch([1234, None], 2, decimal=True)
    field = batch.schema.field(0)
    metadata = field.metadata
    if metadata_scale is None:
        del metadata[b"scale"]
    else:
        metadata[b"scale"] = metadata_scale
    batch = pa.RecordBatch.from_arrays([batch.column(0)], schema=pa.schema([field.with_metadata(metadata)]))
    context = ArrowConverterContext()
    row_stream = _export_batches(batch)
    table_stream = _export_batches(batch)
    empty_stream = _export_batches(batch.slice(0, 0))

    rows = list(
        create_row_iterator(
            ctypes.addressof(row_stream), context=context, use_numpy=use_numpy, use_core_arrow=use_core_arrow
        )
    )
    (converted,) = create_table_iterator(ctypes.addressof(table_stream), context=context, use_core_arrow=use_core_arrow)
    empty_schema = create_table_iterator(
        ctypes.addressof(empty_stream), context=context, use_core_arrow=use_core_arrow
    ).get_converted_schema()

    assert rows == [(Decimal("12.34"),), (None,)]
    assert type(rows[0][0]) is Decimal
    assert converted.equals(batch, check_metadata=True)
    assert empty_schema.equals(batch.schema, check_metadata=True)
