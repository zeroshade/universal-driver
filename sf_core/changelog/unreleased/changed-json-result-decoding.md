---
category: change
---

- Changed the Arrow type of a `FIXED` column in a JSON result to follow its declared precision: `Int64` for a precision of at most 18 and `Decimal128` above that, whatever the values. It used to be `Int64` until a value needed more, chunk by chunk, so one result could mix both and fail while being read. A consumer of the Arrow stream now sees a column such as `NUMBER(38,0)` with small values as `Decimal128(38, 0)`; the JDBC, Python and .NET wrappers convert such a batch as they converted the `Int64` one. A simple day-time interval (`INTERVAL DAY`, `HOUR`, `MINUTE`, `SECOND`) in a JSON result likewise is always `Decimal128(38, 0)` instead of `Int64` until a value needed more. (snowflakedb/drivers#1398)
- Changed invalid UTF-8 inside a text value of a remote JSON result chunk from failing the fetch to being replaced with one U+FFFD per invalid byte, matching gosnowflake. The inline rowset of a query response still rejects invalid UTF-8. A chunk that decodes with replaced bytes logs one warning with the number of rows changed. Invalid bytes between rows or in a numeric or temporal value still fail the fetch. (snowflakedb/drivers#1398)
