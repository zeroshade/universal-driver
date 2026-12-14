---
category: bugfix
---
- Fixed a serializable result set reporting a row count of 0 for a chunk whose row count is unknown; `getRowCount()` now returns -1 when any chunk has no count. (snowflakedb/drivers#1398)
