---
category: bugfix
---
- Fixed `ResultBatch.rowcount` reporting 0 for a batch whose row count is unknown; it is now -1. (snowflakedb/drivers#1398)
