---
category: bugfix
---
- Fixed row iteration treating a failed read of a later result chunk as the end of the result; `fetchone()` and cursor iteration now raise the error. (snowflakedb/drivers#1398)
