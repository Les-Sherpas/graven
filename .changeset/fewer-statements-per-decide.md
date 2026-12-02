---
"@spare-cycles/graven": patch
"@spare-cycles/graven-sql": patch
---

A successful inline projection no longer sends `release savepoint`; its savepoint stays open until the transaction ends. On MySQL/MariaDB, `decide` allocates global positions in one statement instead of two, through `last_insert_id(expr)`: `select last_insert_id()` in the same connection after an append now returns the last allocated global position. On Postgres, `decide` sets the stream's version in the same statement that inserts its events.
