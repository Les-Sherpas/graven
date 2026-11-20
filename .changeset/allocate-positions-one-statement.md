---
"@les-sherpas/graven-sql": patch
---

On MySQL/MariaDB, `decide` allocates global positions in one statement instead of two, through `last_insert_id(expr)`. `select last_insert_id()` in the same connection after an append now returns the last allocated global position.
