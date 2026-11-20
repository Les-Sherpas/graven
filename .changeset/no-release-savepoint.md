---
"@les-sherpas/graven": patch
"@les-sherpas/graven-sql": patch
---

A successful inline projection no longer sends `release savepoint`; its savepoint stays open until the transaction ends.
