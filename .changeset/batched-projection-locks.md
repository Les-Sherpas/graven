---
"@les-sherpas/graven": minor
"@les-sherpas/graven-sql": minor
---

`EventStoreTransaction.lockProjectionShared`/`lockProjectionExclusive` are replaced by `lockProjectionsShared(names)`/`lockProjectionsExclusive(names)`. The SQL store takes all of them in one statement ordered by key, so `decide` with several inline projections sends one lock statement instead of one per projection. Custom adapters must implement the new methods.
