---
"@spare-cycles/graven": minor
"@spare-cycles/graven-sql": minor
---

Aggregates can opt into snapshots with `defineAggregate({ snapshot: { version, every, schema } })`. A decision on a snapshotting aggregate now receives only the events after the stored snapshot, not the full history. Run `migrate()` to create the new `graven_snapshots` table before deploying a snapshotting aggregate; aggregates without `snapshot` never touch it. `EventStore` gains `readStreamAfter` and `readSnapshot`, `EventStoreTransaction` gains `writeSnapshot`, and `Aggregate` gains `snapshot`: a custom store or a hand-built `Aggregate` must add them. `createSqlEventStore({ tables })` accepts `snapshots` to rename the new table.

`EventStoreTransaction.lockProjectionShared`/`lockProjectionExclusive` are replaced by `lockProjectionsShared(names)`/`lockProjectionsExclusive(names)`. The SQL store takes all of them in one statement ordered by key, so `decide` with several inline projections sends one lock statement instead of one per projection. Custom adapters must implement the new methods.
