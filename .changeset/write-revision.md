---
"@spare-cycles/graven": minor
"@spare-cycles/graven-sql": minor
---

`defineEvent` takes an optional `writeRevision` (1 ≤ `writeRevision` ≤ `latestRevision`, default `latestRevision`): a revision can be declared and read one deploy before it is written. Under a rolling deploy, an instance that does not know a revision throws `UnknownEventRevisionError` when it reads one; with `writeRevision` set to the older revision, new events keep being stored at it (validated by its upcaster, stored as given) while the newer revision already reads. `ParsedInsertable` gains `storedPayload`, the payload as stored.
