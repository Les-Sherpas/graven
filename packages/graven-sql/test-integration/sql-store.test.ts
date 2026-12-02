import { afterAll, assert, beforeEach, describe, expect, it, vi } from "vitest";
import { z } from "zod";
import {
  decide,
  fold,
  defineAggregate,
  defineEvent,
  defineProjection,
  defineProjector,
  DuplicateEventIdError,
  GravenError,
  InvalidStoredRowError,
  ProjectionAggregateMismatchError,
  rebuild,
  runProjector,
} from "@spare-cycles/graven";
import { createSqlEventStore, type GravenDatabase, type SqlEventStore } from "@spare-cycles/graven-sql";
import { Kysely, MysqlDialect, PostgresDialect, sql, type LogEvent } from "kysely";
import mysql2 from "mysql2";
import pg from "pg";

const POSTGRES_URL = process.env.GRAVEN_POSTGRES_URL;
const MYSQL_URL = process.env.GRAVEN_MYSQL_URL;

if (!POSTGRES_URL) {
  throw new Error("GRAVEN_POSTGRES_URL must be set for graven-sql integration tests");
}
if (!MYSQL_URL) {
  throw new Error("GRAVEN_MYSQL_URL must be set for graven-sql integration tests");
}

type TestDatabase = GravenDatabase & { widgets_read: { id: string; name: string } };

let trace: string[] | null = null;
const log = (event: LogEvent) => {
  trace?.push(event.query.sql);
};

const pgDb = new Kysely<TestDatabase>({ dialect: new PostgresDialect({ pool: new pg.Pool({ connectionString: POSTGRES_URL }) }), log });
// No `timezone` option: the store must keep `occurred_at` right whatever the pool converts.
const mysqlDb = new Kysely<TestDatabase>({ dialect: new MysqlDialect({ pool: mysql2.createPool({ uri: MYSQL_URL }) }), log });

const TABLES = ["graven_events", "graven_streams", "graven_checkpoints", "graven_locks", "graven_snapshots"] as const satisfies readonly (keyof GravenDatabase)[];

const counterCreated = defineEvent({ eventType: "counter.created" as const, latestRevision: 1, latest: z.object({}) });
const counterIncremented = defineEvent({ eventType: "counter.incremented" as const, latestRevision: 1, latest: z.object({ by: z.number() }) });
type CounterState = { count: number } | null;
const counterStateSchema = z.object({ count: z.number() }).nullable();

function makeCounter(options: { readonly elideNoOps?: boolean; readonly every?: number } = {}) {
  return defineAggregate({
    type: "counter",
    events: [counterCreated, counterIncremented],
    initialState: null,
    elideNoOps: options.elideNoOps ?? false,
    ...(options.every === undefined ? {} : { snapshot: { version: 1, every: options.every, schema: counterStateSchema } }),
    evolve: (state: CounterState, event): CounterState => {
      switch (event.eventType) {
        case "counter.created":
          return { count: 0 };
        case "counter.incremented":
          return event.payload.by === 0 ? (state ?? { count: 0 }) : { count: (state?.count ?? 0) + event.payload.by };
      }
    },
  });
}

const plainCounter = makeCounter();
const snapCounter = makeCounter({ every: 3 });
const createCounter = () => ({ emit: [{ eventType: "counter.created" as const, payload: {} }], result: null });
const incrementCounter = (by: number) => () => ({ emit: [{ eventType: "counter.incremented" as const, payload: { by } }], result: null });

const cases = [
  {
    name: "postgres (pg)",
    db: pgDb,
    truncate: () => sql`truncate ${sql.join(TABLES.map((t) => sql.table(t)))}`.execute(pgDb),
    decideStatements: { one: 10, two: 12 },
    positionStatements: 2,
  },
  {
    name: "mariadb (mysql2)",
    db: mysqlDb,
    truncate: async () => {
      for (const t of TABLES) await mysqlDb.deleteFrom(t).execute();
    },
    decideStatements: { one: 10, two: 12 },
    positionStatements: 1,
  },
];

describe.each(cases)("SqlEventStore ($name)", ({ name, db, truncate, decideStatements, positionStatements }) => {
  let store: SqlEventStore<TestDatabase>;

  beforeEach(async () => {
    store = createSqlEventStore({ db });
    await store.migrate();
    await truncate();
    await db.updateTable("graven_positions").set({ position: 0 }).where("id", "=", 1).execute();
  });

  function event(eventId: string) {
    return { eventId, eventType: "widget.created", eventRevision: 1, payload: { note: "hi" }, occurredAt: new Date() };
  }

  const scratchRow = (key: string) =>
    db.selectFrom("graven_locks").select("lock_key").where("lock_key", "=", key).executeTakeFirst();

  async function traced(run: () => Promise<unknown>): Promise<string[]> {
    trace = [];
    try {
      await run();
      return trace;
    } finally {
      trace = null;
    }
  }

  it("migrate() twice in a row is a no-op the second time", async () => {
    await store.migrate();
    expect(await store.currentPosition()).toBe(0);
  });

  it("appends and reads a stream in version order", async () => {
    await store.append({
      streamId: "s1",
      aggregateType: "widget",
      expected: { kind: "no-stream" },
      events: [event("e1"), event("e2")],
      metadata: { correlationId: "c1" },
    });

    const rows = await store.readStream("s1");
    expect(rows.map((r) => r.streamVersion)).toEqual([1, 2]);
    expect(await store.currentPosition()).toBe(2);
  });

  it("a repeated event id is reported as DuplicateEventIdError, not a raw driver error", async () => {
    const append = (streamId: string) =>
      store.append({
        streamId,
        aggregateType: "widget",
        expected: { kind: "no-stream" },
        events: [event("same-id")],
        metadata: { correlationId: streamId },
      });

    await append("s1");
    await expect(append("s2")).rejects.toThrow(DuplicateEventIdError);
  });

  it("20 concurrent decide-style appends on one stream leave 20 gap-free positions", async () => {
    // Retries only a GravenError, the expected outcome of racing one optimistic version. A
    // raw driver error such as a deadlock is rethrown, so 20/20 here is a liveness proof.
    const append = async (index: number) => {
      for (let attempt = 1; ; attempt++) {
        try {
          await store.transaction(async (tx) => {
            await tx.lockStream("s1");
            const existing = await tx.readStream("s1");
            await tx.append({
              streamId: "s1",
              aggregateType: "widget",
              expected: existing.length === 0 ? { kind: "no-stream" } : { kind: "exact", version: existing.length },
              events: [event(`e${index}`)],
              metadata: { correlationId: `c${index}` },
            });
          });
          return;
        } catch (error) {
          if (!(error instanceof GravenError) || attempt > 50) throw error;
        }
      }
    };

    await Promise.all(Array.from({ length: 20 }, (_, i) => append(i)));

    const expected = Array.from({ length: 20 }, (_, i) => i + 1);
    expect((await store.readStream("s1")).map((r) => r.streamVersion)).toEqual(expected);
    expect((await store.readGlobal({ fromPosition: 0, limit: 100 })).map((r) => r.globalPosition)).toEqual(expected);
  });

  it("lockStream blocks a concurrent decide until the holder commits", async () => {
    const order: string[] = [];
    const { promise: gate, resolve: openGate } = Promise.withResolvers<void>();

    const first = store.transaction(async (tx) => {
      await tx.lockStream("s1");
      await gate;
      await tx.append({
        streamId: "s1",
        aggregateType: "widget",
        expected: { kind: "no-stream" },
        events: [event("e1")],
        metadata: { correlationId: "c1" },
      });
      order.push("first-committed");
    });
    await new Promise((resolve) => setTimeout(resolve, 50));

    const second = store.transaction(async (tx) => {
      await tx.lockStream("s1");
      order.push("second-locked");
      const existing = await tx.readStream("s1");
      await tx.append({
        streamId: "s1",
        aggregateType: "widget",
        expected: { kind: "exact", version: existing.length },
        events: [event("e2")],
        metadata: { correlationId: "c2" },
      });
    });

    openGate();
    await Promise.all([first, second]);

    expect(order).toEqual(["first-committed", "second-locked"]);
    expect((await store.readStream("s1")).map((r) => r.streamVersion)).toEqual([1, 2]);
  });

  it("readGlobal orders by position", async () => {
    await store.append({
      streamId: "s1",
      aggregateType: "widget",
      expected: { kind: "no-stream" },
      events: [event("e1"), event("e2")],
      metadata: { correlationId: "c1" },
    });

    expect((await store.readGlobal({ fromPosition: 0, limit: 100 })).map((e) => e.eventId)).toEqual(["e1", "e2"]);
  });

  it("read filters: aggregate type and stream ids by type", async () => {
    await store.append({
      streamId: "w1",
      aggregateType: "widget",
      expected: { kind: "no-stream" },
      events: [event("e1"), event("e2"), event("e3")],
      metadata: { correlationId: "c1" },
    });
    await store.append({
      streamId: "g1",
      aggregateType: "gadget",
      expected: { kind: "no-stream" },
      events: [event("e4")],
      metadata: { correlationId: "c2" },
    });

    expect(
      (await store.readGlobal({ fromPosition: 0, limit: 10, aggregateType: "gadget" })).map((e) => e.eventId),
    ).toEqual(["e4"]);
    expect((await store.readGlobal({ fromPosition: 1, limit: 2 })).map((e) => e.eventId)).toEqual(["e2", "e3"]);
    expect(await store.readStreamIds("widget")).toEqual(["w1"]);
  });

  it("decide projects inline and rebuild restores the read table from the log", async () => {
    await db.schema.dropTable("widgets_read").ifExists().execute();
    await db.schema
      .createTable("widgets_read")
      .addColumn("id", "varchar(255)", (c) => c.primaryKey())
      .addColumn("name", "varchar(255)", (c) => c.notNull())
      .execute();

    const created = defineEvent({ eventType: "widget.created" as const, latestRevision: 1, latest: z.object({ name: z.string() }) });
    const widget = defineAggregate({
      type: "widget",
      events: [created],
      initialState: null,
      evolve: (_state: { name: string } | null, e): { name: string } => ({ name: e.payload.name }),
    });
    const projection = defineProjection<{ name: string } | null, readonly [typeof created], Kysely<TestDatabase>>({
      name: "widgets",
      aggregate: widget,
      apply: async ({ streamId, state, writer }) => {
        await writer.deleteFrom("widgets_read").where("id", "=", streamId).execute();
        if (state) await writer.insertInto("widgets_read").values({ id: streamId, name: state.name }).execute();
      },
      wipe: async (writer) => {
        await writer.deleteFrom("widgets_read").execute();
      },
    });
    const projected = createSqlEventStore({ db, projections: [projection] });
    const readTable = () => db.selectFrom("widgets_read").select(["id", "name"]).orderBy("id").execute();

    for (const [id, name] of [["w1", "a"], ["w2", "b"]] as const) {
      await decide(projected, widget, id, () => ({ emit: [{ eventType: "widget.created" as const, payload: { name } }], result: null }));
    }
    expect(await readTable()).toEqual([{ id: "w1", name: "a" }, { id: "w2", name: "b" }]);

    await db.deleteFrom("widgets_read").where("id", "=", "w1").execute();
    await db.insertInto("widgets_read").values({ id: "stale", name: "x" }).execute();
    expect(await rebuild(projected)).toEqual({ projections: ["widgets"], streams: 2 });
    expect(await readTable()).toEqual([{ id: "w1", name: "a" }, { id: "w2", name: "b" }]);

    await db.schema.dropTable("widgets_read").execute();
  });

  const countedEvent = defineEvent({ eventType: "widget.created" as const, latestRevision: 1, latest: z.object({ name: z.string() }) });
  const countedWidget = defineAggregate({
    type: "widget",
    events: [countedEvent],
    initialState: null,
    evolve: (_state: { name: string } | null, e): { name: string } => ({ name: e.payload.name }),
  });
  const counted = (projectionName: string, after: () => void = () => {}) =>
    defineProjection<{ name: string } | null, readonly [typeof countedEvent], Kysely<TestDatabase>>({
      name: projectionName,
      aggregate: countedWidget,
      apply: async ({ streamId, version, writer }) => {
        await writer.insertInto("graven_locks").values({ lock_key: `row:${projectionName}:${streamId}:${version}` }).execute();
        after();
      },
    });
  const emitCreated = () => ({ emit: [{ eventType: "widget.created" as const, payload: { name: "a" } }], result: null });

  it("a warm decide sends the expected statements", async () => {
    const projections = [counted("counted_a"), counted("counted_b")];

    for (const n of [1, 2]) {
      const projected = createSqlEventStore({ db, projections: projections.slice(0, n) });
      await decide(projected, countedWidget, `w${n}`, emitCreated);
      const sent = await traced(() => decide(projected, countedWidget, `w${n}`, emitCreated));

      expect(sent).toHaveLength(n === 1 ? decideStatements.one : decideStatements.two);
      expect(sent.filter((s) => s.includes("graven_positions"))).toHaveLength(positionStatements);
      expect(sent.filter((s) => s.startsWith("update") && s.includes("graven_streams"))).toHaveLength(name.startsWith("postgres") ? 0 : 1);
      expect(sent.filter((s) => s.startsWith("release savepoint"))).toHaveLength(0);
      expect(sent.filter((s) => s.includes(" for share") || s.includes("lock in share mode"))).toHaveLength(1);
    }
  });

  it("an earlier projection's writes survive a later projection's failure", async () => {
    const failing = counted("fail", () => {
      throw new Error("boom");
    });
    const projected = createSqlEventStore({ db, projections: [counted("counted_a"), failing], onProjectionError: () => {} });

    await decide(projected, countedWidget, "w1", emitCreated);

    expect(await scratchRow("row:counted_a:w1:1")).toBeDefined();
    expect(await scratchRow("row:fail:w1:1")).toBeUndefined();
    expect((await store.readStream("w1")).length).toBe(1);
  });

  it("lockProjectionsShared creates missing lock rows next to existing ones", async () => {
    await db.insertInto("graven_locks").values({ lock_key: "graven:projection:a" }).execute();

    await store.transaction((tx) => tx.lockProjectionsShared(["b", "a", "a"]));

    expect(await scratchRow("graven:projection:a")).toBeDefined();
    expect(await scratchRow("graven:projection:b")).toBeDefined();
  });

  it("decide rejects with ProjectionAggregateMismatchError when a projection was built over a different aggregate object", async () => {
    const created = defineEvent({ eventType: "widget.created" as const, latestRevision: 1, latest: z.object({ name: z.string() }) });
    function makeWidget() {
      return defineAggregate({
        type: "widget",
        events: [created],
        initialState: null,
        evolve: (_state: { name: string } | null, e): { name: string } => ({ name: e.payload.name }),
      });
    }
    const registeredAgainst = makeWidget();
    const decidedWith = makeWidget();
    const projection = defineProjection({
      name: "mismatched",
      aggregate: registeredAgainst,
      apply: async () => {},
    });
    const mismatched = createSqlEventStore({ db, projections: [projection] });

    await expect(
      decide(mismatched, decidedWith, "w1", () => ({ emit: [{ eventType: "widget.created" as const, payload: { name: "a" } }], result: null })),
    ).rejects.toThrow(ProjectionAggregateMismatchError);

    expect((await store.readStream("w1")).length).toBe(0);
  });

  it("a throw inside a savepoint rolls back its writes while the append survives", async () => {
    await store.transaction(async (tx) => {
      await tx.append({
        streamId: "s1",
        aggregateType: "widget",
        expected: { kind: "no-stream" },
        events: [event("e1")],
        metadata: { correlationId: "c1" },
      });
      await expect(
        tx.savepoint(async () => {
          await tx.writer.insertInto("graven_locks").values({ lock_key: "partial" }).execute();
          throw new Error("boom");
        }),
      ).rejects.toThrow("boom");
    });

    expect((await store.readStream("s1")).length).toBe(1);
    expect(await scratchRow("partial")).toBeUndefined();
  });

  it("an append rolled back by a savepoint does not poison the next append's version check", async () => {
    await store.transaction(async (tx) => {
      await tx.append({ streamId: "s1", aggregateType: "widget", expected: { kind: "no-stream" }, events: [event("e1")], metadata: { correlationId: "c1" } });
      await expect(
        tx.savepoint(async () => {
          await tx.append({ streamId: "s1", aggregateType: "widget", expected: { kind: "exact", version: 1 }, events: [event("e2")], metadata: { correlationId: "c2" } });
          throw new Error("boom");
        }),
      ).rejects.toThrow("boom");
      await tx.append({ streamId: "s1", aggregateType: "widget", expected: { kind: "exact", version: 1 }, events: [event("e3")], metadata: { correlationId: "c3" } });
    });
    expect((await store.readStream("s1")).map((e) => e.eventId)).toEqual(["e1", "e3"]);
  });

  it("a store built over a caller's Transaction joins it and rolls back with it", async () => {
    await expect(
      db.transaction().execute(async (trx) => {
        await createSqlEventStore({ db: trx }).transaction(async (tx) => {
          await tx.lockStream("s1");
          await tx.append({
            streamId: "s1",
            aggregateType: "widget",
            expected: { kind: "no-stream" },
            events: [event("e1")],
            metadata: { correlationId: "c1" },
          });
        });
        throw new Error("caller rollback");
      }),
    ).rejects.toThrow("caller rollback");

    expect(await store.readStream("s1")).toEqual([]);
  });

  it("a Date with milliseconds round-trips through occurred_at byte-identical", async () => {
    const occurredAt = new Date("2026-03-01T12:34:56.789Z");
    await store.append({
      streamId: "s1",
      aggregateType: "widget",
      expected: { kind: "no-stream" },
      events: [{ ...event("e1"), occurredAt }],
      metadata: { correlationId: "c1" },
    });

    const [row] = await store.readStream("s1");
    expect(row?.event.occurredAt.toISOString()).toBe(occurredAt.toISOString());
  });

  it.each([
    ["a string", "it's $1 ? --"],
    ["a numeric string", "42"],
    ["an array", [1, "a", { b: null }]],
    ["a number", 42],
    ["null", null],
    ["an object", { note: "it's", nested: { a: [1] } }],
  ])("a payload that is %s round-trips unchanged", async (_label, payload) => {
    await store.append({
      streamId: "s1",
      aggregateType: "widget",
      expected: { kind: "no-stream" },
      events: [{ ...event("e1"), payload }],
      metadata: { correlationId: "c1" },
    });

    const [row] = await store.readStream("s1");
    expect(row?.event.payload).toEqual(payload);
  });

  it("checkpoints default to 0 and an overwrite keeps the latest position", async () => {
    expect(await store.readCheckpoint("proj")).toBe(0);
    await store.writeCheckpoint("proj", 3);
    await store.writeCheckpoint("proj", 7);
    expect(await store.readCheckpoint("proj")).toBe(7);
  });

  it("a rebuild waits for a decide holding the shared lock, and the decide's write survives it", async () => {
    const order: string[] = [];
    const { promise: decideHolds, resolve: markHolds } = Promise.withResolvers<void>();
    const { promise: releaseDecide, resolve: letDecideCommit } = Promise.withResolvers<void>();

    const deciding = store.transaction(async (tx) => {
      await tx.lockProjectionsShared(["widgets"]);
      await tx.append({
        streamId: "s1",
        aggregateType: "widget",
        expected: { kind: "no-stream" },
        events: [event("e1")],
        metadata: { correlationId: "c1" },
      });
      markHolds();
      await releaseDecide;
      await tx.writer.insertInto("graven_locks").values({ lock_key: "row:s1" }).execute();
      order.push("decide-projected");
    });
    await decideHolds;

    const rebuilding = store.transaction(async (tx) => {
      await tx.lockProjectionsExclusive(["widgets"]);
      order.push("rebuild-locked");
      await tx.writer.deleteFrom("graven_locks").where("lock_key", "=", "row:s1").execute();
      if ((await tx.readStream("s1")).length > 0) {
        await tx.writer.insertInto("graven_locks").values({ lock_key: "row:s1" }).execute();
      }
    });

    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(order).toEqual([]);
    letDecideCommit();
    await Promise.all([deciding, rebuilding]);

    expect(order).toEqual(["decide-projected", "rebuild-locked"]);
    expect(await scratchRow("row:s1")).toBeDefined();
  });

  it("readStream rejects with InvalidStoredRowError when a row's metadata is valid JSON but not a valid EventMetadata", async () => {
    await store.append({
      streamId: "s1",
      aggregateType: "widget",
      expected: { kind: "no-stream" },
      events: [event("e1")],
      metadata: { correlationId: "c1" },
    });

    await sql`update graven_events set metadata = ${"{}"} where stream_id = ${"s1"}`.execute(db);

    let caught: unknown;
    try {
      await store.readStream("s1");
    } catch (error) {
      caught = error;
    }
    assert(caught instanceof InvalidStoredRowError);
    expect(caught.context.table).toBe("graven_events");
  });

  it("two concurrent runners of one projector apply each event exactly once", async () => {
    await store.append({
      streamId: "s1",
      aggregateType: "widget",
      expected: { kind: "no-stream" },
      events: [event("e1"), event("e2"), event("e3")],
      metadata: { correlationId: "c1" },
    });

    const rows: string[] = [];
    const projector = defineProjector<Kysely<TestDatabase>>({
      name: "collector",
      apply: async ({ stored }) => {
        rows.push(stored.eventId);
        await new Promise((resolve) => setTimeout(resolve, 5));
      },
    });

    // No checkpoint row exists yet for "collector": both runners race its creation through
    // `lockCheckpoint`, exercising SqlStore.transaction's deadlock retry.

    const [a, b] = await Promise.all([runProjector(store, projector), runProjector(store, projector)]);
    expect(rows).toEqual(["e1", "e2", "e3"]);
    expect(a + b).toBe(3);
    expect(await store.readCheckpoint("collector")).toBe(3);
  });

  describe("snapshots", () => {
    async function capture(counter: typeof plainCounter, id: string) {
      let seen: { state: CounterState; length: number } | undefined;
      const result = await decide(store, counter, id, (state, events) => {
        seen = { state, length: events.length };
        return null;
      });
      expect(result).toEqual({ appended: false, reason: "refused" });
      assert(seen !== undefined);
      return seen;
    }

    async function fullFold(id: string, upTo = Number.POSITIVE_INFINITY): Promise<CounterState> {
      const rows = (await store.readStream(id)).filter((row) => row.streamVersion <= upTo);
      return fold(plainCounter, rows.map((row) => plainCounter.events.parseStored(row)));
    }

    async function seedFour(id: string): Promise<void> {
      const at = new Date();
      const payloads = [{}, { by: 1 }, { by: 1 }, { by: 1 }];
      await store.append({
        streamId: id,
        aggregateType: "counter",
        expected: { kind: "no-stream" },
        events: payloads.map((payload, i) => ({
          eventId: `${id}-e${i}`,
          eventType: i === 0 ? "counter.created" : "counter.incremented",
          eventRevision: 1,
          payload,
          occurredAt: at,
        })),
        metadata: { correlationId: "seed" },
      });
    }

    it("folds from the snapshot to the same state as a full fold", async () => {
      await decide(store, snapCounter, "c1", createCounter);
      for (let i = 1; i <= 8; i++) await decide(store, snapCounter, "c1", incrementCounter(i));
      expect(await store.readSnapshot("c1", "counter")).toMatchObject({ streamVersion: 9 });

      const atSnapshot = await capture(snapCounter, "c1");
      expect(atSnapshot.length).toBe(0);
      expect(atSnapshot.state).toEqual(await fullFold("c1"));

      await decide(store, snapCounter, "c1", incrementCounter(1));
      const afterOne = await capture(snapCounter, "c1");
      expect(afterOne.length).toBe(1);
      expect(afterOne.state).toEqual(await fullFold("c1"));
    });

    it("ignores a snapshot written under another version", async () => {
      await seedFour("c1");
      await store.transaction((tx) =>
        tx.writeSnapshot({ streamId: "c1", aggregateType: "counter", snapshotVersion: 99, streamVersion: 4, state: { count: 1000 } }),
      );
      expect(await capture(snapCounter, "c1")).toEqual({ state: { count: 3 }, length: 4 });
    });

    it("ignores a snapshot that fails the schema", async () => {
      await seedFour("c1");
      await store.transaction((tx) =>
        tx.writeSnapshot({ streamId: "c1", aggregateType: "counter", snapshotVersion: 1, streamVersion: 4, state: { count: "x" } }),
      );
      expect(await capture(snapCounter, "c1")).toEqual({ state: { count: 3 }, length: 4 });
    });

    it("writes once `every` events have accumulated since the last snapshot", async () => {
      await decide(store, snapCounter, "c1", createCounter);
      await decide(store, snapCounter, "c1", incrementCounter(1));
      expect(await store.readSnapshot("c1", "counter")).toBeUndefined();

      await decide(store, snapCounter, "c1", incrementCounter(1));
      expect(await store.readSnapshot("c1", "counter")).toEqual({
        streamId: "c1",
        aggregateType: "counter",
        snapshotVersion: 1,
        streamVersion: 3,
        state: { count: 2 },
      });

      await decide(store, snapCounter, "c1", incrementCounter(1));
      await decide(store, snapCounter, "c1", incrementCounter(1));
      expect(await store.readSnapshot("c1", "counter")).toMatchObject({ streamVersion: 3 });

      await decide(store, snapCounter, "c1", incrementCounter(1));
      expect(await store.readSnapshot("c1", "counter")).toMatchObject({ streamVersion: 6, state: { count: 5 } });

      await decide(store, snapCounter, "c1", () => ({
        emit: Array.from({ length: 4 }, () => ({ eventType: "counter.incremented" as const, payload: { by: 1 } })),
        result: null,
      }));
      expect(await store.readSnapshot("c1", "counter")).toMatchObject({ streamVersion: 10, state: { count: 9 } });
    });

    it("still elides a no-op proposal on top of a snapshot", async () => {
      const counter = makeCounter({ elideNoOps: true, every: 3 });
      await decide(store, counter, "c1", createCounter);
      await decide(store, counter, "c1", incrementCounter(1));
      await decide(store, counter, "c1", incrementCounter(1));
      const snapshot = await store.readSnapshot("c1", "counter");
      expect(snapshot).toMatchObject({ streamVersion: 3 });
      const position = await store.currentPosition();

      expect(await decide(store, counter, "c1", incrementCounter(0))).toEqual({ appended: false, reason: "no-op" });
      expect(await store.currentPosition()).toBe(position);
      expect(await store.readSnapshot("c1", "counter")).toEqual(snapshot);
    });

    it("hands the full history to an aggregate without snapshot and writes none", async () => {
      await decide(store, plainCounter, "c1", createCounter);
      for (let i = 1; i <= 9; i++) await decide(store, plainCounter, "c1", incrementCounter(1));
      expect((await capture(plainCounter, "c1")).length).toBe(10);
      expect(await store.readSnapshot("c1", "counter")).toBeUndefined();
    });

    it("20 concurrent decides keep the stream gap-free and the snapshot coherent", async () => {
      const counter = makeCounter({ every: 5 });
      await decide(store, counter, "c1", createCounter);
      await decide(store, counter, "c1", incrementCounter(1));
      await decide(store, counter, "c1", incrementCounter(1));

      await Promise.all(Array.from({ length: 20 }, () => decide(store, counter, "c1", incrementCounter(1))));

      const rows = await store.readStream("c1");
      expect(rows.map((row) => row.streamVersion)).toEqual(Array.from({ length: 23 }, (_, i) => i + 1));
      const snapshot = await store.readSnapshot("c1", "counter");
      expect(snapshot?.streamVersion).toBe(20);
      expect(snapshot?.state).toEqual(await fullFold("c1", 20));

      const seen = await capture(counter, "c1");
      expect(seen.length).toBe(3);
      expect(seen.state).toEqual(await fullFold("c1"));
    });

    it("migrate() creates graven_snapshots on a database that lacks it", async () => {
      await decide(store, snapCounter, "c1", createCounter);
      await decide(store, snapCounter, "c1", incrementCounter(1));
      await db.schema.dropTable("graven_snapshots").execute();

      await store.migrate();

      expect(await store.readStream("c1")).toHaveLength(2);
      await decide(store, snapCounter, "c1", incrementCounter(1));
      expect(await store.readSnapshot("c1", "counter")).toBeDefined();
    });

    it("a failing snapshot write is rolled back and warned about, and the decide still commits", async () => {
      const rejecting = createSqlEventStore({ db, tables: { snapshots: "graven_snapshots_reject" } });
      const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
      try {
        await rejecting.migrate();
        await sql`alter table graven_snapshots_reject add constraint graven_snapshots_reject_never check (stream_version < 0)`.execute(db);
        await decide(rejecting, snapCounter, "c1", createCounter);
        await decide(rejecting, snapCounter, "c1", incrementCounter(1));
        expect(await decide(rejecting, snapCounter, "c1", incrementCounter(1))).toMatchObject({ appended: true, version: 3 });

        expect(await rejecting.readStream("c1")).toHaveLength(3);
        expect(await rejecting.readSnapshot("c1", "counter")).toBeUndefined();
        expect(warn).toHaveBeenCalledTimes(1);
        expect(warn.mock.calls[0]?.[0]).toBe("graven: snapshot write failed for stream c1");
      } finally {
        warn.mockRestore();
        await db.schema.dropTable("graven_snapshots_reject").ifExists().execute();
      }
    });
  });
});

afterAll(async () => {
  await pgDb.destroy();
  await mysqlDb.destroy();
});
