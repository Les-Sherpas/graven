import { z } from "zod";
import { decide, defineAggregate, defineEvent, defineProjection, fold } from "@spare-cycles/graven";
import { createSqlEventStore, type GravenDatabase, type SqlEventStore } from "@spare-cycles/graven-sql";
import { Kysely, MysqlDialect, PostgresDialect, type LogEvent } from "kysely";
import mysql2 from "mysql2";
import pg from "pg";

const POSTGRES_URL = process.env.GRAVEN_POSTGRES_URL ?? "postgres://graven:graven@localhost:55433/graven";
const MYSQL_URL = process.env.GRAVEN_MYSQL_URL ?? "mysql://root:graven@localhost:53306/graven";
const POOL_SIZE = 25; // > CONCURRENCY so pool queueing never shows up as DB latency
const CONCURRENCY = 20; // N for both concurrent cases
const SEED_BATCH = 1000;
const SEQUENTIAL_WARMUP = 10;
const SEQUENTIAL_CASES: readonly { readonly length: number; readonly iterations: number }[] = [
  { length: 10, iterations: 200 },
  { length: 1000, iterations: 200 },
  { length: 10000, iterations: 50 },
];
const CONCURRENT_WARMUP_ROUNDS = 2;
const CONCURRENT_ROUNDS = 20; // 20 rounds × 20 decides = 400 samples
const CONCURRENT_STREAM_LENGTH = 10;

type BenchDatabase = GravenDatabase & { bench_account_balances: { id: string; balance: number } };
type Store = SqlEventStore<BenchDatabase>;

// Kysely logs every statement sent through a connection, transaction control included.
let statements = 0;
let trace: string[] | null = null;
const log = (event: LogEvent): void => {
  statements++;
  trace?.push(event.query.sql);
};

const opened = defineEvent({
  eventType: "account.opened",
  latestRevision: 1,
  latest: z.object({ owner: z.string() }),
});
const deposited = defineEvent({
  eventType: "account.deposited",
  latestRevision: 1,
  latest: z.object({ amount: z.number().positive() }),
});
const withdrawn = defineEvent({
  eventType: "account.withdrawn",
  latestRevision: 1,
  latest: z.object({ amount: z.number().positive() }),
});

type Account = { readonly owner: string; readonly balance: number } | null;

const account = defineAggregate({
  type: "account",
  events: [opened, deposited, withdrawn],
  initialState: null,
  snapshot: { version: 1, every: 100, schema: z.object({ owner: z.string(), balance: z.number() }).nullable() },
  evolve: (state, event): Account => {
    switch (event.eventType) {
      case "account.opened":
        return { owner: event.payload.owner, balance: 0 };
      case "account.deposited":
        return state && { ...state, balance: state.balance + event.payload.amount };
      case "account.withdrawn":
        return state && { ...state, balance: state.balance - event.payload.amount };
    }
  },
});

type Target = {
  readonly name: "postgres" | "mariadb";
  readonly db: Kysely<BenchDatabase>;
  upsertBalance(writer: Kysely<BenchDatabase>, id: string, balance: number): Promise<void>;
};

const targets: readonly Target[] = [
  {
    name: "postgres",
    db: new Kysely<BenchDatabase>({
      dialect: new PostgresDialect({ pool: new pg.Pool({ connectionString: POSTGRES_URL, max: POOL_SIZE }) }),
      log,
    }),
    upsertBalance: async (writer, id, balance) => {
      await writer
        .insertInto("bench_account_balances")
        .values({ id, balance })
        .onConflict((oc) => oc.column("id").doUpdateSet({ balance }))
        .execute();
    },
  },
  {
    name: "mariadb",
    db: new Kysely<BenchDatabase>({
      dialect: new MysqlDialect({ pool: mysql2.createPool({ uri: MYSQL_URL, connectionLimit: POOL_SIZE }) }),
      log,
    }),
    upsertBalance: async (writer, id, balance) => {
      await writer.insertInto("bench_account_balances").values({ id, balance }).onDuplicateKeyUpdate({ balance }).execute();
    },
  },
];

const deposit = (store: Store, streamId: string) =>
  decide(store, account, streamId, () => ({
    emit: [{ eventType: "account.deposited", payload: { amount: 1 } }],
    result: null,
  }));

async function seed(store: Store, streamId: string, length: number): Promise<void> {
  let appended = 0;
  while (appended < length) {
    const count = Math.min(SEED_BATCH, length - appended);
    const events = Array.from({ length: count }, (_, i) => {
      const first = appended + i === 0;
      return {
        eventId: crypto.randomUUID(),
        eventType: first ? "account.opened" : "account.deposited",
        eventRevision: 1,
        payload: first ? { owner: "bench" } : { amount: 1 },
        occurredAt: new Date(),
      };
    });
    await store.append({
      streamId,
      aggregateType: account.type,
      expected: appended === 0 ? { kind: "no-stream" } : { kind: "exact", version: appended },
      events,
      metadata: { correlationId: "seed" },
    });
    appended += count;
  }
  // Measured decides then start from a snapshot, as a long-lived stream would.
  await store.transaction(async (tx) => {
    const state = fold(account, (await tx.readStream(streamId)).map((row) => account.events.parseStored(row)));
    await tx.writeSnapshot({ streamId, aggregateType: account.type, snapshotVersion: 1, streamVersion: length, state });
  });
}

/** Trims the streams back to `length` events so every measured decide sees the same stream. */
async function reset(db: Kysely<BenchDatabase>, streamIds: readonly string[], length: number): Promise<void> {
  await db.deleteFrom("graven_events").where("stream_id", "in", streamIds).where("stream_version", ">", length).execute();
  await db.updateTable("graven_streams").set({ version: length }).where("stream_id", "in", streamIds).execute();
  // A snapshot ahead of the trimmed stream would make every decide fail.
  await db.deleteFrom("graven_snapshots").where("stream_id", "in", streamIds).where("stream_version", ">", length).execute();
}

function percentile(sorted: readonly number[], q: number): number {
  return sorted[Math.ceil(q * sorted.length) - 1] ?? Number.NaN;
}

type Row = {
  readonly db: string;
  readonly kind: "sequential" | "contention" | "throughput";
  readonly events: number;
  readonly projections: number;
  readonly concurrency: number;
  readonly latencies: readonly number[];
  readonly decides: number;
  readonly statements: number;
  readonly wallMs: number;
  readonly failed: number;
  readonly firstError: string | null;
};

async function runSequential(
  target: Target,
  store: Store,
  seeder: Store,
  projections: number,
  length: number,
  iterations: number,
): Promise<Row> {
  const id = `seq-${length}-p${projections}-0`;
  await seed(seeder, id, length);
  for (let i = 0; i < SEQUENTIAL_WARMUP; i++) {
    await deposit(store, id);
    await reset(target.db, [id], length);
  }
  const latencies: number[] = [];
  let stmts = 0;
  for (let i = 0; i < iterations; i++) {
    const before = statements;
    const t0 = performance.now();
    await deposit(store, id);
    latencies.push(performance.now() - t0);
    stmts += statements - before;
    await reset(target.db, [id], length);
  }
  return {
    db: target.name,
    kind: "sequential",
    events: length,
    projections,
    concurrency: 1,
    latencies,
    decides: iterations,
    statements: stmts,
    wallMs: latencies.reduce((a, b) => a + b, 0),
    failed: 0,
    firstError: null,
  };
}

async function runConcurrent(
  target: Target,
  store: Store,
  seeder: Store,
  kind: "contention" | "throughput",
  projections: number,
): Promise<Row> {
  const prefix = kind === "contention" ? "cont" : "tput";
  const distinct = Array.from(
    { length: kind === "contention" ? 1 : CONCURRENCY },
    (_, i) => `${prefix}-${CONCURRENT_STREAM_LENGTH}-p${projections}-${i}`,
  );
  const streamIds = Array.from({ length: CONCURRENCY }, (_, i) => distinct[i % distinct.length] ?? "");
  for (const id of distinct) await seed(seeder, id, CONCURRENT_STREAM_LENGTH);

  const latencies: number[] = [];
  let stmts = 0;
  let wallMs = 0;
  let decides = 0;
  let failed = 0;
  let firstError: string | null = null;
  for (let round = 0; round < CONCURRENT_WARMUP_ROUNDS + CONCURRENT_ROUNDS; round++) {
    const measured = round >= CONCURRENT_WARMUP_ROUNDS;
    const before = statements;
    const roundStart = performance.now();
    const outcomes = await Promise.allSettled(
      streamIds.map(async (id) => {
        const t0 = performance.now();
        await deposit(store, id);
        return performance.now() - t0;
      }),
    );
    if (measured) {
      wallMs += performance.now() - roundStart;
      stmts += statements - before;
      decides += outcomes.length;
      for (const outcome of outcomes) {
        if (outcome.status === "fulfilled") {
          latencies.push(outcome.value);
        } else {
          failed++;
          firstError ??= outcome.reason instanceof Error ? `${outcome.reason.name}: ${outcome.reason.message}` : String(outcome.reason);
        }
      }
    }
    await reset(target.db, distinct, CONCURRENT_STREAM_LENGTH);
  }
  return {
    db: target.name,
    kind,
    events: CONCURRENT_STREAM_LENGTH,
    projections,
    concurrency: CONCURRENCY,
    latencies,
    decides,
    statements: stmts,
    wallMs,
    failed,
    firstError,
  };
}

async function traceDecide(run: () => Promise<unknown>): Promise<readonly string[]> {
  trace = [];
  try {
    await run();
    return trace;
  } finally {
    trace = null;
  }
}

const rows: Row[] = [];
const traces: { readonly db: string; readonly label: string; readonly lines: readonly string[] }[] = [];

for (const target of targets) {
  const { db } = target;
  await createSqlEventStore({ db }).migrate();
  await db.schema
    .createTable("bench_account_balances")
    .ifNotExists()
    .addColumn("id", "varchar(255)", (c) => c.primaryKey())
    .addColumn("balance", "bigint", (c) => c.notNull())
    .execute();
  for (const table of ["graven_events", "graven_streams", "graven_checkpoints", "graven_locks", "graven_snapshots", "bench_account_balances"] as const) {
    await db.deleteFrom(table).execute();
  }
  await db.updateTable("graven_positions").set({ position: 0 }).where("id", "=", 1).execute();

  const balances = defineProjection({
    name: "account_balances",
    aggregate: account,
    apply: async ({ streamId, state, writer }) => {
      if (!state) return;
      await target.upsertBalance(writer, streamId, state.balance);
    },
    wipe: async (writer: Kysely<BenchDatabase>) => {
      await writer.deleteFrom("bench_account_balances").execute();
    },
  });
  const onProjectionError = (error: unknown): void => {
    throw error;
  };
  const stores: readonly Store[] = [
    createSqlEventStore({ db, projections: [], onProjectionError }),
    createSqlEventStore({ db, projections: [balances], onProjectionError }),
  ];
  const [store0, store1] = stores;
  if (!store0 || !store1) throw new Error("unreachable");

  for (const { length, iterations } of SEQUENTIAL_CASES) {
    for (const [projections, store] of stores.entries()) {
      rows.push(await runSequential(target, store, store0, projections, length, iterations));
    }
  }
  for (const kind of ["contention", "throughput"] as const) {
    for (const [projections, store] of stores.entries()) {
      rows.push(await runConcurrent(target, store, store0, kind, projections));
    }
  }

  traces.push({ db: target.name, label: "warm", lines: await traceDecide(() => deposit(store1, "seq-10-p1-0")) });
  await db.deleteFrom("graven_locks").execute();
  traces.push({
    db: target.name,
    label: "cold",
    lines: await traceDecide(() =>
      decide(store1, account, "trace-cold", () => ({
        emit: [{ eventType: "account.opened", payload: { owner: "bench" } }],
        result: null,
      })),
    ),
  });
}

for (const target of targets) await target.db.destroy();

const header = ["db", "case", "events", "proj", "conc", "iters", "p50 ms", "p95 ms", "stmts/decide", "decides/s", "failed"];
const table = rows.map((row) => {
  const sorted = [...row.latencies].sort((a, b) => a - b);
  const stmtsPerDecide = row.statements / row.decides;
  return [
    row.db,
    row.kind,
    String(row.events),
    String(row.projections),
    String(row.concurrency),
    String(sorted.length),
    percentile(sorted, 0.5).toFixed(2),
    percentile(sorted, 0.95).toFixed(2),
    Number.isInteger(stmtsPerDecide) ? String(stmtsPerDecide) : stmtsPerDecide.toFixed(2),
    (sorted.length / (row.wallMs / 1000)).toFixed(0),
    String(row.failed),
  ];
});
const widths = header.map((h, i) => Math.max(h.length, ...table.map((cells) => (cells[i] ?? "").length)));
const line = (cells: readonly string[]) =>
  cells.map((cell, i) => (i < 2 ? cell.padEnd(widths[i] ?? 0) : cell.padStart(widths[i] ?? 0))).join(" | ");

console.log("graven decide benchmark");
console.log(
  `sequential: ${SEQUENTIAL_WARMUP} warmup, ${SEQUENTIAL_CASES.map((c) => `${c.iterations} measured at ${c.length} events`).join(", ")}`,
);
console.log(
  `concurrent: ${CONCURRENCY} decides per round, ${CONCURRENT_WARMUP_ROUNDS} warmup + ${CONCURRENT_ROUNDS} measured rounds, ${CONCURRENT_STREAM_LENGTH}-event streams`,
);
console.log("stmts/decide counts every statement sent, begin and commit included");
console.log("");
console.log(line(header));
console.log(widths.map((w) => "-".repeat(w)).join("-|-"));
for (const cells of table) console.log(line(cells));
for (const row of rows) {
  if (row.firstError !== null) {
    console.log(`${row.db} ${row.kind} proj ${row.projections}: first error: ${row.firstError}`);
  }
}

console.log("");
console.log("statement trace");
for (const { db, label, lines } of traces) {
  console.log("");
  console.log(`${db} ${label} (${lines.length} statements)`);
  lines.forEach((sqlText, i) => {
    const oneLine = sqlText.replace(/\s+/g, " ").trim();
    console.log(`${String(i + 1).padStart(2)}. ${oneLine.length > 100 ? `${oneLine.slice(0, 100)}…` : oneLine}`);
  });
}
