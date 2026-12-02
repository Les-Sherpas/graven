import {
  DuplicateEventIdError,
  StreamVersionConflictError,
} from "@spare-cycles/graven";
import type {
  AppendRequest,
  AppendResult,
  EventStore,
  EventStoreTransaction,
  GlobalReadOptions,
  Projection,
  ProjectionErrorHandler,
  StoredEvent,
  StreamSnapshot,
} from "@spare-cycles/graven";
import { assertExpectedVersion, buildStoredEvents, defaultProjectionErrorHandler } from "@spare-cycles/graven";
import dbErrors from "db-errors";
import { sql, type Kysely, type Transaction } from "kysely";
import { z } from "zod";
import { dbInteger, flavorOf, snapshotRow, type Flavor } from "./dialect.js";
import { execute, selectRows } from "./execute.js";
import { migrateSchema } from "./migrate.js";
import { createQueryBuilder, namesFor, POSITIONS_ROW_ID, streamVersionConstraint, type GravenDatabase } from "./schema.js";
import { resolveTableNames, type TableNames } from "./tables.js";

export type SqlEventStore<DB> = EventStore<Kysely<DB>> & {
  migrate(): Promise<void>;
};

export type CreateSqlEventStoreOptions<DB> = {
  /** A `Kysely` over `PostgresDialect` or `MysqlDialect`, or a caller's `Transaction` to join. */
  readonly db: Kysely<DB> | Transaction<DB>;
  readonly tables?: Partial<TableNames>;
  readonly clock?: () => Date;
  readonly projections?: readonly Projection<Kysely<DB>>[];
  readonly onProjectionError?: ProjectionErrorHandler;
};

type LockMode = "shared" | "exclusive";

type Shared<DB> = {
  readonly tables: TableNames;
  readonly flavor: Flavor;
  readonly clock: () => Date;
  readonly builder: Kysely<GravenDatabase>;
  readonly projections: readonly Projection<Kysely<DB>>[];
  readonly onProjectionError: ProjectionErrorHandler;
};

const TRANSACTION_RETRY_ATTEMPTS = 3;
const TRANSACTION_RETRY_DELAY_MS = 10;

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** MySQL `ER_LOCK_DEADLOCK`/`ER_LOCK_WAIT_TIMEOUT`; Postgres `deadlock_detected`/`serialization_failure`.
 * Both drivers abort the whole transaction on either, so the caller must retry `fn` in full, not
 * just the statement that surfaced it — e.g. two never-locked `graven_checkpoints` rows racing
 * `insertIfAbsent` gap-lock each other's insert under MariaDB REPEATABLE READ. */
function isTransientTransactionError(error: unknown): boolean {
  if (!(error instanceof Error)) return false;
  const code = "code" in error ? error.code : undefined;
  const errno = "errno" in error ? error.errno : undefined;
  return (
    (typeof code === "string" && (code === "40P01" || code === "40001")) ||
    (typeof errno === "number" && (errno === 1213 || errno === 1205))
  );
}

abstract class SqlReader<DB> {
  readonly writer: Kysely<DB>;
  readonly projections: readonly Projection<Kysely<DB>>[];
  readonly onProjectionError: ProjectionErrorHandler;

  protected readonly db: Kysely<DB>;
  protected readonly shared: Shared<DB>;

  constructor(db: Kysely<DB>, shared: Shared<DB>) {
    this.db = db;
    this.shared = shared;
    this.writer = db;
    this.projections = shared.projections;
    this.onProjectionError = shared.onProjectionError;
  }

  protected selectEvents() {
    const { jsonTextType, timestampSelectType } = this.shared.flavor;
    return this.shared.builder
      .selectFrom("graven_events")
      .select((eb) => [
        "global_position",
        "stream_id",
        "stream_version",
        "aggregate_type",
        "event_id",
        "event_type",
        "event_revision",
        eb.cast<string>(eb.ref("payload"), jsonTextType).as("payload"),
        eb.cast<string>(eb.ref("metadata"), jsonTextType).as("metadata"),
        eb.cast<Date | string>(eb.ref("occurred_at"), timestampSelectType).as("occurred_at"),
        eb.cast<Date | string>(eb.ref("recorded_at"), timestampSelectType).as("recorded_at"),
      ]);
  }

  async readStream(streamId: string): Promise<readonly StoredEvent[]> {
    const query = this.selectEvents().where("stream_id", "=", streamId);
    return selectRows(this.db, "graven_events", query.orderBy("stream_version"), this.shared.flavor.storedEventRow);
  }

  async readStreamAfter(streamId: string, afterVersion: number): Promise<readonly StoredEvent[]> {
    const query = this.selectEvents().where("stream_id", "=", streamId).where("stream_version", ">", afterVersion);
    return selectRows(this.db, "graven_events", query.orderBy("stream_version"), this.shared.flavor.storedEventRow);
  }

  async readSnapshot(streamId: string, aggregateType: string): Promise<StreamSnapshot | undefined> {
    const { jsonTextType } = this.shared.flavor;
    const rows = await selectRows(
      this.db,
      "graven_snapshots",
      this.shared.builder
        .selectFrom("graven_snapshots")
        .select((eb) => ["snapshot_version", "stream_version", eb.cast<string>(eb.ref("state"), jsonTextType).as("state")])
        .where("stream_id", "=", streamId)
        .where("aggregate_type", "=", aggregateType),
      snapshotRow,
    );
    const row = rows[0];
    if (row === undefined) return undefined;
    return { streamId, aggregateType, snapshotVersion: row.snapshot_version, streamVersion: row.stream_version, state: row.state };
  }

  async readGlobal(options: GlobalReadOptions): Promise<readonly StoredEvent[]> {
    let query = this.selectEvents().where("global_position", ">", options.fromPosition);
    if (options.aggregateType !== undefined) query = query.where("aggregate_type", "=", options.aggregateType);
    return selectRows(this.db, "graven_events", query.orderBy("global_position").limit(options.limit), this.shared.flavor.storedEventRow);
  }

  async readStreamIds(aggregateType: string): Promise<readonly string[]> {
    const rows = await selectRows(
      this.db,
      "graven_events",
      this.shared.builder.selectFrom("graven_events").select("stream_id").distinct().where("aggregate_type", "=", aggregateType),
      z.object({ stream_id: z.string() }),
    );
    return rows.map((row) => row.stream_id);
  }

  async currentPosition(): Promise<number> {
    const rows = await selectRows(
      this.db,
      "graven_positions",
      this.shared.builder.selectFrom("graven_positions").select("position").where("id", "=", POSITIONS_ROW_ID),
      z.object({ position: dbInteger }),
    );
    return rows[0]?.position ?? 0;
  }

  async readCheckpoint(projectorName: string): Promise<number> {
    const rows = await selectRows(
      this.db,
      "graven_checkpoints",
      this.shared.builder.selectFrom("graven_checkpoints").select("position").where("projector", "=", projectorName),
      z.object({ position: dbInteger }),
    );
    return rows[0]?.position ?? 0;
  }
}

class SqlStore<DB> extends SqlReader<DB> implements SqlEventStore<DB> {
  async append(request: AppendRequest): Promise<AppendResult> {
    return this.transaction((tx) => tx.append(request));
  }

  async writeCheckpoint(projectorName: string, position: number): Promise<void> {
    return this.transaction((tx) => tx.writeCheckpoint(projectorName, position));
  }

  async transaction<T>(fn: (tx: EventStoreTransaction<Kysely<DB>>) => Promise<T>): Promise<T> {
    if (this.db.isTransaction) return fn(new SqlTransaction(this.db, this.shared));
    for (let attempt = 1; ; attempt++) {
      try {
        return await this.db.transaction().execute((trx) => fn(new SqlTransaction(trx, this.shared)));
      } catch (error) {
        if (!isTransientTransactionError(error) || attempt >= TRANSACTION_RETRY_ATTEMPTS) throw error;
        await sleep(TRANSACTION_RETRY_DELAY_MS * attempt);
      }
    }
  }

  async migrate(): Promise<void> {
    await migrateSchema({ db: this.db, builder: this.shared.builder, flavor: this.shared.flavor, tables: this.shared.tables });
  }
}

class SqlTransaction<DB> extends SqlReader<DB> implements EventStoreTransaction<Kysely<DB>> {
  private readonly lockedStreamVersions = new Map<string, number>();
  private savepointCounter = 0;

  /**
   * Row-locks first, inserts only on a miss. On InnoDB an `insert ignore` against an existing
   * row takes a shared lock, and a `for update` after it then asks for an upgrade — under
   * concurrent writers to one stream that deadlocks (18/20 failed at 20-way contention).
   */
  private async lockOrCreate<R>(select: () => Promise<readonly R[]>, create: () => Promise<unknown>): Promise<readonly R[]> {
    const rows = await select();
    if (rows.length > 0) return rows;
    await create();
    return select();
  }

  async lockStream(streamId: string): Promise<void> {
    if (this.lockedStreamVersions.has(streamId)) return;

    const select = () =>
      selectRows(
        this.db,
        "graven_streams",
        this.shared.builder.selectFrom("graven_streams").select("version").where("stream_id", "=", streamId).forUpdate(),
        z.object({ version: dbInteger }),
      );
    const create = () =>
      execute(
        this.db,
        this.shared.flavor.insertIfAbsent(
          this.shared.builder.insertInto("graven_streams").values({
            stream_id: streamId,
            version: 0,
            updated_at: this.shared.flavor.writeTimestamp(this.shared.clock()),
          }),
          "stream_id",
        ),
      );

    const rows = await this.lockOrCreate(select, create);
    this.lockedStreamVersions.set(streamId, rows[0]?.version ?? 0);
  }

  /** Same order as `lockOrCreate`: lock first, insert only the missing rows, then lock again. */
  private async lockProjections(projectionNames: readonly string[], mode: LockMode): Promise<void> {
    const keys = [...new Set(projectionNames)].map((name) => `graven:projection:${name}`);
    if (keys.length === 0) return;
    // Ordered by key in one statement, so every decide and rebuild locks the same rows in the
    // same (collation) order.
    const select = () => {
      const query = this.shared.builder.selectFrom("graven_locks").select("lock_key").where("lock_key", "in", keys).orderBy("lock_key");
      return selectRows(
        this.db,
        "graven_locks",
        mode === "exclusive" ? query.forUpdate() : query.modifyEnd(this.shared.flavor.shareLock),
        z.object({ lock_key: z.string() }),
      );
    };

    const rows = await select();
    if (rows.length === keys.length) return;
    const present = new Set(rows.map((row) => row.lock_key));
    await execute(
      this.db,
      this.shared.flavor.insertIfAbsent(
        this.shared.builder.insertInto("graven_locks").values(keys.filter((key) => !present.has(key)).map((lock_key) => ({ lock_key }))),
        "lock_key",
      ),
    );
    await select();
  }

  async lockProjectionsShared(projectionNames: readonly string[]): Promise<void> {
    await this.lockProjections(projectionNames, "shared");
  }

  async lockProjectionsExclusive(projectionNames: readonly string[]): Promise<void> {
    await this.lockProjections(projectionNames, "exclusive");
  }

  async lockCheckpoint(projectorName: string): Promise<number> {
    const select = () =>
      selectRows(
        this.db,
        "graven_checkpoints",
        this.shared.builder.selectFrom("graven_checkpoints").select("position").where("projector", "=", projectorName).forUpdate(),
        z.object({ position: dbInteger }),
      );
    const create = () =>
      execute(
        this.db,
        this.shared.flavor.insertIfAbsent(
          this.shared.builder
            .insertInto("graven_checkpoints")
            .values({ projector: projectorName, position: 0, updated_at: this.shared.flavor.writeTimestamp(this.shared.clock()) }),
          "projector",
        ),
      );

    const rows = await this.lockOrCreate(select, create);
    return rows[0]?.position ?? 0;
  }

  private async insertEvents(request: AppendRequest, stored: readonly StoredEvent[], currentVersion: number, newVersion: number): Promise<void> {
    const { writeTimestamp } = this.shared.flavor;
    const rows = stored.map((row) => ({
      global_position: row.globalPosition,
      stream_id: row.streamId,
      stream_version: row.streamVersion,
      aggregate_type: row.aggregateType,
      event_id: row.eventId,
      event_type: row.event.eventType,
      event_revision: row.eventRevision,
      payload: JSON.stringify(row.event.payload),
      metadata: JSON.stringify(row.metadata),
      occurred_at: writeTimestamp(row.event.occurredAt),
      recorded_at: writeTimestamp(row.recordedAt),
    }));
    const statements = this.shared.flavor.appendStatements(this.shared.builder, rows, {
      streamId: request.streamId,
      version: newVersion,
      updatedAt: writeTimestamp(this.shared.clock()),
    });
    try {
      for (const statement of statements) await execute(this.db, statement);
    } catch (error) {
      this.translateInsertError(error, request, currentVersion);
    }
  }

  private translateInsertError(error: unknown, request: AppendRequest, currentVersion: number): never {
    const wrapped = error instanceof Error ? dbErrors.wrapError(error) : error;
    if (wrapped instanceof dbErrors.UniqueViolationError) {
      // MySQL 8 prefixes the key with its table (`graven_events.graven_events_…`); MariaDB does not.
      if (wrapped.constraint.endsWith(streamVersionConstraint(this.shared.tables))) {
        throw new StreamVersionConflictError(request.streamId, currentVersion);
      }
      throw new DuplicateEventIdError(request.streamId, request.events[0]?.eventId ?? "unknown");
    }
    throw error;
  }

  async append(request: AppendRequest): Promise<AppendResult> {
    await this.lockStream(request.streamId);
    const currentVersion = this.lockedStreamVersions.get(request.streamId) ?? 0;

    assertExpectedVersion(request, currentVersion);

    if (request.events.length === 0) {
      return { newVersion: currentVersion, stored: [] };
    }

    const basePosition = await this.shared.flavor.allocatePositions(this.db, this.shared.builder, request.events.length);
    const stored = buildStoredEvents(request, basePosition, currentVersion, this.shared.clock());

    const newVersion = currentVersion + request.events.length;
    await this.insertEvents(request, stored, currentVersion, newVersion);
    this.lockedStreamVersions.set(request.streamId, newVersion);

    return { newVersion, stored };
  }

  async writeCheckpoint(projectorName: string, position: number): Promise<void> {
    const updatedAt = this.shared.flavor.writeTimestamp(this.shared.clock());
    const insert = this.shared.builder.insertInto("graven_checkpoints").values({ projector: projectorName, position, updated_at: updatedAt });
    await execute(this.db, this.shared.flavor.upsertCheckpoint(insert, { position, updated_at: updatedAt }));
  }

  /** Own savepoint rather than `this.savepoint`: a transient error must reach the retry loop as
   * itself, not as the failure of a `rollback to savepoint` on an aborted transaction. */
  async writeSnapshot(snapshot: StreamSnapshot): Promise<void> {
    const set = {
      aggregate_type: snapshot.aggregateType,
      snapshot_version: snapshot.snapshotVersion,
      stream_version: snapshot.streamVersion,
      state: JSON.stringify(snapshot.state),
      created_at: this.shared.flavor.writeTimestamp(this.shared.clock()),
    };
    const upsert = this.shared.flavor.upsertSnapshot(
      this.shared.builder.insertInto("graven_snapshots").values({ stream_id: snapshot.streamId, ...set }),
      set,
    );
    const name = sql.id(`graven_sp_${++this.savepointCounter}`);
    await sql`savepoint ${name}`.execute(this.db);
    try {
      await execute(this.db, upsert);
    } catch (error) {
      if (isTransientTransactionError(error)) throw error;
      await sql`rollback to savepoint ${name}`.execute(this.db);
      console.warn(`graven: snapshot write failed for stream ${snapshot.streamId}`, error);
    }
  }

  async transaction<T>(fn: (tx: EventStoreTransaction<Kysely<DB>>) => Promise<T>): Promise<T> {
    return fn(this);
  }

  async savepoint<T>(fn: () => Promise<T>): Promise<T> {
    const name = sql.id(`graven_sp_${++this.savepointCounter}`);
    // The version cache must roll back with the rows, or the next append trusts a version
    // the database no longer has.
    const versions = new Map(this.lockedStreamVersions);
    await sql`savepoint ${name}`.execute(this.db);
    try {
      return await fn();
    } catch (error) {
      await sql`rollback to savepoint ${name}`.execute(this.db);
      this.lockedStreamVersions.clear();
      for (const [streamId, version] of versions) this.lockedStreamVersions.set(streamId, version);
      throw error;
    }
  }
}

export function createSqlEventStore<DB>(options: CreateSqlEventStoreOptions<DB>): SqlEventStore<DB> {
  const db = options.db;
  const tables = resolveTableNames(options.tables);
  const flavor = flavorOf(db);
  const shared: Shared<DB> = {
    tables,
    flavor,
    clock: options.clock ?? (() => new Date()),
    builder: createQueryBuilder(flavor.compiler, namesFor(tables)),
    projections: options.projections ?? [],
    onProjectionError: options.onProjectionError ?? defaultProjectionErrorHandler,
  };

  return new SqlStore(db, shared);
}
