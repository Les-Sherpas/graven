import type { SealedStateWithEvents } from "./aggregate.js";
import type { AppendRequest, AppendResult, StoredEvent, StreamSnapshot } from "./types.js";

export type GlobalReadOptions = {
  readonly fromPosition: number; // exclusive: rows with global_position > fromPosition
  readonly limit: number;
  readonly aggregateType?: string | undefined;
};

/**
 * Contract: `readGlobal` returns a gap-free prefix in commit order. Every position
 * `<= currentPosition()` at the time of the call is either returned (within `limit`)
 * or already below `fromPosition`. This is what lets a catch-up projector advance its
 * checkpoint to the last position it read with no gap detection.
 */

/** A projection as a store holds it: aggregate types erased, only the writer kept. */
export interface Projection<W> {
  readonly name: string;
  readonly aggregate: { readonly type: string };
  readonly wipe: ((writer: W) => Promise<void>) | undefined;
  /** decide: apply the fold decide sealed. */
  project(input: {
    readonly streamId: string;
    readonly version: number;
    readonly sealed: SealedStateWithEvents;
    readonly writer: W;
  }): Promise<void>;
  /** rebuild: fold `rows` with the projection's own aggregate and apply; false when `rows` is empty. */
  replay(input: {
    readonly streamId: string;
    readonly rows: readonly StoredEvent[];
    readonly writer: W;
  }): Promise<boolean>;
}

export type ProjectionErrorHandler = (
  error: unknown,
  context: { readonly projection: string; readonly streamId: string },
) => void;

export interface EventStore<W = void> {
  readonly writer: W;
  /** Outside a transaction, runs in one of its own. */
  append(request: AppendRequest): Promise<AppendResult>;
  readStream(streamId: string): Promise<readonly StoredEvent[]>;
  readStreamAfter(streamId: string, afterVersion: number): Promise<readonly StoredEvent[]>; // rows with stream_version > afterVersion, in version order
  readSnapshot(streamId: string, aggregateType: string): Promise<StreamSnapshot | undefined>; // undefined when absent or written for another aggregate type
  readGlobal(options: GlobalReadOptions): Promise<readonly StoredEvent[]>;
  readStreamIds(aggregateType: string): Promise<readonly string[]>;
  currentPosition(): Promise<number>;
  readCheckpoint(projectorName: string): Promise<number>; // 0 when the row is absent
  /** Outside a transaction, runs in one of its own. */
  writeCheckpoint(projectorName: string, position: number): Promise<void>;
  /** On a transaction, runs `fn(this)` in that same transaction (no nesting, no savepoint). */
  transaction<T>(fn: (tx: EventStoreTransaction<W>) => Promise<T>): Promise<T>;
  /** Registered inline projections, in registration order. */
  readonly projections: readonly Projection<W>[];
  readonly onProjectionError: ProjectionErrorHandler;
}

/** The handle `transaction` passes to its callback: the operations only a transaction can hold. */
export interface EventStoreTransaction<W = void> extends EventStore<W> {
  /** Serialise every other lockStream/append on this stream until this transaction ends. */
  lockStream(streamId: string): Promise<void>;
  /** Shared maintenance locks for these projections, so a rebuild (exclusive) cannot overlap them. Empty: no-op. */
  lockProjectionsShared(projectionNames: readonly string[]): Promise<void>;
  /** Exclusive counterpart, taken by `rebuild`; upgrades shared locks this transaction holds. Empty: no-op. */
  lockProjectionsExclusive(projectionNames: readonly string[]): Promise<void>;
  /** Row-lock a projector's checkpoint until this transaction ends; returns its position (0 when absent). */
  lockCheckpoint(projectorName: string): Promise<number>;
  /** Upsert the stream's single snapshot row. Best effort: a failure that leaves the transaction
   * usable is rolled back and reported, never thrown; one the database aborted the whole
   * transaction for (deadlock, serialization failure) is rethrown so the store retries it. */
  writeSnapshot(snapshot: StreamSnapshot): Promise<void>;
  /** A throw rolls back to the savepoint and rethrows; a return keeps its writes, and the savepoint may stay open until the transaction ends. */
  savepoint<T>(fn: () => Promise<T>): Promise<T>;
}
