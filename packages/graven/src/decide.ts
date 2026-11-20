import { z } from "zod";
import type { Aggregate, AggregateSnapshot, SealedStateWithEvents } from "./aggregate.js";
import {
  ConcurrentModificationError,
  ProjectionAggregateMismatchError,
  StaleStreamVersionError,
  StreamVersionConflictError,
} from "./errors.js";
import type { EventFamilies, EventOf, InsertableEventOf, ParsedInsertable } from "./events.js";
import { jsonValueSchema } from "./json.js";
import type { EventStore, EventStoreTransaction, Projection } from "./store.js";
import type { EventMetadata, EventToAppend, ExpectedVersion, StoredEvent, TimedEvent } from "./types.js";

export type Proposal<C extends EventFamilies, R> = {
  readonly emit: readonly InsertableEventOf<C>[];
  readonly result: R;
};

export type DecideResult<R> =
  | {
      readonly appended: true;
      readonly result: R;
      readonly version: number;
      readonly events: readonly StoredEvent[];
    }
  | { readonly appended: false; readonly reason: "refused" | "no-op" };

export type DecideOptions = {
  readonly metadata?: Partial<EventMetadata>;
  readonly occurredAt?: Date;
  readonly newId?: () => string; // default crypto.randomUUID
  readonly clock?: () => Date; // default () => new Date()
  readonly maxAttempts?: number; // default 3
  readonly initialDelayMs?: number; // default 25, doubled per attempt
  readonly runInlineProjections?: boolean; // default true
};

const DEFAULT_MAX_ATTEMPTS = 3;
const DEFAULT_INITIAL_DELAY_MS = 25;

function sleep(ms: number): Promise<void> {
  const { promise, resolve } = Promise.withResolvers<void>();
  setTimeout(resolve, ms);
  return promise;
}

function isRetryable(error: unknown): boolean {
  return error instanceof StaleStreamVersionError || error instanceof StreamVersionConflictError;
}

type Attempt = {
  readonly newId: () => string;
  readonly clock: () => Date;
  readonly occurredAt: Date | undefined;
  readonly metadata: Partial<EventMetadata> | undefined;
  readonly runInlineProjections: boolean;
};

/** When disabled, returns immediately without inspecting registered projections. Otherwise
 * returns projections over this aggregate type and throws when one was built over another
 * Aggregate object. */
function inlineProjectionsFor<S, C extends EventFamilies, W>(
  tx: EventStoreTransaction<W>,
  aggregate: Aggregate<S, C>,
  enabled: boolean,
): readonly Projection<W>[] {
  if (!enabled) return [];
  const matching = tx.projections.filter((p) => p.aggregate.type === aggregate.type);
  for (const projection of matching) {
    if (projection.aggregate !== aggregate) {
      throw new ProjectionAggregateMismatchError(projection.name, aggregate.type);
    }
  }
  return matching;
}

/** Folds the proposal onto `state`, dropping no-op events when the aggregate opts in. */
function evolveProposal<S, C extends EventFamilies>(
  aggregate: Aggregate<S, C>,
  state: S,
  parsed: readonly ParsedInsertable<C>[],
  occurredAt: Date,
): { readonly state: S; readonly survivors: readonly ParsedInsertable<C>[]; readonly appended: readonly TimedEvent<EventOf<C>>[] } {
  let nextState = state;
  const survivors: ParsedInsertable<C>[] = [];
  const appended: TimedEvent<EventOf<C>>[] = [];
  for (const entry of parsed) {
    const timed: TimedEvent<EventOf<C>> = { ...entry.event, occurredAt };
    const evolved = aggregate.evolve(nextState, timed);
    if (aggregate.elideNoOps && evolved === nextState) {
      continue;
    }
    nextState = evolved;
    survivors.push(entry);
    appended.push(timed);
  }
  return { state: nextState, survivors, appended };
}

function expectedVersionAt(version: number): ExpectedVersion {
  return version === 0 ? { kind: "no-stream" } : { kind: "exact", version };
}

/** The stored snapshot to fold from; undefined when the aggregate has none, or the stored one
 * was written under another `snapshot.version` or fails its schema. */
async function readBase<S, C extends EventFamilies, W>(
  tx: EventStoreTransaction<W>,
  aggregate: Aggregate<S, C>,
  streamId: string,
): Promise<{ readonly state: S; readonly streamVersion: number } | undefined> {
  const config = aggregate.snapshot;
  if (config === undefined) return undefined;
  const stored = await tx.readSnapshot(streamId, aggregate.type);
  if (stored === undefined || stored.snapshotVersion !== config.version) return undefined;
  const parsed = z.safeParse(config.schema, stored.state);
  if (!parsed.success) return undefined;
  return { state: parsed.data, streamVersion: stored.streamVersion };
}

/** Skips the store call, with a warning, when `state` would not survive JSON or would fail
 * the schema on read: such a snapshot would only be ignored. */
async function writeSnapshot<S, W>(
  tx: EventStoreTransaction<W>,
  aggregateType: string,
  config: AggregateSnapshot<S>,
  streamId: string,
  streamVersion: number,
  state: S,
): Promise<void> {
  const warn = (error: unknown): void => {
    console.warn(`graven: snapshot write failed for stream ${streamId}`, error);
  };
  let raw: unknown;
  try {
    raw = JSON.parse(JSON.stringify(state)); // throws on cycles, BigInt and a top-level undefined
  } catch (error) {
    warn(error);
    return;
  }
  const json = z.safeParse(jsonValueSchema, raw);
  if (!json.success) {
    warn(json.error);
    return;
  }
  const checked = z.safeParse(config.schema, json.data);
  if (!checked.success) {
    warn(checked.error);
    return;
  }
  // json.data, not checked.data: a schema with transforms runs once, on read.
  await tx.writeSnapshot({ streamId, aggregateType, snapshotVersion: config.version, streamVersion, state: json.data });
}

async function applyInlineProjections<W>(
  tx: EventStoreTransaction<W>,
  projections: readonly Projection<W>[],
  streamId: string,
  version: number,
  sealed: SealedStateWithEvents,
): Promise<void> {
  for (const projection of projections) {
    try {
      await tx.savepoint(() => projection.project({ streamId, version, sealed, writer: tx.writer }));
    } catch (error) {
      tx.onProjectionError(error, { projection: projection.name, streamId });
    }
  }
}

async function attemptDecide<S, C extends EventFamilies, R, W>(
  store: EventStore<W>,
  aggregate: Aggregate<S, C>,
  streamId: string,
  decision: (state: S, events: readonly TimedEvent<EventOf<C>>[]) => Proposal<C, R> | null,
  attempt: Attempt,
): Promise<DecideResult<R>> {
  return store.transaction(async (tx) => {
    const matchingProjections = inlineProjectionsFor(tx, aggregate, attempt.runInlineProjections);
    await tx.lockProjectionsShared(matchingProjections.map((p) => p.name));
    await tx.lockStream(streamId);

    const base = await readBase(tx, aggregate, streamId);
    const baseVersion = base?.streamVersion ?? 0;
    const rows =
      aggregate.snapshot === undefined ? await tx.readStream(streamId) : await tx.readStreamAfter(streamId, baseVersion);
    const events = rows.map((row) => aggregate.events.parseStored(row));
    const currentState = events.reduce(aggregate.evolve, base?.state ?? aggregate.initialState);

    const proposal = decision(currentState, events);
    if (proposal === null) {
      return { appended: false, reason: "refused" };
    }

    const parsed: ParsedInsertable<C>[] = proposal.emit.map((entry) => aggregate.events.parseInsertable(entry));
    const occurredAt = attempt.occurredAt ?? attempt.clock();

    const evolved = evolveProposal(aggregate, currentState, parsed, occurredAt);
    if (aggregate.elideNoOps && evolved.survivors.length === 0) {
      return { appended: false, reason: "no-op" };
    }

    const toAppend: EventToAppend[] = evolved.survivors.map((entry) => ({
      eventId: attempt.newId(),
      eventType: entry.event.eventType,
      eventRevision: entry.eventRevision,
      payload: entry.event.payload,
      occurredAt,
    }));

    const result = await tx.append({
      streamId,
      aggregateType: aggregate.type,
      expected: expectedVersionAt(rows.at(-1)?.streamVersion ?? baseVersion),
      events: toAppend,
      metadata: { correlationId: attempt.newId(), ...attempt.metadata },
    });

    const sealed = aggregate.seal({ state: evolved.state, appended: evolved.appended });
    await applyInlineProjections(tx, matchingProjections, streamId, result.newVersion, sealed);

    const config = aggregate.snapshot;
    if (config !== undefined && result.newVersion - baseVersion >= config.every) {
      await writeSnapshot(tx, aggregate.type, config, streamId, result.newVersion, evolved.state);
    }

    return {
      appended: true,
      result: proposal.result,
      version: result.newVersion,
      events: result.stored,
    };
  });
}

/** Keys an emitted entry may carry; anything else, such as `eventRevision`, is the store's to set. */
type ExactEmit<P, C extends EventFamilies> = P extends { readonly emit: readonly (infer E)[] }
  ? readonly { readonly [K in keyof E]: K extends keyof InsertableEventOf<C> ? E[K] : never }[]
  : never;

/** Locks the stream, folds it, runs `decision`, appends what it emits and runs inline projections, in one transaction.
 * @param decision Pure and synchronous; may run more than once. Receives the folded state and the stream's events.
 * For an aggregate with `snapshot`, those events are only the ones after the stored snapshot (possibly none), not
 * the full history; without `snapshot`, the full history. */
export async function decide<S, C extends EventFamilies, R, W, const P extends Proposal<C, R> = Proposal<C, R>>(
  store: EventStore<W>,
  aggregate: Aggregate<S, C>,
  streamId: string,
  decision: (state: S, events: readonly TimedEvent<EventOf<C>>[]) => (P & { readonly emit: ExactEmit<P, C> }) | null,
  options?: DecideOptions,
): Promise<DecideResult<R>> {
  const maxAttempts = options?.maxAttempts ?? DEFAULT_MAX_ATTEMPTS;
  const initialDelayMs = options?.initialDelayMs ?? DEFAULT_INITIAL_DELAY_MS;
  const attempt: Attempt = {
    newId: options?.newId ?? (() => crypto.randomUUID()),
    clock: options?.clock ?? (() => new Date()),
    occurredAt: options?.occurredAt,
    metadata: options?.metadata,
    runInlineProjections: options?.runInlineProjections ?? true,
  };

  let attemptNumber = 0;
  for (;;) {
    attemptNumber++;
    try {
      return await attemptDecide(store, aggregate, streamId, decision, attempt);
    } catch (error) {
      if (!isRetryable(error)) throw error;
      if (attemptNumber >= maxAttempts) throw new ConcurrentModificationError(streamId, attemptNumber);
      await sleep(initialDelayMs * 2 ** (attemptNumber - 1));
    }
  }
}
