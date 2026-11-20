import { defineEvents } from "./events.js";
import type { EventFamilies, EventOf, EventRegistry, SchemaOf } from "./events.js";
import type { JsonValue } from "./json.js";
import type { TimedEvent } from "./types.js";

export type StateWithEvents<S, C extends EventFamilies> = {
  readonly state: S;
  readonly appended: readonly TimedEvent<EventOf<C>>[];
};

/** Opaque handle on one decision's fold; only the aggregate that sealed it can open it. */
export type SealedStateWithEvents = { readonly aggregateType: string };

export type AggregateSnapshot<S> = {
  /** Bump on any change to `evolve` or the state shape; a snapshot stored under another version is ignored. */
  readonly version: number;
  /** Write a new snapshot once the stream has grown by at least this many events since the last one. */
  readonly every: number;
  /** Parses the stored state; the state must survive JSON (no `Date`, `Map`, class instance…). */
  readonly schema: SchemaOf<S>;
};

export interface Aggregate<S, C extends EventFamilies> {
  readonly type: string;
  readonly events: EventRegistry<C>;
  readonly initialState: S;
  readonly evolve: (state: S, event: TimedEvent<EventOf<C>>) => S;
  /** Default false. When true, an event whose evolve returns the same reference is dropped. */
  readonly elideNoOps: boolean;
  /** Undefined: every decide folds the whole stream. */
  readonly snapshot: AggregateSnapshot<S> | undefined;
  /** decide → projection handoff: seal a fold so a projection defined over this exact aggregate can read it typed. */
  seal(fold: StateWithEvents<S, C>): SealedStateWithEvents;
  unseal(sealed: SealedStateWithEvents): StateWithEvents<S, C> | undefined;
}

export function defineAggregate<S, const C extends EventFamilies>(config: {
  readonly type: string;
  readonly events: C;
  readonly initialState: NoInfer<S>;
  readonly evolve: (state: S, event: TimedEvent<EventOf<C>>) => S;
  readonly elideNoOps?: boolean;
  /** `& JsonValue` rejects, at compile time, a state that would not survive JSON. */
  readonly snapshot?: AggregateSnapshot<NoInfer<S> & JsonValue>;
}): Aggregate<S, C> {
  const folds = new WeakMap<SealedStateWithEvents, StateWithEvents<S, C>>();

  return {
    type: config.type,
    events: defineEvents(config.events),
    initialState: config.initialState,
    evolve: config.evolve,
    elideNoOps: config.elideNoOps ?? false,
    snapshot: config.snapshot,

    seal(fold) {
      const token: SealedStateWithEvents = Object.freeze({ aggregateType: config.type });
      folds.set(token, fold);
      return token;
    },

    unseal(sealed) {
      return folds.get(sealed);
    },
  };
}

export function fold<S, C extends EventFamilies>(
  aggregate: Aggregate<S, C>,
  events: readonly TimedEvent<EventOf<C>>[],
): S {
  return events.reduce(aggregate.evolve, aggregate.initialState);
}
