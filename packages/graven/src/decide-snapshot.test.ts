import { afterEach, describe, expect, it, vi } from "vitest";
import { z } from "zod";
import { defineAggregate, fold } from "./aggregate.js";
import type { Aggregate, AggregateSnapshot } from "./aggregate.js";
import { decide } from "./decide.js";
import { defineEvent } from "./events.js";
import type { EventOf } from "./events.js";
import { createInMemoryStore } from "./memory.js";
import type { InMemoryWriter } from "./memory-tables.js";
import type { EventStore } from "./store.js";
import type { TimedEvent } from "./types.js";

const created = defineEvent({ eventType: "counter.created" as const, latestRevision: 1, latest: z.object({}) });
const incremented = defineEvent({
  eventType: "counter.incremented" as const,
  latestRevision: 1,
  latest: z.object({ by: z.number() }),
});

type State = { count: number } | null;
type Families = readonly [typeof created, typeof incremented];
type Counter = Aggregate<State, Families>;
type Store = EventStore<InMemoryWriter<Record<never, never>>>;

const stateSchema = z.object({ count: z.number() }).nullable();

function makeCounter(options: { readonly elideNoOps?: boolean; readonly snapshot?: AggregateSnapshot<State> } = {}): Counter {
  return defineAggregate({
    type: "counter",
    events: [created, incremented],
    initialState: null,
    elideNoOps: options.elideNoOps ?? false,
    ...(options.snapshot === undefined ? {} : { snapshot: options.snapshot }),
    evolve: (state: State, event): State => {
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
const snapCounter = makeCounter({ snapshot: { version: 1, every: 3, schema: stateSchema } });

const create = () => ({ emit: [{ eventType: "counter.created" as const, payload: {} }], result: null });
const increment = (by: number) => () => ({ emit: [{ eventType: "counter.incremented" as const, payload: { by } }], result: null });

async function capture(store: Store, counter: Counter, id: string) {
  let seen: { state: State; events: readonly TimedEvent<EventOf<Families>>[] } | undefined;
  const result = await decide(store, counter, id, (state, events) => {
    seen = { state, events };
    return null;
  });
  expect(result).toEqual({ appended: false, reason: "refused" });
  if (seen === undefined) throw new Error("decision never ran");
  return seen;
}

async function fullFold(store: Store, id: string): Promise<State> {
  return fold(plainCounter, (await store.readStream(id)).map((row) => plainCounter.events.parseStored(row)));
}

async function seedFour(store: Store, id: string): Promise<void> {
  const at = new Date("2024-01-01T00:00:00Z");
  await store.append({
    streamId: id,
    aggregateType: "counter",
    expected: { kind: "no-stream" },
    events: [
      { eventId: "e1", eventType: "counter.created", eventRevision: 1, payload: {}, occurredAt: at },
      { eventId: "e2", eventType: "counter.incremented", eventRevision: 1, payload: { by: 1 }, occurredAt: at },
      { eventId: "e3", eventType: "counter.incremented", eventRevision: 1, payload: { by: 1 }, occurredAt: at },
      { eventId: "e4", eventType: "counter.incremented", eventRevision: 1, payload: { by: 1 }, occurredAt: at },
    ],
    metadata: { correlationId: "seed" },
  });
}

afterEach(() => {
  vi.restoreAllMocks();
});

describe("decide with snapshots", () => {
  it("folds from the snapshot to the same state as a full fold", async () => {
    const store = createInMemoryStore();
    await decide(store, snapCounter, "c1", create);
    for (let i = 1; i <= 8; i++) await decide(store, snapCounter, "c1", increment(i));
    expect(await store.readSnapshot("c1", "counter")).toMatchObject({ streamVersion: 9 });

    const atSnapshot = await capture(store, snapCounter, "c1");
    expect(atSnapshot.events).toHaveLength(0);
    expect(atSnapshot.state).toEqual(await fullFold(store, "c1"));

    await decide(store, snapCounter, "c1", increment(1));
    const afterOne = await capture(store, snapCounter, "c1");
    expect(afterOne.events).toHaveLength(1);
    expect(afterOne.state).toEqual(await fullFold(store, "c1"));
  });

  it("ignores a snapshot written under another version", async () => {
    const store = createInMemoryStore();
    await seedFour(store, "c1");
    await store.transaction((tx) => tx.writeSnapshot({ streamId: "c1", aggregateType: "counter", snapshotVersion: 99, streamVersion: 4, state: { count: 1000 } }));

    const seen = await capture(store, snapCounter, "c1");
    expect(seen.state).toEqual({ count: 3 });
    expect(seen.events).toHaveLength(4);
  });

  it("ignores a snapshot that fails the schema", async () => {
    const store = createInMemoryStore();
    await seedFour(store, "c1");
    await store.transaction((tx) => tx.writeSnapshot({ streamId: "c1", aggregateType: "counter", snapshotVersion: 1, streamVersion: 4, state: { count: "x" } }));

    const seen = await capture(store, snapCounter, "c1");
    expect(seen.state).toEqual({ count: 3 });
    expect(seen.events).toHaveLength(4);
  });

  it("writes once `every` events have accumulated since the last snapshot", async () => {
    const store = createInMemoryStore();
    await decide(store, snapCounter, "c1", create);
    await decide(store, snapCounter, "c1", increment(1));
    expect(await store.readSnapshot("c1", "counter")).toBeUndefined();

    await decide(store, snapCounter, "c1", increment(1));
    expect(await store.readSnapshot("c1", "counter")).toEqual({
      streamId: "c1",
      aggregateType: "counter",
      snapshotVersion: 1,
      streamVersion: 3,
      state: { count: 2 },
    });

    await decide(store, snapCounter, "c1", increment(1));
    await decide(store, snapCounter, "c1", increment(1));
    expect(await store.readSnapshot("c1", "counter")).toMatchObject({ streamVersion: 3 });

    await decide(store, snapCounter, "c1", increment(1));
    expect(await store.readSnapshot("c1", "counter")).toMatchObject({ streamVersion: 6, state: { count: 5 } });

    await decide(store, snapCounter, "c1", () => ({
      emit: Array.from({ length: 4 }, () => ({ eventType: "counter.incremented" as const, payload: { by: 1 } })),
      result: null,
    }));
    expect(await store.readSnapshot("c1", "counter")).toMatchObject({ streamVersion: 10, state: { count: 9 } });
  });

  it("still elides a no-op proposal on top of a snapshot", async () => {
    const store = createInMemoryStore();
    const counter = makeCounter({ elideNoOps: true, snapshot: { version: 1, every: 3, schema: stateSchema } });
    await decide(store, counter, "c1", create);
    await decide(store, counter, "c1", increment(1));
    await decide(store, counter, "c1", increment(1));
    const snapshot = await store.readSnapshot("c1", "counter");
    expect(snapshot).toMatchObject({ streamVersion: 3 });
    const position = await store.currentPosition();

    expect(await decide(store, counter, "c1", increment(0))).toEqual({ appended: false, reason: "no-op" });
    expect(await store.currentPosition()).toBe(position);
    expect(await store.readSnapshot("c1", "counter")).toEqual(snapshot);
  });

  it("hands the full history to an aggregate without snapshot and writes none", async () => {
    const store = createInMemoryStore();
    await decide(store, plainCounter, "c1", create);
    for (let i = 1; i <= 9; i++) await decide(store, plainCounter, "c1", increment(1));

    const seen = await capture(store, plainCounter, "c1");
    expect(seen.events).toHaveLength(10);
    expect(await store.readSnapshot("c1", "counter")).toBeUndefined();
  });

  it("skips the write, with a warning, when the state fails the schema", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const store = createInMemoryStore();
    const counter = makeCounter({ snapshot: { version: 1, every: 1, schema: z.object({ count: z.number().max(2) }).nullable() } });
    await decide(store, counter, "c1", create);
    await decide(store, counter, "c1", increment(1));
    await decide(store, counter, "c1", increment(1));
    expect(await store.readSnapshot("c1", "counter")).toMatchObject({ streamVersion: 3, state: { count: 2 } });
    expect(warn).not.toHaveBeenCalled();

    expect(await decide(store, counter, "c1", increment(1))).toMatchObject({ appended: true, version: 4 });
    expect(await store.readSnapshot("c1", "counter")).toMatchObject({ streamVersion: 3 });
    expect(warn).toHaveBeenCalledTimes(1);
    expect(warn.mock.calls[0]?.[0]).toBe("graven: snapshot write failed for stream c1");
  });
});
