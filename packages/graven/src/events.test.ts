import { describe, expect, it, assert } from "vitest";
import type { EventFamilyDefect } from "./errors.js";
import { InvalidEventFamilyError, InvalidEventPayloadError, UnknownEventRevisionError, UnknownEventTypeError } from "./errors.js";
import { defineEvent, defineEvents } from "./events.js";
import type { JsonValue } from "./json.js";
import type { StoredEvent } from "./types.js";
import { z } from "zod";

function stored(eventType: string, eventRevision: number, payload: JsonValue): StoredEvent {
  const at = new Date("2026-01-01T00:00:00.000Z");
  return {
    globalPosition: 1,
    streamId: "s1",
    streamVersion: 1,
    aggregateType: "widget",
    eventId: "e1",
    eventRevision,
    event: { eventType, payload, occurredAt: at },
    metadata: { correlationId: "c1" },
    recordedAt: at,
  };
}

function familyDefect(build: () => unknown): EventFamilyDefect | undefined {
  try {
    build();
  } catch (error) {
    if (error instanceof InvalidEventFamilyError) return error.context.defect;
    throw error;
  }
  return undefined;
}

describe("defineEvents", () => {
  it("parses an insertable at the latest revision", () => {
    const registry = defineEvents([
      defineEvent({
        eventType: "widget.created",
        latestRevision: 1,
        latest: z.object({ name: z.string() }),
      }),
    ]);

    const parsed = registry.parseInsertable({ eventType: "widget.created", payload: { name: "a" } });
    expect(parsed).toEqual({
      eventRevision: 1,
      event: { eventType: "widget.created", payload: { name: "a" } },
      storedPayload: { name: "a" },
    });
  });

  it("throws UnknownEventTypeError for an unregistered type", () => {
    const registry = defineEvents([
      defineEvent({ eventType: "widget.created", latestRevision: 1, latest: z.object({}) }),
    ]);

    expect(() =>
      // @ts-expect-error unregistered event type is rejected at compile time too
      registry.parseInsertable({ eventType: "widget.deleted", payload: {} }),
    ).toThrow(UnknownEventTypeError);
  });

  it("throws InvalidEventPayloadError with issues on a bad payload", () => {
    const registry = defineEvents([
      defineEvent({ eventType: "widget.created", latestRevision: 1, latest: z.object({ name: z.string() }) }),
    ]);

    try {
      registry.parseStored(stored("widget.created", 1, { name: 1 }));
      expect.unreachable();
    } catch (error) {
      assert(error instanceof InvalidEventPayloadError);
      expect(error.context.issues).toBeInstanceOf(Array);
      expect(error.context.issues.length).toBeGreaterThan(0);
    }
  });

  it("upcasts an older revision through parseStored", () => {
    const v1 = z.object({ name: z.string() });
    const registry = defineEvents([
      defineEvent({
        eventType: "widget.created",
        latestRevision: 2,
        latest: z.object({ name: z.string(), sku: z.string() }),
        previous: [
          {
            revision: 1,
            parse: v1.transform((value) => ({ name: value.name, sku: "unknown" })),
          },
        ],
      }),
    ]);

    const event = registry.parseStored(stored("widget.created", 1, { name: "a" }));

    expect(event.payload).toEqual({ name: "a", sku: "unknown" });
  });

  it("throws UnknownEventRevisionError for a revision with no parser", () => {
    const registry = defineEvents([
      defineEvent({ eventType: "widget.created", latestRevision: 1, latest: z.object({}) }),
    ]);

    expect(() => registry.parseStored(stored("widget.created", 5, {}))).toThrow(UnknownEventRevisionError);
  });

  it("throws InvalidEventFamilyError('duplicate-type') for a repeated event type", () => {
    expect(
      familyDefect(() =>
        defineEvents([
          defineEvent({ eventType: "widget.created", latestRevision: 1, latest: z.object({}) }),
          defineEvent({ eventType: "widget.created", latestRevision: 1, latest: z.object({}) }),
        ]),
      ),
    ).toBe("duplicate-type");
  });

  it("throws InvalidEventFamilyError('missing-upcaster') when a previous revision is missing from the chain", () => {
    expect(
      familyDefect(() =>
        defineEvents([
          defineEvent({
            eventType: "widget.created",
            latestRevision: 3,
            latest: z.object({}),
            previous: [{ revision: 1, parse: z.object({}) }],
          }),
        ]),
      ),
    ).toBe("missing-upcaster");
  });

  it("throws InvalidEventFamilyError('duplicate-revision') for a repeated revision within one family's previous chain", () => {
    expect(
      familyDefect(() =>
        defineEvents([
          defineEvent({
            eventType: "widget.created",
            latestRevision: 3,
            latest: z.object({}),
            previous: [
              { revision: 1, parse: z.object({}) },
              { revision: 1, parse: z.object({}) },
              { revision: 2, parse: z.object({}) },
            ],
          }),
        ]),
      ),
    ).toBe("duplicate-revision");
  });

  it("throws InvalidEventFamilyError('revision-out-of-range') for a previous revision at or above latestRevision", () => {
    // Every revision 1..latestRevision-1 is present and valid, isolating the range check
    // (entry.revision >= family.latestRevision) from the chain-completeness check.
    expect(
      familyDefect(() =>
        defineEvents([
          defineEvent({
            eventType: "widget.created",
            latestRevision: 3,
            latest: z.object({}),
            previous: [
              { revision: 1, parse: z.object({}) },
              { revision: 2, parse: z.object({}) },
              { revision: 3, parse: z.object({}) },
            ],
          }),
        ]),
      ),
    ).toBe("revision-out-of-range");
  });

  it("throws InvalidEventFamilyError('revision-out-of-range') for a previous revision below 1", () => {
    // Revision 1 is also present and valid, isolating the range check (entry.revision < 1)
    // from the chain-completeness check.
    expect(
      familyDefect(() =>
        defineEvents([
          defineEvent({
            eventType: "widget.created",
            latestRevision: 2,
            latest: z.object({}),
            previous: [
              { revision: 0, parse: z.object({}) },
              { revision: 1, parse: z.object({}) },
            ],
          }),
        ]),
      ),
    ).toBe("revision-out-of-range");
  });

  it("parseStored throws InvalidEventPayloadError when the stored payload fails the latest schema", () => {
    const registry = defineEvents([
      defineEvent({ eventType: "widget.created", latestRevision: 1, latest: z.object({ name: z.string() }) }),
    ]);

    expect(() => registry.parseStored(stored("widget.created", 1, { name: 123 }))).toThrow(InvalidEventPayloadError);
  });

  it("parseStored throws UnknownEventTypeError for a stored row of an unregistered type", () => {
    const registry = defineEvents([
      defineEvent({ eventType: "widget.created", latestRevision: 1, latest: z.object({}) }),
    ]);
    expect(() => registry.parseStored(stored("widget.deleted", 1, {}))).toThrow(UnknownEventTypeError);
  });
});

describe("writeRevision", () => {
  const v1 = z.strictObject({ name: z.string() });
  const v2 = z.strictObject({ name: z.string(), sku: z.string().optional() });
  const widget = (writeRevision?: number) =>
    defineEvent({
      eventType: "widget.created",
      latestRevision: 2,
      latest: v2,
      previous: [{ revision: 1, parse: v1.transform((value) => ({ ...value, sku: "unknown" })) }],
      ...(writeRevision === undefined ? {} : { writeRevision }),
    });

  it("reads both revisions while still writing the older one", () => {
    const registry = defineEvents([widget(1)]);

    expect(registry.parseStored(stored("widget.created", 1, { name: "a" })).payload).toEqual({ name: "a", sku: "unknown" });
    expect(registry.parseStored(stored("widget.created", 2, { name: "b", sku: "s" })).payload).toEqual({ name: "b", sku: "s" });

    const parsed = registry.parseInsertable({ eventType: "widget.created", payload: { name: "c" } });
    expect(parsed.eventRevision).toBe(1);
    expect(parsed.storedPayload).toEqual({ name: "c" });
    expect(parsed.event.payload).toEqual({ name: "c", sku: "unknown" });
  });

  it("refuses an insert the written revision cannot store, so an older reader never sees it", () => {
    const registry = defineEvents([widget(1)]);

    expect(() => registry.parseInsertable({ eventType: "widget.created", payload: { name: "c", sku: "s" } })).toThrow(InvalidEventPayloadError);
  });

  it("writes the latest revision by default and when set to it", () => {
    for (const registry of [defineEvents([widget()]), defineEvents([widget(2)])]) {
      const parsed = registry.parseInsertable({ eventType: "widget.created", payload: { name: "c", sku: "s" } });
      expect(parsed.eventRevision).toBe(2);
      expect(parsed.storedPayload).toEqual({ name: "c", sku: "s" });
    }
  });

  it.each([0, 3, 1.5])("throws InvalidEventFamilyError('write-revision-out-of-range') for writeRevision %s", (writeRevision) => {
    expect(familyDefect(() => defineEvents([widget(writeRevision)]))).toBe("write-revision-out-of-range");
  });
});

describe("writeRevision and undefined members", () => {
  it("drops an undefined member before storing, as the store would", () => {
    const registry = defineEvents([
      defineEvent({
        eventType: "note.set",
        latestRevision: 2,
        latest: z.strictObject({ text: z.string().optional(), lang: z.string().optional() }),
        previous: [{ revision: 1, parse: z.strictObject({ text: z.string().optional() }) }],
        writeRevision: 1,
      }),
    ]);

    const parsed = registry.parseInsertable({ eventType: "note.set", payload: { text: undefined } });
    expect(parsed.storedPayload).toEqual({});
    expect(parsed.eventRevision).toBe(1);
  });
});

describe("writeRevision refuses what JSON would silently convert", () => {
  it("rejects a NaN the written revision's schema refuses, instead of storing null", () => {
    const registry = defineEvents([
      defineEvent({
        eventType: "count.set",
        latestRevision: 2,
        latest: z.strictObject({ n: z.number(), unit: z.string().optional() }),
        previous: [{ revision: 1, parse: z.strictObject({ n: z.number() }) }],
        writeRevision: 1,
      }),
    ]);

    expect(() => registry.parseInsertable({ eventType: "count.set", payload: { n: Number.NaN } })).toThrow(InvalidEventPayloadError);
  });

  it("rejects a value JSON cannot serialise as a payload error, not a raw TypeError", () => {
    const registry = defineEvents([
      defineEvent({
        eventType: "note.set",
        latestRevision: 2,
        latest: z.object({ text: z.string(), blob: z.custom<JsonValue>() }),
        previous: [{ revision: 1, parse: z.object({ text: z.string(), blob: z.custom<JsonValue>() }) }],
        writeRevision: 1,
      }),
    ]);

    // @ts-expect-error a bigint is not a JsonValue; the runtime check is the last line of defence
    expect(() => registry.parseInsertable({ eventType: "note.set", payload: { text: "hi", blob: 1n } })).toThrow(InvalidEventPayloadError);
  });
});
