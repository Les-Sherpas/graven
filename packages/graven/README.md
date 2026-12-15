# @les-sherpas/graven

Event sourcing for TypeScript: typed events, pure decisions, transactional projections.

The core of [graven](https://github.com/Les-Sherpas/graven): event families with revision upcasting, aggregates, the `decide` runner, inline projections and rebuild, catch-up projectors, and an in-memory store. It has no database dependency; [`@les-sherpas/graven-sql`](https://github.com/Les-Sherpas/graven/tree/main/packages/graven-sql) provides the Postgres/MySQL store.

## Install

Published to the private registry https://npm.sherpas.com under the `@les-sherpas` scope. Point the scope at the registry and authenticate with a token that can read packages:

```sh
echo "@les-sherpas:registry=https://npm.sherpas.com/" >> .npmrc
echo '//npm.sherpas.com/:_authToken=${NPM_AUTH_TOKEN}' >> .npmrc
```

```sh
bun add @les-sherpas/graven zod
```

## Usage

```ts
import { z } from "zod";
import { createInMemoryStore, decide, defineAggregate, defineEvent } from "@les-sherpas/graven";

const opened = defineEvent({ eventType: "account.opened", latestRevision: 1, latest: z.object({ owner: z.string() }) });

const account = defineAggregate({
  type: "account",
  events: [opened],
  initialState: null,
  evolve: (_state, event): { owner: string } | null => ({ owner: event.payload.owner }),
});

const store = createInMemoryStore();
await decide(store, account, "acc-1", (state) =>
  state ? null : { emit: [{ eventType: "account.opened", payload: { owner: "ada" } }], result: null },
);
```

The [repository README](https://github.com/Les-Sherpas/graven#readme) documents the concepts, the diagrams of how a decision runs, the guarantees and the full API.

## License

MIT. See [LICENSE](LICENSE).
