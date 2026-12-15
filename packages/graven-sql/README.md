# @les-sherpas/graven-sql

Postgres and MySQL/MariaDB event store for @les-sherpas/graven, on Kysely.

The SQL store of [graven](https://github.com/Les-Sherpas/graven). It takes any [Kysely](https://kysely.dev) instance over `PostgresDialect` or `MysqlDialect`, or a caller's Kysely `Transaction` to join.

## Install

Published to the private registry https://npm.sherpas.com under the `@les-sherpas` scope. Point the scope at the registry and authenticate with a token that can read packages:

```sh
echo "@les-sherpas:registry=https://npm.sherpas.com/" >> .npmrc
echo '//npm.sherpas.com/:_authToken=${NPM_AUTH_TOKEN}' >> .npmrc
```

```sh
bun add @les-sherpas/graven @les-sherpas/graven-sql zod kysely pg   # or mysql2
```

## Usage

```ts
import { createSqlEventStore, type GravenDatabase } from "@les-sherpas/graven-sql";
import { Kysely, PostgresDialect } from "kysely";
import pg from "pg";

const db = new Kysely<GravenDatabase>({
  dialect: new PostgresDialect({ pool: new pg.Pool({ connectionString: process.env.DATABASE_URL }) }),
});
const store = createSqlEventStore({ db, projections: [] });
await store.migrate(); // creates graven_events, graven_streams, graven_positions, graven_checkpoints, graven_locks, graven_snapshots
```

Pass `store` to `decide`, `rebuild` and `startProjectors` from `@les-sherpas/graven`. The [repository README](https://github.com/Les-Sherpas/graven#readme) documents the concepts, the tables, the guarantees and the full API.

## License

MIT. See [LICENSE](LICENSE).
