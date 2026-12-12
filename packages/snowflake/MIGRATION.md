# Move an Effect application from Snowflake ADBC

Use the connector's pooled `SqlClient` layer when replacing the ADBC client. Existing effects that require `SqlClient.SqlClient` can keep their tagged SQL, binds, and transaction calls. The connector is experimental. Check the [support matrix](./SUPPORT.md) before switching a deployment.

## Replace the application layer

An ADBC deployment with key-pair authentication typically builds this layer.

```ts
import { SnowflakeClient } from "@rc312/effect-snowflake";
import { Config } from "effect";

const SnowflakeLive = SnowflakeClient.layerConfig({
  account: Config.String("SNOWFLAKE_ACCOUNT"),
  authenticator: Config.succeed("auth_jwt"),
  database: Config.String("SNOWFLAKE_DATABASE"),
  privateKey: Config.Redacted("SNOWFLAKE_PRIVATE_KEY"),
  schema: Config.String("SNOWFLAKE_SCHEMA"),
  username: Config.String("SNOWFLAKE_USERNAME"),
  warehouse: Config.String("SNOWFLAKE_WAREHOUSE"),
});
```

For the connector, pass the account, login name, and redacted key directly to `poolLayerConfig`. The layer owns login, session reuse, and shutdown. Remove the native driver manager and shared library once the application has no remaining ADBC consumers.

```ts
import { poolLayerConfig } from "@rc312/snowflake/session-sql";
import { Config, Effect } from "effect";
import { SqlClient } from "effect/sql/SqlClient";

const SnowflakeLive = poolLayerConfig({
  account: Config.String("SNOWFLAKE_ACCOUNT"),
  database: Config.String("SNOWFLAKE_DATABASE"),
  privateKey: Config.Redacted("SNOWFLAKE_PRIVATE_KEY"),
  schema: Config.String("SNOWFLAKE_SCHEMA"),
  username: Config.String("SNOWFLAKE_USERNAME"),
  warehouse: Config.String("SNOWFLAKE_WAREHOUSE"),
});

const findOrder = (id: bigint) =>
  SqlClient.use((sql) => sql`SELECT ID, AMOUNT FROM ORDERS WHERE ID = ${id}`);

const rows = await Effect.runPromise(
  findOrder(9_007_199_254_740_993n).pipe(Effect.provide(SnowflakeLive))
);
```

For OAuth or a programmatic access token, replace the `privateKey` field with `token: Config.Redacted("SNOWFLAKE_TOKEN")` and set `tokenType` with `Config.succeed("OAUTH")` or `Config.succeed("PROGRAMMATIC_ACCESS_TOKEN")`. Keep the token owner's login name as `username`. The SQL API entry point serves independent requests and batch transactions. Use the connector for migrations and interactive transactions.

## Preserve migration history

Change the migrator import to `@rc312/snowflake/migrator`. Reuse your loader and the same ledger table name. Preserve the database and schema in connection configuration, or pass the same fully qualified table name explicitly.

```ts
import { run } from "@rc312/snowflake/migrator";
import { Effect } from "effect";

import { loader } from "./migrations.js";

await Effect.runPromise(
  run({ loader, table: "OPS_DB.DEPLOY.EFFECT_SQL_MIGRATIONS" }).pipe(
    Effect.provide(SnowflakeLive)
  )
);
```

The default ledger is `EFFECT_SQL_MIGRATIONS`. The runner uppercases unquoted name parts and uses the same `MIGRATION_ID`, `NAME`, and `CREATED_AT` columns and adjacent `<table>_LOCK` table as the ADBC migrator. Existing migration modules still load through `fromFileSystem`, `fromGlob`, `fromBabelGlob`, or `fromRecord`. Stop the previous deployment's migrator before switching runners. The new runner applies positive safe integer IDs in numeric order above the highest recorded ID.

Before switching back to an older ADBC build, compare `latestMigration()` with `MAX(MIGRATION_ID)` on the ledger. An unpatched 0.5.0 build ordered the text alias and reported 9 after 10 on Fakesnow. Both workspace drivers now sort by the qualified numeric ledger column. The cross-driver test applies 9 through ADBC and 10 through the connector, verifies 10 from both clients and switches back without replaying either migration. Upgrade any runner that sees a lower watermark before letting it run DDL.

Use `audit({ loader, table })` from the same module before deploying changes to an existing migration set. The read-only report contains `latestRecordedId`, `pending` candidates, `missing` recorded IDs, `renamed` entries with both names, `backfilled` IDs below the watermark, and `duplicates` with the source and recorded names. Duplicate IDs appear only in `duplicates`. The audit reads the ledger without taking a migration lock or evaluating migration bodies. A missing table returns the underlying SQL error. Review any drift before calling `run`.

Snowflake commits DDL independently. The runner records each successful migration immediately while it still owns the lock. If a migration fails or is interrupted, check the ledger and inspect the objects it changed before retrying. Reconcile partial changes or make the pending migration safe to replay, for example by using `CREATE TABLE IF NOT EXISTS` where the existing table is known to match. If a failure occurs while recording the migration, check for a committed ledger row before replaying. A lease is renewed in the background. If it expires during a migration, another runner can start and the old runner loses permission to record completion. Set `lockTtl` for your workload and leave pool capacity for renewal.

## Check row and Arrow consumers

| ADBC usage | Connector equivalent |
| --- | --- |
| High-precision scale-zero `NUMBER` in a string | The connector returns `bigint`. Use `String(id)` where the application boundary requires a decimal string, including JSON serialization. |
| Scaled `NUMBER` in a decimal string | The connector preserves it as a string including scale. Bind exact decimal text and cast it to the target `NUMBER(p,s)` in SQL. |
| ADBC `typeMapping` hooks | Decode at the application boundary with `SqlSchema` and an Effect Schema matching the connector's row types. Check temporal formats with representative fixtures if your application compares strings. |
| `SnowflakeArrow.query` or `SnowflakeArrow.stream` returns Apache Arrow objects | Use the `ConnectorSession` service from `@rc312/snowflake/session`. Its `execute` and `streamArrowBatches` expose the connector's result and indexed batch APIs. Use `streamArrowIpc` to pass IPC bytes to an Arrow reader. Arrow-only methods require Arrow results. |
| `SnowflakeArrow.execute` binds an Arrow table | Use scalar bindings for one row or the connector's bound array inserts for many rows. For JSON, bind the serialized text and call `PARSE_JSON(?)` in SQL. |

Decoded Arrow `BINARY` cells default to owned copies. In `binaryMode: "view"`, cells share their IPC buffer and remain readable after session close. Copy cells with `.slice()` before mutating them or keeping a small cell from a large batch. [Connector results and binary ownership](./README.md)
