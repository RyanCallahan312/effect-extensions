import assert from "node:assert/strict";

import { layerFromModule } from "@rc312/effect-snowflake/AdbcDriver";
import type {
  ConnectOptions,
  Database,
} from "@rc312/effect-snowflake/AdbcDriver";
import {
  layerWithDriver,
  SnowflakeClient,
} from "@rc312/effect-snowflake/SnowflakeClient";
import { Effect, Layer } from "effect";

const databases: TestDatabase[] = [];

class TestDatabase implements Database {
  readonly calls: string[] = [];

  constructor(options: ConnectOptions) {
    assert.deepEqual(options, {
      databaseOptions: { "adbc.snowflake.sql.account": "test" },
      driver: "snowflake",
    });
    databases.push(this);
  }

  connect() {
    this.calls.push("connect");

    return Promise.reject(new Error("Unexpected connection"));
  }

  close() {
    this.calls.push("close");

    return Promise.resolve();
  }
}

const driver = layerFromModule(() =>
  Promise.resolve({ AdbcDatabase: TestDatabase })
);

const config = { account: "test", maxConnections: 1 };

const clientConfig = await Effect.runPromise(
  SnowflakeClient.pipe(
    Effect.map((client) => client.config),
    Effect.provide(layerWithDriver(config).pipe(Layer.provide(driver)))
  )
);

assert.deepEqual(clientConfig, config);

assert.deepEqual(
  databases.map((database) => database.calls),
  [["close"]]
);
