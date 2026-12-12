import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";

import { Effect, Fiber, Redacted, Stream } from "effect";
import { SqlClient } from "effect/sql/SqlClient";

import { openSession } from "../dist/session-js.js";
import { layer } from "../dist/session-sql.js";

const expected = [
  ["-1", "1.123456789", "-0.000000001", "1.123456789", "-0.000000001 1770"],
  [
    "0",
    "86399.999999999",
    "1672531200.987654321",
    "-1.999999995",
    "0.000000012 1020",
  ],
  [null, null, null, null, null],
];

const waitForPendingPoll = async (
  fetch,
  snowflake,
  query,
  probe = "__polling"
) => {
  const deadline = AbortSignal.timeout(4000);
  const url = new URL(probe, snowflake);
  url.searchParams.set("query", query);

  for (;;) {
    // oxlint-disable-next-line no-await-in-loop -- Wait for the server to receive the request under test.
    const response = await fetch(url, { signal: deadline });

    // oxlint-disable-next-line no-await-in-loop -- The probe must be checked before aborting.
    const { data } = await response.json();

    if (data.polling) {
      return;
    }

    // oxlint-disable-next-line no-await-in-loop -- Yield between polling status checks.
    await delay(10, undefined, { signal: deadline });
  }
};

const connectFixture = (context) => {
  const nativeFetch = globalThis.fetch;
  const snowflake = process.env.PENDING_SNOWFLAKE_ORIGIN;

  const origins = new Map([
    ["https://pending-fixture.snowflakecomputing.com", snowflake],
    [
      "https://temporal-storage.example.test",
      process.env.PENDING_STORAGE_ORIGIN,
    ],
  ]);

  context.mock.method(globalThis, "fetch", (input, init) => {
    const source = new URL(input);
    const target = origins.get(source.origin);
    assert.ok(target);

    if (target === process.env.PENDING_STORAGE_ORIGIN) {
      assert.equal(init?.credentials, "omit");
    }

    return nativeFetch(new URL(source.pathname + source.search, target), init);
  });

  const config = {
    account: "pending-fixture",
    token: "fixture-oauth",
    username: "fixture-user",
  };

  return { config, nativeFetch, snowflake };
};

test("authenticates with a PAT and uses session credentials for query and logout", async (context) => {
  const { config } = connectFixture(context);

  const pat = {
    ...config,
    token: "loopback-pat",
    tokenType: "PROGRAMMATIC_ACCESS_TOKEN",
  };

  const client = await openSession({ ...pat, username: "pat-js" });

  try {
    assert.deepEqual(await client.query("SELECT PAT_REFERENCE"), [
      { RESULT: "ok" },
    ]);
  } finally {
    await client.close();
  }

  await Effect.runPromise(
    Effect.gen(function* queryWithPat() {
      const sql = yield* SqlClient;
      assert.deepEqual(yield* sql`SELECT PAT_REFERENCE`, [{ RESULT: "ok" }]);
    }).pipe(
      Effect.provide(
        layer({
          ...pat,
          token: Redacted.make(pat.token),
          username: "pat-effect",
        })
      )
    )
  );
});

test("reads signed scaled integers, Decimal128 and binary values identically to the Python connector", async (context) => {
  const { config } = connectFixture(context);

  const expectedRows = JSON.parse(process.env.FIXED_REFERENCE_ROWS).map(
    (row) => {
      const hex = row.at(-1);

      return [
        ...row.slice(0, -1),
        hex === null ? null : Uint8Array.from(Buffer.from(hex, "hex")),
      ];
    }
  );

  const names = ["S8", "S16", "S32", "S64", "D128", "OCTETS"];

  const expectedNamed = expectedRows.map((row) =>
    Object.fromEntries(names.map((name, index) => [name, row[index]]))
  );

  const client = await openSession(config);
  context.after(() => client.close());
  const owned = await client.queryValues("SELECT FIXED_REFERENCE");
  assert.deepEqual(owned, expectedRows);

  const ownedBinary = owned
    .map((row) => row.at(-1))
    .filter((value) => value !== null);

  assert.equal(
    new Set(ownedBinary.map((value) => value.buffer)).size,
    ownedBinary.length
  );

  const results = await Effect.runPromise(
    SqlClient.use((sql) =>
      Stream.runCollect(sql`SELECT FIXED_REFERENCE`.stream)
    ).pipe(
      Effect.provide(
        layer({
          ...config,
          binaryMode: "view",
          token: Redacted.make(config.token),
        })
      )
    )
  );

  assert.deepEqual(results, expectedNamed);

  const binary = results
    .map(({ OCTETS }) => OCTETS)
    .filter((value) => value !== null);

  assert.equal(new Set(binary.map((value) => value.buffer)).size, 1);
  assert.ok(binary.every((value) => value.byteOffset > 0));
});

test("reads exact DECFLOAT exponent and signed significand over native Arrow", async (context) => {
  const { config } = connectFixture(context);
  const python = JSON.parse(process.env.DECFLOAT_REFERENCE_ROWS);
  assert.deepEqual(python, [
    "1.27e2",
    "1.28e2",
    "-1.28e2",
    "-1.29e2",
    "-1.2300",
    "3.32e5",
    `-9.${"9".repeat(37)}e-3`,
    `9.${"9".repeat(37)}e7037`,
    "1e-16383",
    "-1e16384",
    "0",
    null,
  ]);
  const positional = python.map((value) => [value]);
  const named = python.map((value) => ({ DYNAMIC: value }));
  const js = await openSession(config);
  context.after(() => js.close());
  assert.deepEqual(
    await js.queryValues("SELECT DECFLOAT_REFERENCE"),
    positional
  );
  assert.deepEqual(await js.query("SELECT DECFLOAT_REFERENCE"), named);

  await Effect.runPromise(
    Effect.gen(function* verifyDecfloatRows() {
      const sql = yield* SqlClient;
      const statement = sql`SELECT DECFLOAT_REFERENCE`;
      assert.deepEqual(yield* statement.values, positional);
      assert.deepEqual(yield* Stream.runCollect(statement.stream), named);
    }).pipe(
      Effect.provide(layer({ ...config, token: Redacted.make(config.token) }))
    )
  );
});

test("reads native VECTOR widths, int32 extremes and promoted float32 values", async (context) => {
  const { config } = connectFixture(context);
  const positional = JSON.parse(process.env.VECTOR_REFERENCE_ROWS);
  assert.deepEqual(positional, [
    [
      [-2_147_483_648, 2_147_483_647],
      null,
      [Math.fround(0.1), Math.fround(-0.2), 1.5, -3.25],
    ],
    [null, [12, -34, 56], null],
    [
      [-1, 0],
      [0, -1, 2],
      [1.25, 0, -8, 2],
    ],
    [null, null, null],
  ]);

  const named = positional.map(([INT2, INT3, FLOAT4]) => ({
    FLOAT4,
    INT2,
    INT3,
  }));

  const js = await openSession(config);
  context.after(() => js.close());
  assert.deepEqual(await js.queryValues("SELECT VECTOR_REFERENCE"), positional);
  assert.deepEqual(await js.query("SELECT VECTOR_REFERENCE"), named);

  await Effect.runPromise(
    Effect.gen(function* verifyVectorRows() {
      const sql = yield* SqlClient;
      const statement = sql`SELECT VECTOR_REFERENCE`;
      assert.deepEqual(yield* statement.values, positional);
      assert.deepEqual(yield* Stream.runCollect(statement.stream), named);
    }).pipe(
      Effect.provide(layer({ ...config, token: Redacted.make(config.token) }))
    )
  );
});

test("reads UUID values as strings over the observed Snowflake Arrow TEXT layout", async (context) => {
  const { config } = connectFixture(context);

  const positional = [
    ["550e8400-e29b-41d4-a716-446655440000"],
    ["00000000-0000-0000-0000-000000000000"],
    [null],
  ];

  const named = positional.map(([VALUE]) => ({ VALUE }));
  const js = await openSession(config);
  context.after(() => js.close());
  assert.deepEqual(await js.queryValues("SELECT UUID_REFERENCE"), positional);
  assert.deepEqual(await js.query("SELECT UUID_REFERENCE"), named);
  const result = await js.execute("SELECT UUID_REFERENCE");
  assert.deepEqual(result.columns, [
    { length: 0, name: "VALUE", nullable: true, type: "text" },
  ]);

  await Effect.runPromise(
    Effect.gen(function* verifyUuidRows() {
      const sql = yield* SqlClient;
      const statement = sql`SELECT UUID_REFERENCE`;
      assert.deepEqual(yield* statement.values, positional);
      assert.deepEqual(yield* Stream.runCollect(statement.stream), named);
    }).pipe(
      Effect.provide(layer({ ...config, token: Redacted.make(config.token) }))
    )
  );
});

const geoText = [
  ["POINT(1 2)", "SRID=3857;POINT(3 4)"],
  [null, null],
];

const geoBinary = [
  [
    Uint8Array.from(
      Buffer.from("0101000000000000000000f03f0000000000000040", "hex")
    ),
    Uint8Array.from(
      Buffer.from("0101000020110f000000000000000008400000000000001040", "hex")
    ),
  ],
  [null, null],
];

const geoJsonPoint = '{"type":"Point","coordinates":[1,2]}';

const geoFixtures = [
  ["SELECT GEO_TEXT_REFERENCE", geoText],
  ["SELECT GEO_BINARY_REFERENCE", geoBinary],
  [
    "SELECT GEO_OBJECT_TEXT_COMPATIBILITY",
    [
      [geoJsonPoint, geoJsonPoint],
      [null, null],
    ],
  ],
];

test("reads geospatial text and exact WKB and SRID-bearing EWKB; reconciles synthetic GeoJSON metadata", async (context) => {
  const { config } = connectFixture(context);
  const js = await openSession(config);
  context.after(() => js.close());

  await Promise.all(
    geoFixtures.map(async ([statement, rows], index) => {
      assert.deepEqual(await js.queryValues(statement), rows);
      const result = await js.execute(statement);
      assert.deepEqual(
        result.columns.map(({ extTypeName, type }) => [extTypeName, type]),
        ["GEOGRAPHY", "GEOMETRY"].map((domain) => [
          domain,
          ["text", "binary", "object"][index],
        ])
      );
    })
  );

  await Effect.runPromise(
    Effect.gen(function* verifyGeoRows() {
      const sql = yield* SqlClient;

      for (const [statement, rows] of geoFixtures) {
        const named = rows.map(([GEOG, GEOM]) => ({ GEOG, GEOM }));
        assert.deepEqual(
          yield* Stream.runCollect(sql.unsafe(statement).stream),
          named
        );
      }
    }).pipe(
      Effect.provide(layer({ ...config, token: Redacted.make(config.token) }))
    )
  );
});

test("reads native interval counts exactly in months and nanoseconds", async (context) => {
  const { config } = connectFixture(context);

  const positional = [
    ["20", "9007199254740993", "10000000000000000123456"],
    ["-529", "-1", "-10000000000000000123456"],
    ["0", "1234567891", "42"],
    [null, null, null],
  ];

  const named = positional.map(([MONTHS, NANOS, WIDE_NANOS]) => ({
    MONTHS,
    NANOS,
    WIDE_NANOS,
  }));

  const client = await openSession(config);
  context.after(() => client.close());

  assert.deepEqual(await client.query("SELECT INTERVAL_REFERENCE"), named);
  assert.deepEqual(
    await client.queryValues("SELECT INTERVAL_REFERENCE"),
    positional
  );
  assert.deepEqual(
    await client.queryValues("SELECT INTERVAL_JSON"),
    positional
  );

  await Effect.runPromise(
    Effect.gen(function* verifyIntervalRows() {
      const sql = yield* SqlClient;
      const statement = sql`SELECT INTERVAL_REFERENCE`;
      assert.deepEqual(yield* statement.values, positional);
      assert.deepEqual(yield* Stream.runCollect(statement.stream), named);
    }).pipe(
      Effect.provide(layer({ ...config, token: Redacted.make(config.token) }))
    )
  );
});

test("reads connector JSON fragments across signed storage URLs", async (context) => {
  const { config: base } = connectFixture(context);
  const config = { ...base, resultFormat: "json" };

  const positions = [
    [9_007_199_254_740_993n, "inline", true, false],
    [-9_007_199_254_740_997n, '雪, [brackets] and "quotes"', false, true],
    [null, null, null, null],
    [0n, "last\nline", true, false],
  ];

  const names = positions.map(([N, LABEL, NUMERIC_FLAG, TEXT_FLAG]) => ({
    LABEL,
    N,
    NUMERIC_FLAG,
    TEXT_FLAG,
  }));

  const client = await openSession(config);
  context.after(() => client.close());
  const query = "SELECT REMOTE_JSON";

  assert.deepEqual(await client.query(query), names);
  assert.deepEqual(await client.queryValues(query), positions);
  const iterated = [];

  for await (const row of client.stream(query)) {
    iterated.push(row);

    if (iterated.length === 2) {
      break;
    }
  }

  assert.deepEqual(iterated, names.slice(0, 2));
  await assert.rejects(client.query("SELECT REMOTE_JSON_SHORT"), {
    kind: "protocol",
    name: "SessionError",
    operation: "decode",
    queryId: "remote_json_short",
  });
  await assert.rejects(
    client.streamArrowIpc(query)[Symbol.asyncIterator]().next(),
    /JSON instead of Arrow IPC/u
  );

  await Effect.runPromise(
    Effect.gen(function* verifyRemoteJson() {
      const sql = yield* SqlClient;
      const statement = sql`SELECT REMOTE_JSON`;
      assert.deepEqual(yield* statement.values, positions);
      assert.deepEqual(yield* Stream.runCollect(statement.stream), names);
    }).pipe(
      Effect.provide(layer({ ...config, token: Redacted.make(config.token) }))
    )
  );
});

test("does not replay an expired submission that already has a query ID", async (context) => {
  const { config } = connectFixture(context);
  const client = await openSession(config);
  context.after(() => client.close());
  await assert.rejects(client.query("SELECT AMBIGUOUS"), { code: "390112" });
});

test("cancels by submission UUID while the backend withholds acknowledgement", async (context) => {
  const { config, nativeFetch, snowflake } = connectFixture(context);
  const client = await openSession(config);
  context.after(() => client.close());
  const abort = new AbortController();

  const rejection = assert.rejects(
    client.query("SELECT CANCEL_EARLY_JS", undefined, { signal: abort.signal }),
    { name: "AbortError" }
  );

  try {
    await waitForPendingPoll(
      nativeFetch,
      snowflake,
      "SELECT CANCEL_EARLY_JS",
      "__submission"
    );
  } finally {
    abort.abort();
    await rejection;
  }

  await Effect.runPromise(
    Effect.gen(function* cancelSubmittedEffectQuery() {
      const sql = yield* SqlClient;

      const executing = yield* Effect.forkChild(
        sql`SELECT CANCEL_EARLY_EFFECT`
      );

      yield* Effect.tryPromise(() =>
        waitForPendingPoll(
          nativeFetch,
          snowflake,
          "SELECT CANCEL_EARLY_EFFECT",
          "__submission"
        )
      );
      yield* Fiber.interrupt(executing);
    }).pipe(
      Effect.provide(layer({ ...config, token: Redacted.make(config.token) }))
    )
  );
});

test("polls pending Arrow on both public paths and cancels an interrupted poll", async (context) => {
  const { config, nativeFetch, snowflake } = connectFixture(context);
  const client = await openSession(config);
  context.after(() => client.close());

  const named = expected.map(([D, T, NTZ, LTZ, TZ]) => ({
    D,
    LTZ,
    NTZ,
    T,
    TZ,
  }));

  await Effect.runPromise(
    Effect.gen(function* streamPendingInline() {
      const sql = yield* SqlClient;
      assert.deepEqual(
        yield* Stream.runCollect(sql`SELECT DELAYED_INLINE`.stream),
        named
      );
      const executing = yield* Effect.forkChild(sql`SELECT CANCEL_EFFECT`);
      yield* Effect.tryPromise(() =>
        waitForPendingPoll(nativeFetch, snowflake, "abort-effect")
      );
      yield* Fiber.interrupt(executing);
    }).pipe(
      Effect.provide(layer({ ...config, token: Redacted.make(config.token) }))
    )
  );
  assert.deepEqual(
    await Array.fromAsync(client.streamValues("SELECT DELAYED_EXTERNAL")),
    expected
  );

  const abort = new AbortController();

  const rejection = assert.rejects(
    client.query("SELECT CANCEL_JS", undefined, { signal: abort.signal }),
    { name: "AbortError" }
  );

  try {
    await waitForPendingPoll(nativeFetch, snowflake, "abort-js");
  } finally {
    abort.abort();
    await rejection;
  }

  await client.close();
});
