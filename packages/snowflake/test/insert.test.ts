import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect } from "effect";

import { prepareArrayInsert, prepareInsert } from "../src/insert.ts";
import type { SnowflakeInsert } from "../src/insert.ts";

const basic = {
  columns: ["VALUE"],
  rows: [[1n]],
  table: ["TARGET"],
} as const satisfies SnowflakeInsert;

const nonString = (): string => JSON.parse("42");

test("checks all widths and request bounds before encoding an insert", () => {
  const wide = {
    ...basic,
    columns: ["A", "B", "C", "D", "E", "F"],
    rows: Array.from({ length: 166_667 }, () => [1, 2, 3, 4, 5, 6]),
  };

  const value = "a".repeat(1024 * 1024);
  const large = { ...basic, rows: Array.from({ length: 129 }, () => [value]) };
  const malformed = { ...basic, rows: [[Number.NaN], [1, 2]] };

  for (const input of [wide, large, malformed]) {
    const errors = Effect.runSync(
      Effect.all([
        Effect.flip(prepareInsert(input)),
        Effect.flip(prepareArrayInsert(input)),
      ])
    );

    for (const error of errors) {
      assert.equal(error.operation, "bind");
      assert.match(
        error.message,
        input === malformed ? /row width/u : /request limit/u
      );
    }
  }
});

test("INSERT budgeting and encoding observe the same cell once", () => {
  for (const array of [false, true]) {
    const row = ["initial"];
    let reads = 0;
    Object.defineProperty(row, 0, {
      get() {
        reads += 1;

        if (reads > 1) {
          throw new Error("private cell");
        }

        return "original";
      },
    });
    const input = { ...basic, rows: [row] };

    const result = array
      ? Effect.runSync(prepareArrayInsert(input))
      : Effect.runSync(prepareInsert(input));

    assert.equal(reads, 1);
    assert.deepEqual(
      result.bindings["1"]?.value,
      array ? ["original"] : "original"
    );

    const error = array
      ? Effect.runSync(Effect.flip(prepareArrayInsert(input)))
      : Effect.runSync(Effect.flip(prepareInsert(input)));

    assert.equal(error.operation, "bind");
    assert.equal(error.rowIndex, 0);
    assert.equal(error.columnIndex, 0);
    assert.doesNotMatch(JSON.stringify(error), /private/u);
  }
});

test("observes rejected async INSERT name transforms", () => {
  const error = Effect.runSync(
    Effect.flip(
      // @ts-expect-error JavaScript callbacks can return a rejected promise.
      prepareInsert(basic, () => Promise.reject(new Error("private")))
    )
  );

  assert.match(error.message, /transform failed/u);
});

test("quotes each identifier independently and binds every cell in row order", async () => {
  const privateValue = "'); DELETE FROM TARGET; --";

  const insert = await Effect.runPromise(
    prepareInsert({
      columns: ["ID", "id", "A.B"],
      rows: [
        [9_007_199_254_740_993n, privateValue, null],
        [2, false, { type: "FIXED", value: "1.2500" }],
      ],
      table: ["A.B", 'Quoted"Schema', "SensitiveTable"],
    })
  );

  assert.equal(
    insert.statement,
    'INSERT INTO "A.B"."Quoted""Schema"."SensitiveTable" ("ID", "id", "A.B") VALUES (?, ?, ?), (?, ?, ?)'
  );
  assert.deepEqual(insert.bindings, {
    "1": { type: "FIXED", value: "9007199254740993" },
    "2": { type: "TEXT", value: privateValue },
    "3": { type: "TEXT", value: null },
    "4": { type: "FIXED", value: "2" },
    "5": { type: "BOOLEAN", value: "false" },
    "6": { type: "FIXED", value: "1.2500" },
  });
});

test("rejects invalid target dimensions, duplicate columns, and the VALUES row cap", async () => {
  const invalid = [
    { ...basic, table: [] },
    { ...basic, table: ["D", "S", "T", "OTHER"] },
    { ...basic, table: ["", "private_target"] },
    { ...basic, columns: [] },
    { ...basic, columns: ["private_col", "private_col"] },
    { ...basic, rows: [] },
    { ...basic, rows: Array.from({ length: 200_001 }, () => basic.rows[0]) },
    { ...basic, columns: ["🦉".repeat(256)] },
  ] satisfies readonly SnowflakeInsert[];

  const errors = await Effect.runPromise(
    Effect.forEach((input: SnowflakeInsert) =>
      Effect.flip(prepareInsert(input))
    )(invalid)
  );

  for (const error of errors) {
    assert.equal(error.operation, "bind");
    assert.doesNotMatch(JSON.stringify(error), /private/u);
  }

  assert.match(errors[6]?.message ?? "", /200,000/u);
});

test("reports row indexes for mismatched widths and row and column indexes for rejected bindings", async () => {
  const malformed = [1n, 2n];
  Reflect.set(malformed, 1, { type: "private type", value: "private value" });

  const wrongWidth = await Effect.runPromise(
    Effect.flip(prepareInsert({ ...basic, rows: [[1n], [2n, 3n]] }))
  );

  assert.equal(wrongWidth.rowIndex, 1);

  const wrongBinding = await Effect.runPromise(
    Effect.flip(
      prepareInsert({
        ...basic,
        columns: ["A", "B"],
        rows: [[1n, 2n], malformed],
      })
    )
  );

  assert.equal(wrongBinding.rowIndex, 1);
  assert.equal(wrongBinding.columnIndex, 1);
  assert.equal(wrongBinding.parameterIndex, 3);
  assert.doesNotMatch(JSON.stringify(wrongBinding), /private/u);
});

test("scalar and array inserts keep coordinates when explicit binding access throws", async () => {
  const input: SnowflakeInsert = {
    columns: ["A", "B"],
    rows: [
      [1n, 2n],
      [
        3n,
        {
          type: "FIXED",
          get value(): never {
            throw new Error("private explicit binding");
          },
        },
      ],
    ],
    table: ["TARGET"],
  };

  const [scalar, array] = await Effect.runPromise(
    Effect.all([
      Effect.flip(prepareInsert(input)),
      Effect.flip(prepareArrayInsert(input)),
    ])
  );

  for (const [error, parameterIndex] of [
    [scalar, 3],
    [array, 1],
  ] as const) {
    assert.equal(error.rowIndex, 1);
    assert.equal(error.columnIndex, 1);
    assert.equal(error.parameterIndex, parameterIndex);
    assert.doesNotMatch(JSON.stringify(error), /private/u);
  }
});

test("transforms each structured name before quoting without changing the bindings", async () => {
  const input = {
    ...basic,
    table: ["db.with.dot", 'Table"Name'],
  };

  const insert = await Effect.runPromise(
    prepareInsert(input, (name) => `Prefix.${name.toLowerCase()}`)
  );

  assert.equal(
    insert.statement,
    'INSERT INTO "Prefix.db.with.dot"."Prefix.table""name" ("Prefix.value") VALUES (?)'
  );
  assert.deepEqual(insert.bindings, { "1": { type: "FIXED", value: "1" } });
});

test("validates original and transformed names and sanitizes transform failures", async () => {
  const original = {
    ...basic,
    columns: ["Private", "PRIVATE"],
    rows: [[1, 2]],
  };

  const transforms = [
    { fn: (name: string) => name.toUpperCase(), pattern: /unique/u },
    { fn: () => "secret\0", pattern: /valid transformed/u },
    { fn: () => "🦉".repeat(256), pattern: /valid transformed/u },
    { fn: nonString, pattern: /valid transformed/u },
    {
      fn: () => {
        throw new Error("secret callback failure");
      },
      pattern: /transform failed/u,
    },
  ];

  await Promise.all(
    transforms.map(async ({ fn, pattern }) => {
      const error = await Effect.runPromise(
        Effect.flip(prepareInsert(original, fn))
      );

      assert.equal(error.operation, "bind");
      assert.match(error.message, pattern);
      assert.doesNotMatch(JSON.stringify(error), /private|secret/iu);
    })
  );

  let calls = 0;
  const invalid = { ...basic, table: [""] };

  const error = await Effect.runPromise(
    Effect.flip(
      prepareInsert(invalid, () => {
        calls += 1;

        return "valid";
      })
    )
  );

  assert.match(error.message, /table identifier/u);
  assert.equal(calls, 0);
});

test("prepares native array INSERT with exact, independently typed columns", () => {
  const input = {
    columns: ["id", "when", "bytes", "flag", "remaining"],
    rows: [
      [null, new Date(-1), Uint8Array.of(0, 255), true, null],
      [9_007_199_254_740_993n, null, null, false, null],
      [
        { type: "FIXED" as const, value: null },
        null,
        new Uint8Array(0),
        null,
        null,
      ],
    ],
    table: ["db.schema", 'a"b'],
  };

  const actual = Effect.runSync(
    prepareArrayInsert(input, (name) => name.toUpperCase())
  );

  assert.deepEqual(actual, {
    bindings: {
      1: { type: "FIXED", value: [null, "9007199254740993", null] },
      2: { type: "TIMESTAMP_NTZ", value: ["-1000000", null, null] },
      3: { type: "BINARY", value: ["00ff", null, ""] },
      4: { type: "BOOLEAN", value: ["true", "false", null] },
      5: { type: "TEXT", value: [null, null, null] },
    },
    statement:
      'INSERT INTO "DB.SCHEMA"."A""B" ("ID", "WHEN", "BYTES", "FLAG", "REMAINING") VALUES (?, ?, ?, ?, ?)',
  });
});

test("rejects incompatible array INSERT element types and reports their ordinals", () => {
  const common = { columns: ["a", "b"], table: ["target"] };

  const bad = [
    [
      [null, null],
      [null, 1n],
      [null, 0.5],
    ],
    [
      [null, { type: "DATE" as const, value: null }],
      [null, null],
      [null, "2020-01-02"],
    ],
  ];

  for (const rows of bad) {
    const error = Effect.runSync(
      Effect.flip(prepareArrayInsert({ ...common, rows }))
    );

    assert.equal(error.rowIndex, 2);
    assert.equal(error.columnIndex, 1);
    assert.equal(error.parameterIndex, 1);
    assert.equal(error.operation, "bind");
    assert.match(error.message, /one type per column/u);
  }

  const width = Effect.runSync(
    Effect.flip(
      prepareArrayInsert({
        ...common,
        rows: [[null, null], [null]],
      })
    )
  );

  assert.equal(width.rowIndex, 1);
  assert.match(width.message, /row width/u);
});
