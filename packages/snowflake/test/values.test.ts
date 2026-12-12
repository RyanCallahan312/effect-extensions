import assert from "node:assert/strict";
import { test } from "node:test";
import { runInNewContext } from "node:vm";

import { Effect } from "effect";

import {
  decodeSnowflakeRows,
  encodeSnowflakeBindings,
  prepareSnowflakeRowDecoder,
  SnowflakeValueError,
} from "../src/values.ts";

test("validates exact numeric precision and scale before conversion", () => {
  const columns = [
    { name: "N", precision: 2, scale: 0, type: "NUMBER" },
    { name: "D", precision: 3, scale: 2, type: "DECIMAL" },
    { name: "F", precision: 2, scale: 2, type: "NUMERIC" },
  ];

  assert.deepEqual(
    Effect.runSync(
      decodeSnowflakeRows(columns, [["-0099", "09.0", "0.01"]], "array")
    ),
    [[-99n, "09.0", "0.01"]]
  );

  for (const [index, row] of [
    [0, ["123", null, null]],
    [1, [null, "0.1111", null]],
    [1, [null, "10", null]],
    [2, [null, null, "1.00"]],
  ] as const) {
    const error = Effect.runSync(
      Effect.flip(decodeSnowflakeRows(columns, [row]))
    );

    assert.equal(error.columnIndex, index);
    assert.equal(error.decodeSource, "wire");
  }
});

test("requires dense bindings and sanitizes throwing properties", () => {
  const sparse = [1, 2];
  Reflect.deleteProperty(sparse, 1);
  const getter = [1, 2];
  Object.defineProperty(getter, 1, {
    get() {
      throw new Error("private");
    },
  });

  for (const value of [sparse, getter]) {
    const error = Effect.runSync(Effect.flip(encodeSnowflakeBindings(value)));
    assert.equal(error.parameterIndex, 1);
    assert.doesNotMatch(JSON.stringify(error), /private/u);
  }
});

const reject = () => Promise.reject(new Error("private"));

test("observes rejected name and codec-selector promises", () => {
  const columns = [{ name: "N", type: "text" }];

  for (const invalid of [
    // @ts-expect-error Untyped name transform.
    prepareSnowflakeRowDecoder(columns, "object", reject),
    // @ts-expect-error Untyped selector.
    prepareSnowflakeRowDecoder(columns, "object", undefined, reject),
  ]) {
    const error = Effect.runSync(Effect.flip(invalid));
    assert.equal(error.columnIndex, 0);
    assert.doesNotMatch(JSON.stringify(error), /private/u);
  }
});

test("decodes SQL API rows without losing integer, decimal, or timestamp precision", () => {
  const columns = [
    { name: "INT", precision: 38, scale: 0, type: "fixed" },
    { name: "DECIMAL", scale: 3, type: "fixed" },
    { name: "DECFLOAT", type: "decfloat" },
    { name: "TZ", type: "timestamp_tz" },
    { name: "DATE", type: "date" },
    { name: "TIME", type: "time" },
    { name: "VARIANT", type: "variant" },
    { name: "SQL_NULL", type: "variant" },
    { name: "JSON_NULL", type: "variant" },
    { name: "REAL", type: "real" },
    { name: "BOOLEAN", type: "boolean" },
    { name: "BYTES", type: "binary" },
    { name: "__proto__", type: "text" },
  ];

  const rows = Effect.runSync(
    decodeSnowflakeRows(columns, [
      [
        "99999999999999999999999999999999999999",
        "9007199254740992.010",
        "1.234567890123456789e-300",
        "-0.000000001 1500",
        "-1",
        "86399.999999999",
        '{"integer":123456789123456789123456789}',
        null,
        "null",
        "-0",
        "false",
        "00FF",
        "own property",
      ],
    ])
  );

  assert.deepEqual(rows, [
    {
      BOOLEAN: false,
      BYTES: new Uint8Array([0, 255]),
      DATE: "-1",
      DECFLOAT: "1.234567890123456789e-300",
      DECIMAL: "9007199254740992.010",
      INT: 99_999_999_999_999_999_999_999_999_999_999_999_999n,
      JSON_NULL: "null",
      REAL: -0,
      SQL_NULL: null,
      TIME: "86399.999999999",
      TZ: "-0.000000001 1500",
      VARIANT: '{"integer":123456789123456789123456789}',
      ["__proto__"]: "own property",
    },
  ]);
  assert.equal(Object.getPrototypeOf(rows[0]), Object.prototype);
});

test("positional rows retain duplicate column names and object decoding reports their position", () => {
  const columns = [
    { name: "A", type: "text" },
    { name: "A", scale: 0, type: "fixed" },
  ];

  const rows = [["first", "2"]];
  assert.deepEqual(
    Effect.runSync(decodeSnowflakeRows(columns, rows, "array")),
    [["first", 2n]]
  );

  const failure = Effect.runSync(
    Effect.flip(decodeSnowflakeRows(columns, rows))
  );

  assert.ok(failure instanceof SnowflakeValueError);
  assert.equal(failure.columnIndex, 1);
});

test("keeps connector interval result counts as exact strings and preserves SQL NULL", () => {
  const columns = [
    { name: "YM", precision: 9, scale: 2, type: "interval_year_month" },
    { name: "DT", precision: 153, scale: 9, type: "INTERVAL_DAY_TIME" },
  ];

  const counts = [
    ["-25", "-1066666582923123456789"],
    ["0", "1"],
    [null, null],
  ] as const;

  assert.deepEqual(
    Effect.runSync(decodeSnowflakeRows(columns, counts, "array")),
    counts
  );
  assert.deepEqual(
    Effect.runSync(decodeSnowflakeRows(columns, counts)),
    counts.map(([ym, dt]) => ({ DT: dt, YM: ym }))
  );
});

test("a prepared decoder maps names once and preserves exact types across partitions", () => {
  const columns = Object.freeze([
    Object.freeze({ name: "ID", precision: 38, scale: 0, type: "FIXED" }),
    Object.freeze({ name: "AMOUNT", scale: 4, type: "FIXED" }),
    Object.freeze({ name: "PROTOTYPE", type: "TEXT" }),
  ]);

  const mapped: string[] = [];

  const decode = Effect.runSync(
    prepareSnowflakeRowDecoder(columns, "object", (name) => {
      mapped.push(name);

      return name === "PROTOTYPE" ? "__proto__" : name.toLowerCase();
    })
  );

  assert.deepEqual(Effect.runSync(decode([])), []);

  const first = Effect.runSync(
    decode([["99999999999999999999999999999999999999", "123.4500", "first"]])
  );

  assert.deepEqual(first, [
    {
      ["__proto__"]: "first",
      amount: "123.4500",
      id: 99_999_999_999_999_999_999_999_999_999_999_999_999n,
    },
  ]);
  assert.ok(Object.hasOwn(first[0] ?? {}, "__proto__"));
  assert.equal(Object.getPrototypeOf(first[0]), Object.prototype);
  assert.deepEqual(Effect.runSync(decode([["-1", null, "second"]])), [
    { ["__proto__"]: "second", amount: null, id: -1n },
  ]);
  assert.deepEqual(mapped, ["ID", "AMOUNT", "PROTOTYPE"]);
  assert.deepEqual(
    columns.map(({ name }) => name),
    mapped
  );
});

test("normalizes mapper failures and name collisions during preparation", () => {
  const columns = [
    { name: "private_name", type: "TEXT" },
    { name: "PRIVATE_NAME", type: "TEXT" },
  ] as const;

  const duplicated = [columns[0], columns[0]];

  const sourceDuplicate = Effect.runSync(
    Effect.flip(decodeSnowflakeRows(duplicated, []))
  );

  const mappedDuplicate = Effect.runSync(
    Effect.flip(
      prepareSnowflakeRowDecoder(columns, "object", (name) =>
        name.toLowerCase()
      )
    )
  );

  const thrown = Effect.runSync(
    Effect.flip(
      prepareSnowflakeRowDecoder(columns, "object", (name) => {
        if (name === "PRIVATE_NAME") {
          throw new Error("private exception");
        }

        return name;
      })
    )
  );

  // @ts-expect-error Intentionally simulate an invalid JavaScript mapper.
  const invalidMapper: (name: string) => string = () => columns.length;

  const badOutput = Effect.runSync(
    Effect.flip(prepareSnowflakeRowDecoder(columns, "object", invalidMapper))
  );

  for (const failure of [sourceDuplicate, mappedDuplicate, thrown, badOutput]) {
    assert.ok(failure instanceof SnowflakeValueError);
    assert.equal(failure.operation, "decode");
    assert.equal(failure.rowIndex, undefined);
    assert.doesNotMatch(failure.message, /private/iu);
  }

  assert.equal(sourceDuplicate.columnIndex, 1);
  assert.equal(mappedDuplicate.columnIndex, 1);
  assert.equal(thrown.columnIndex, 1);
  assert.equal(badOutput.columnIndex, 0);
});

test("a prepared positional decoder ignores names and never invokes the mapper", () => {
  const columns = [
    { name: "SAME", type: "TEXT" },
    { name: "SAME", scale: 0, type: "FIXED" },
  ];

  const decode = Effect.runSync(
    prepareSnowflakeRowDecoder(columns, "array", () => {
      assert.fail("positional decoding must not map column names");
    })
  );

  assert.deepEqual(Effect.runSync(decode([["first", "42"]])), [["first", 42n]]);
  assert.deepEqual(Effect.runSync(decode([[null, "1"]])), [[null, 1n]]);
});

test("decoding rejects mismatched widths and invalid typed cells without echoing a cell", () => {
  const columns = [{ name: "A", type: "boolean" }];

  const width = Effect.runSync(
    Effect.flip(decodeSnowflakeRows(columns, [["true"], []]))
  );

  assert.equal(width.rowIndex, 1);

  const cell = Effect.runSync(
    Effect.flip(decodeSnowflakeRows(columns, [["private data"]]))
  );

  assert.equal(cell.rowIndex, 0);
  assert.equal(cell.columnIndex, 0);
  assert.doesNotMatch(cell.message, /private data/u);
});

test("reads connector and SQL API boolean encodings while preserving text cells", () => {
  const columns = [
    { name: "FLAG", type: "boolean" },
    { name: "LITERAL", type: "text" },
  ];

  const wire = ["1", "0", "TRUE", "FALSE", "true", "false", null];
  const flags = [true, false, true, false, true, false, null];
  assert.deepEqual(
    Effect.runSync(
      decodeSnowflakeRows(
        columns,
        wire.map((cell) => [cell, cell])
      )
    ),
    wire.map((cell, index) => ({ FLAG: flags[index], LITERAL: cell }))
  );

  for (const cell of ["2", "01", "true ", ""]) {
    const error = Effect.runSync(
      Effect.flip(decodeSnowflakeRows(columns, [[cell, cell]]))
    );

    assert.equal(error.columnIndex, 0);
    assert.equal(error.rowIndex, 0);
  }
});

test("decodes every byte from mixed-case hex and handles empty and null binary cells", () => {
  const columns = [{ name: "BYTES", type: "binary" }];
  const expected = Uint8Array.from({ length: 256 }, (_, index) => index);

  const hex = Array.from(expected, (byte) => {
    const pair = byte.toString(16).padStart(2, "0");

    return byte % 2 === 0 ? pair : pair.toUpperCase();
  }).join("");

  assert.deepEqual(
    Effect.runSync(
      decodeSnowflakeRows(columns, [[hex], [""], [null]], "array")
    ),
    [[expected], [new Uint8Array()], [null]]
  );
});

test("gives each binary cell its own bytes at short and long lengths", () => {
  const columns = [{ name: "BYTES", type: "binary" }];

  for (const length of [1, 31, 32, 256]) {
    const hex = "aB".repeat(length);

    const [first, second] = Effect.runSync(
      decodeSnowflakeRows(columns, [[hex], [hex]], "array")
    );

    const firstBytes = first?.[0];
    const secondBytes = second?.[0];

    assert.ok(firstBytes instanceof Uint8Array);
    assert.ok(secondBytes instanceof Uint8Array);
    assert.notEqual(firstBytes.buffer, secondBytes.buffer);

    firstBytes[0] = 0;
    assert.deepEqual(secondBytes, new Uint8Array(length).fill(0xab));
  }
});

test("rejects malformed binary and exact numeric cells without leaking wire values", () => {
  const invalid = [
    {
      cells: [
        "0",
        "00G0",
        "0ｆ",
        "00\n",
        "0xFF",
        ...["f", "g0", "ｆf", " f", "f\n", "0x"].map(
          (suffix) => "A0".repeat(64) + suffix
        ),
      ],
      column: { name: "V", type: "binary" },
    },
    {
      cells: ["+", "42.0", "0x01", " 1", "1e2"],
      column: { name: "V", scale: 0, type: "fixed" },
    },
    {
      cells: [".", "-.", "1.2.3", "1e2", "NaN"],
      column: { name: "V", scale: 3, type: "fixed" },
    },
  ];

  for (const { cells, column } of invalid) {
    for (const cell of cells) {
      const failure = Effect.runSync(
        Effect.flip(decodeSnowflakeRows([column], [[cell]]))
      );

      assert.equal(failure.operation, "decode");
      assert.equal(failure.rowIndex, 0);
      assert.equal(failure.columnIndex, 0);
      assert.equal(
        failure.message,
        "Snowflake cell does not match its column type."
      );
    }
  }
});

test("encodes supported positional bindings with exact wire values", () => {
  assert.deepEqual(
    Effect.runSync(
      encodeSnowflakeBindings([
        "text",
        true,
        3,
        1.25,
        99_999_999_999_999_999_999n,
        new Uint8Array([0, 255]),
        new Date("1969-12-31T23:59:59.999Z"),
        null,
        { type: "TIMESTAMP_TZ", value: "1616173619123456789 960" },
        { type: "DECFLOAT", value: "1.23e-40" },
      ])
    ),
    {
      "1": { type: "TEXT", value: "text" },
      "10": { type: "DECFLOAT", value: "1.23e-40" },
      "2": { type: "BOOLEAN", value: "true" },
      "3": { type: "FIXED", value: "3" },
      "4": { type: "REAL", value: "1.25" },
      "5": { type: "FIXED", value: "99999999999999999999" },
      "6": { type: "BINARY", value: "00ff" },
      "7": { type: "TIMESTAMP_NTZ", value: "-1000000" },
      "8": { type: "TEXT", value: null },
      "9": { type: "TIMESTAMP_TZ", value: "1616173619123456789 960" },
    }
  );
});

test("binding rejects unsupported values and unsafe integers without echoing a parameter", () => {
  for (const invalid of [
    undefined,
    Infinity,
    Number.NaN,
    new Date(Number.NaN),
    2 ** 53,
    { secret: "private data" },
  ]) {
    const failure = Effect.runSync(
      Effect.flip(encodeSnowflakeBindings(["first", invalid]))
    );

    assert.equal(failure.operation, "bind");
    assert.equal(failure.parameterIndex, 1);
    assert.doesNotMatch(failure.message, /private data/u);
  }
});

test("snapshots explicit bindings once and reports throwing property access as a bind error", () => {
  let reads = 0;

  const binding = {
    type: "FIXED",
    get value() {
      reads += 1;

      return reads === 1 ? "123" : "unexpected";
    },
  };

  const revoked = Proxy.revocable({}, {});
  revoked.revoke();

  assert.deepEqual(Effect.runSync(encodeSnowflakeBindings([binding])), {
    "1": { type: "FIXED", value: "123" },
  });
  assert.equal(reads, 1);

  for (const input of [
    {
      get type() {
        throw new Error("private getter failure");
      },
      value: "private binding",
    },
    revoked.proxy,
  ]) {
    const error = Effect.runSync(
      Effect.flip(encodeSnowflakeBindings([1n, input]))
    );

    assert.equal(error.parameterIndex, 1);
    assert.equal(error.operation, "bind");
    assert.doesNotMatch(JSON.stringify(error), /private/u);
  }
});

test("encodes bytes and dates across realms while rejecting other views and invalid dates", () => {
  const bytes: unknown = runInNewContext("new Uint8Array([128, 254])");
  const date: unknown = runInNewContext("new Date(5)");

  const wrongView: unknown = runInNewContext(
    "new Uint8ClampedArray([128, 254])"
  );

  const invalidDate: unknown = runInNewContext("new Date(NaN)");

  assert.deepEqual(Effect.runSync(encodeSnowflakeBindings([bytes, date])), {
    "1": { type: "BINARY", value: "80fe" },
    "2": { type: "TIMESTAMP_NTZ", value: "5000000" },
  });

  for (const value of [wrongView, invalidDate]) {
    const failure = Effect.runSync(
      Effect.flip(encodeSnowflakeBindings([value]))
    );

    assert.equal(failure.parameterIndex, 0);
  }
});

test("distinguishes detached binary from empty binary and checks a Date's internal value", () => {
  const detached = new Uint8Array([9, 4]);
  structuredClone(detached.buffer, { transfer: [detached.buffer] });
  const date = new Date(12);
  Object.defineProperty(date, Symbol.toStringTag, { value: "Custom" });

  assert.deepEqual(
    Effect.runSync(encodeSnowflakeBindings([new Uint8Array(), date])),
    {
      "1": { type: "BINARY", value: "" },
      "2": { type: "TIMESTAMP_NTZ", value: "12000000" },
    }
  );

  for (const value of [
    detached,
    { [Symbol.toStringTag]: "Date" },
    Symbol("invalid"),
  ]) {
    const error = Effect.runSync(Effect.flip(encodeSnowflakeBindings([value])));
    assert.equal(error.parameterIndex, 0);
    assert.equal(error.operation, "bind");
  }
});
