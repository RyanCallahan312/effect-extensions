import { inspect } from "node:util";

import { AdbcError } from "@apache-arrow/adbc-driver-manager/dist/error.js";
import { Cause } from "effect";
import {
  AuthenticationError,
  AuthorizationError,
  ConnectionError,
  ConstraintError,
  isSqlError,
  LockTimeoutError,
  SerializationError,
  SqlSyntaxError,
  StatementTimeoutError,
  UniqueViolation,
  UnknownError,
} from "effect/sql/SqlError";
import type { SqlError } from "effect/sql/SqlError";
import { describe, expect, it } from "vitest";

import {
  classifyError,
  driverError,
  outcomeUnknown,
} from "../src/internal/sql-error.ts";
import { SnowflakeOperation } from "../src/operations.ts";
import { fromNativeFailure, SnowflakeError } from "../src/snowflake-error.ts";

const secret = "SELECT * FROM payroll WHERE ssn = '123-45-6789' -- hunter2";

interface Signals {
  readonly code?: string;
  readonly sqlState?: string;
  readonly vendorCode?: number;
}

/** Shaped like the binding's rejection: message carries the native text. */
const native = (signals: Signals) =>
  new AdbcError(
    secret,
    signals.code ?? "Internal",
    signals.vendorCode,
    signals.sqlState
  );

type Reason =
  | typeof AuthenticationError
  | typeof AuthorizationError
  | typeof ConnectionError
  | typeof ConstraintError
  | typeof LockTimeoutError
  | typeof SerializationError
  | typeof SqlSyntaxError
  | typeof StatementTimeoutError
  | typeof UniqueViolation
  | typeof UnknownError;

type Row = readonly [
  name: string,
  signals: Signals,
  reason: Reason,
  retryable: boolean,
];

const rows: readonly Row[] = [
  // Vendor codes (verified Snowflake / gosnowflake numbers).
  [
    "syntax error",
    { sqlState: "42000", vendorCode: 1003 },
    SqlSyntaxError,
    false,
  ],
  [
    "invalid identifier",
    { sqlState: "42000", vendorCode: 904 },
    SqlSyntaxError,
    false,
  ],
  [
    "table missing",
    { sqlState: "42S02", vendorCode: 2003 },
    SqlSyntaxError,
    false,
  ],
  [
    "stage missing",
    { sqlState: "02000", vendorCode: 2003 },
    SqlSyntaxError,
    false,
  ],
  [
    "object unusable",
    { sqlState: "02000", vendorCode: 2043 },
    SqlSyntaxError,
    false,
  ],
  [
    "insufficient privileges",
    { sqlState: "42501", vendorCode: 3001 },
    AuthorizationError,
    false,
  ],
  [
    "no active warehouse",
    { sqlState: "57P03", vendorCode: 606 },
    UnknownError,
    false,
  ],
  [
    "execution canceled",
    { sqlState: "57014", vendorCode: 604 },
    StatementTimeoutError,
    true,
  ],
  [
    "statement timeout",
    { sqlState: "57014", vendorCode: 630 },
    StatementTimeoutError,
    true,
  ],
  [
    "statement timeout, no SQLSTATE",
    { vendorCode: 630 },
    StatementTimeoutError,
    true,
  ],
  [
    "lock waiter limit",
    { sqlState: "57014", vendorCode: 625 },
    LockTimeoutError,
    true,
  ],
  [
    "NOT NULL violation",
    { sqlState: "22000", vendorCode: 100_072 },
    ConstraintError,
    false,
  ],
  [
    "division by zero",
    { sqlState: "22012", vendorCode: 100_051 },
    UnknownError,
    false,
  ],
  [
    "wrong password",
    { sqlState: "08004", vendorCode: 390_100 },
    AuthenticationError,
    false,
  ],
  [
    "JWT invalid as 08001",
    { sqlState: "08001", vendorCode: 390_144 },
    AuthenticationError,
    false,
  ],
  [
    "JWT invalid as 08006",
    { sqlState: "08006", vendorCode: 390_144 },
    AuthenticationError,
    false,
  ],
  ["JWT expired", { vendorCode: 394_303 }, AuthenticationError, false],
  [
    "OAuth token expired",
    { sqlState: "08004", vendorCode: 390_318 },
    AuthenticationError,
    false,
  ],
  [
    "role missing",
    { sqlState: "08004", vendorCode: 390_189 },
    AuthorizationError,
    false,
  ],
  [
    "master token expired",
    { sqlState: "08001", vendorCode: 390_114 },
    ConnectionError,
    true,
  ],
  ["session gone", { vendorCode: 390_111 }, ConnectionError, true],
  // gosnowflake client errors classified by the SQLSTATE they carry.
  [
    "service unavailable",
    { sqlState: "08001", vendorCode: 260_007 },
    ConnectionError,
    true,
  ],
  [
    "HTTP 401/403 at login",
    { sqlState: "08004", vendorCode: 260_008 },
    AuthenticationError,
    false,
  ],
  [
    "auth failed",
    { sqlState: "08004", vendorCode: 261_004 },
    AuthenticationError,
    false,
  ],
  [
    "POST failed",
    { sqlState: "08006", vendorCode: 261_000 },
    ConnectionError,
    true,
  ],
  [
    "chunk download failed",
    { sqlState: "08006", vendorCode: 262_000 },
    ConnectionError,
    true,
  ],
  [
    "bad timestamp from server",
    { sqlState: "22007", vendorCode: 268_000 },
    UnknownError,
    false,
  ],
  [
    "password empty, no SQLSTATE",
    { code: "IO", vendorCode: 260_002 },
    UnknownError,
    false,
  ],
  // SQLSTATE alone, exact code then class.
  ["connection failure", { sqlState: "08006" }, ConnectionError, true],
  ["connection rejected", { sqlState: "08004" }, AuthenticationError, false],
  ["data exception", { sqlState: "22003" }, UnknownError, false],
  ["unique violation", { sqlState: "23505" }, UniqueViolation, false],
  ["foreign key violation", { sqlState: "23503" }, ConstraintError, false],
  ["invalid authorization", { sqlState: "28000" }, AuthenticationError, false],
  ["serialization failure", { sqlState: "40001" }, SerializationError, true],
  ["other rollback", { sqlState: "40000" }, UnknownError, false],
  ["insufficient privilege", { sqlState: "42501" }, AuthorizationError, false],
  ["already exists", { sqlState: "42710" }, SqlSyntaxError, false],
  ["query canceled", { sqlState: "57014" }, StatementTimeoutError, true],
  ["cannot connect now", { sqlState: "57P03" }, UnknownError, false],
  ["feature not supported", { sqlState: "0A000" }, UnknownError, false],
  ["internal", { sqlState: "XX000" }, UnknownError, false],
  ["ODBC general", { sqlState: "HY000" }, UnknownError, false],
  [
    "SQLSTATE beats ADBC status",
    { code: "IO", sqlState: "42000" },
    SqlSyntaxError,
    false,
  ],
  [
    "SQLSTATE beats fallback",
    { code: "Internal", sqlState: "22018" },
    UnknownError,
    false,
  ],
  // ADBC status alone.
  ["IO", { code: "IO" }, ConnectionError, true],
  ["Timeout", { code: "Timeout" }, StatementTimeoutError, true],
  ["Unauthenticated", { code: "Unauthenticated" }, AuthenticationError, false],
  ["Unauthorized", { code: "Unauthorized" }, AuthorizationError, false],
  ["Cancelled", { code: "Cancelled" }, UnknownError, false],
  ["AlreadyExists", { code: "AlreadyExists" }, SqlSyntaxError, false],
  ["NotFound", { code: "NotFound" }, SqlSyntaxError, false],
  ["Integrity", { code: "Integrity" }, ConstraintError, false],
  ["InvalidArguments", { code: "InvalidArguments" }, UnknownError, false],
  ["InvalidState", { code: "InvalidState" }, UnknownError, false],
  ["InvalidData", { code: "InvalidData" }, UnknownError, false],
  ["NotImplemented", { code: "NotImplemented" }, UnknownError, false],
  ["Internal falls back", { code: "Internal" }, UnknownError, false],
  ["Unknown falls back", { code: "Unknown" }, UnknownError, false],
];

describe("Snowflake SqlError classification", () => {
  it.each(rows)("%s", (_name, signals, reason, retryable) => {
    const error = classifyError(native(signals), SnowflakeOperation.Query);
    expect(isSqlError(error)).toBe(true);
    expect(error.reason).toBeInstanceOf(reason);
    expect(error.isRetryable).toBe(retryable);
    expect(error.reason.operation).toBe("query");
    expect(error.message).toBe("Snowflake query failed");
    expect(error.reason.cause).toBeInstanceOf(SnowflakeError);
  });

  it("names no constraint for unique violations", () => {
    const { reason } = classifyError(native({ sqlState: "23505" }), "execute");
    expect(reason).toBeInstanceOf(UniqueViolation);
    expect(reason).toMatchObject({ constraint: "unknown" });
  });

  it("keeps the validated signals on the sanitized cause", () => {
    const { reason } = classifyError(
      native({ code: "IO", sqlState: "08006", vendorCode: 261_000 }),
      SnowflakeOperation.Execute
    );

    expect(reason.cause).toStrictEqual(
      new SnowflakeError({
        code: "IO",
        message: "Snowflake execute failed",
        operation: "execute",
        sqlState: "08006",
        vendorCode: 261_000,
      })
    );
  });

  it("uses the fallback only when no signal decides", () => {
    const connect = { fallback: "connection" } as const;

    const open = (signals: Signals) =>
      classifyError(native(signals), SnowflakeOperation.Connect, connect);

    expect(open({ code: "Internal" }).reason).toBeInstanceOf(ConnectionError);
    expect(open({ code: "UNKNOWN" }).reason).toBeInstanceOf(ConnectionError);
    expect(
      classifyError(new Error(secret), "connect", connect).reason
    ).toBeInstanceOf(ConnectionError);
    expect(open({ code: "InvalidArguments" }).reason).toBeInstanceOf(
      UnknownError
    );
    expect(open({ sqlState: "08004" }).reason).toBeInstanceOf(
      AuthenticationError
    );
    expect(open({ sqlState: "22000" }).reason).toBeInstanceOf(UnknownError);
    expect(open({ vendorCode: 260_000 }).reason).toBeInstanceOf(UnknownError);
  });

  it("builds driver-originated errors without a native failure", () => {
    const closed = driverError(SnowflakeOperation.Closed, "unknown");
    expect(closed.reason).toBeInstanceOf(UnknownError);
    expect(closed.isRetryable).toBe(false);
    expect(closed.reason.operation).toBe("closed");
    expect(closed.reason.cause).toStrictEqual(
      new SnowflakeError({
        message: "Snowflake closed failed",
        operation: "closed",
      })
    );
    const busy = driverError(SnowflakeOperation.Connect, "connection");
    expect(busy.reason).toBeInstanceOf(ConnectionError);
    expect(busy.isRetryable).toBe(true);
  });
});

type CommitRow = readonly [name: string, error: () => SqlError];

const commitFailure = (signals: Signals) => () =>
  classifyError(native(signals), SnowflakeOperation.TransactionCommit);

// Every one of these would be retryable or otherwise misleading as a COMMIT
// outcome; none may be reported as anything but UnknownError.
const commitRows: readonly CommitRow[] = [
  ["IO (ConnectionError)", commitFailure({ code: "IO" })],
  ["08006 (ConnectionError)", commitFailure({ sqlState: "08006" })],
  ["390114 session expired", commitFailure({ vendorCode: 390_114 })],
  [
    "604/57014 (StatementTimeoutError)",
    commitFailure({ sqlState: "57014", vendorCode: 604 }),
  ],
  [
    "625/57014 (LockTimeoutError)",
    commitFailure({ sqlState: "57014", vendorCode: 625 }),
  ],
  ["40001 (SerializationError)", commitFailure({ sqlState: "40001" })],
  ["23505 (UniqueViolation)", commitFailure({ sqlState: "23505" })],
  ["Timeout status", commitFailure({ code: "Timeout" })],
  ["no signal", commitFailure({ code: "Internal" })],
  [
    "closed by shutdown",
    () => driverError(SnowflakeOperation.Closed, "unknown"),
  ],
  [
    "busy (driver ConnectionError)",
    () => driverError(SnowflakeOperation.PoolAcquire, "connection"),
  ],
];

describe("COMMIT failures have an unknown outcome", () => {
  it.each(commitRows)("%s", (_name, make) => {
    const original = make();

    const error = outcomeUnknown(
      original,
      SnowflakeOperation.TransactionCommit
    );

    expect(error.reason).toBeInstanceOf(UnknownError);
    expect(error.isRetryable).toBe(false);
    expect(error.reason.operation).toBe("transaction.commit");
    expect(error.message).toBe("Snowflake transaction.commit failed");
    // The sanitized cause, with every signal, is kept as it was.
    expect(error.reason.cause).toBe(original.reason.cause);
  });

  it("keeps SQLSTATE, vendor code and ADBC status on the cause", () => {
    const error = outcomeUnknown(
      commitFailure({ code: "IO", sqlState: "08006", vendorCode: 261_000 })(),
      SnowflakeOperation.TransactionCommit
    );

    expect(error.reason.cause).toStrictEqual(
      new SnowflakeError({
        code: "IO",
        message: "Snowflake transaction.commit failed",
        operation: "transaction.commit",
        sqlState: "08006",
        vendorCode: 261_000,
      })
    );
  });

  it("keeps a raw cause when exposeRawCause is set", () => {
    const raw = native({ code: "IO" });

    const error = outcomeUnknown(
      classifyError(raw, SnowflakeOperation.TransactionCommit, {
        exposeRawCause: true,
      }),
      SnowflakeOperation.TransactionCommit
    );

    expect(error.reason.cause).toBe(raw);
  });
});

const renderings = (value: SqlError) => [
  JSON.stringify(value),
  String(value),
  inspect(value, { depth: Number.POSITIVE_INFINITY, showHidden: true }),
  Cause.pretty(Cause.fail(value)),
];

describe("Snowflake SqlError sanitization", () => {
  const hostile = () =>
    Object.assign(
      native({ code: "IO", sqlState: "08006", vendorCode: 261_000 }),
      {
        bindValues: [secret],
        cause: new Error(secret),
        query: secret,
        stack: `Error: ${secret}\n    at secret (${secret})`,
      }
    );

  it("never renders native messages, stacks, extra properties, or SQL", () => {
    const error = classifyError(hostile(), SnowflakeOperation.Query);

    for (const rendering of renderings(error)) {
      expect(rendering).not.toContain("123-45-6789");
      expect(rendering).not.toContain("hunter2");
      expect(rendering).not.toContain("payroll");
    }

    expect(renderings(error).join("\n")).toContain("08006");
  });

  it("exposes the raw failure only when opted in", () => {
    const raw = hostile();

    const error = classifyError(raw, SnowflakeOperation.Query, {
      exposeRawCause: true,
    });

    expect(error.reason).toBeInstanceOf(ConnectionError);
    expect(error.reason.cause).toBe(raw);
    expect(error.message).toBe("Snowflake query failed");
  });

  const hostileInputs: readonly (readonly [string, unknown])[] = [
    ["string", secret],
    ["number", 42],
    ["null", null],
    ["undefined", undefined],
    ["symbol", Symbol(secret)],
    ["bare object", { message: secret }],
    ["free-text SQLSTATE", { sqlState: secret }],
    ["lowercase SQLSTATE", { sqlState: "42s02" }],
    ["long SQLSTATE", { sqlState: "4200000" }],
    ["unset SQLSTATE", { sqlState: "00000" }],
    ["SQLSTATE object", { sqlState: { toString: () => "42000" } }],
    ["fractional vendorCode", { vendorCode: 1003.5 }],
    ["string vendorCode", { vendorCode: "1003" }],
    ["unsafe vendorCode", { vendorCode: 2 ** 60 }],
    ["NaN vendorCode", { vendorCode: Number.NaN }],
    ["zero vendorCode", { vendorCode: 0 }],
    ["free-text code", { code: secret }],
    ["C-style code", { code: "INVALID_ARGUMENT" }],
  ];

  it.each(hostileInputs)("drops %s signals", (_name, input) => {
    const sanitized = fromNativeFailure(input, SnowflakeOperation.Query);
    expect(sanitized).toStrictEqual(
      new SnowflakeError({
        message: "Snowflake query failed",
        operation: "query",
      })
    );
    const error = classifyError(input, SnowflakeOperation.Query);
    expect(error.reason).toBeInstanceOf(UnknownError);

    for (const rendering of renderings(error)) {
      expect(rendering).not.toContain("hunter2");
    }
  });

  it("never invokes getters and ignores throwing descriptor traps", () => {
    let reads = 0;

    const getter = Object.defineProperty({}, "sqlState", {
      get: () => {
        reads += 1;

        return "08006";
      },
    });

    const trap = new Proxy(
      {},
      {
        getOwnPropertyDescriptor: () => {
          throw new Error(secret);
        },
      }
    );

    const inherited = Object.create({ vendorCode: 390_100 });

    const { proxy, revoke } = Proxy.revocable({}, {});

    revoke();

    for (const input of [getter, trap, inherited, proxy]) {
      expect(classifyError(input, "query").reason).toBeInstanceOf(UnknownError);
    }

    expect(reads).toBe(0);
  });

  it("keeps valid signals even when another descriptor trap throws", () => {
    const input = new Proxy(
      { sqlState: "08006" },
      {
        get: () => {
          throw new Error(secret);
        },
        getOwnPropertyDescriptor: (target, key) => {
          if (key === "code") {
            throw new Error(secret);
          }

          return Reflect.getOwnPropertyDescriptor(target, key);
        },
      }
    );

    const error = classifyError(input, "query");

    expect(error.reason).toBeInstanceOf(ConnectionError);
    expect(error.reason.cause).toStrictEqual(
      new SnowflakeError({
        message: "Snowflake query failed",
        operation: "query",
        sqlState: "08006",
      })
    );
  });
});
