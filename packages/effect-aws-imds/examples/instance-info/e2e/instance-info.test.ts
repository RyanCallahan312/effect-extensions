import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import { Cause, Duration, Effect, Exit, Schema, Stream } from "effect";
import { FetchHttpClient, HttpClient } from "effect/http";
import { ChildProcess } from "effect/process";

import { identityDocument, startMockImds } from "../mock/mock-imds.ts";
import type { MockImds, MockImdsRequest } from "../mock/mock-imds.ts";

const CLI = fileURLToPath(new URL("../dist/main.js", import.meta.url));
const IDENTITY_DOCUMENT_PATH = "/latest/dynamic/instance-identity/document";
const SPOT_ACTION_PATH = "/latest/meta-data/spot/instance-action";

const Info = Schema.Struct({
  accountId: Schema.String,
  architecture: Schema.String,
  availabilityZone: Schema.String,
  instanceId: Schema.String,
  instanceType: Schema.String,
  launchedAt: Schema.String,
  localIpv4: Schema.String,
  region: Schema.String,
  spotInstanceAction: Schema.NullOr(Schema.String),
});

const Failure = Schema.Struct({
  error: Schema.Literals(["config", "metadata", "token"]),
  message: Schema.String,
  path: Schema.optional(Schema.String),
  status: Schema.optional(Schema.Int),
});

const decodeInfo = Schema.decodeUnknownEffect(Schema.fromJsonString(Info), {
  onExcessProperty: "error",
});

const decodeFailure = Schema.decodeUnknownEffect(
  Schema.fromJsonString(Failure)
);

const expectedInfo = {
  accountId: identityDocument.accountId,
  architecture: identityDocument.architecture,
  availabilityZone: identityDocument.availabilityZone,
  instanceId: identityDocument.instanceId,
  instanceType: identityDocument.instanceType,
  launchedAt: "2026-10-01T08:30:00.000Z",
  localIpv4: identityDocument.privateIp,
  region: identityDocument.region,
  spotInstanceAction: null,
};

// Runs the built CLI as a separate Node process and collects its output.
const runCli = Effect.fnUntraced(
  function* runCli(
    env: Readonly<Record<string, string>>,
    terminateAfter?: Effect.Effect<void>
  ) {
    const child = yield* ChildProcess.make(process.execPath, [CLI], {
      env,
      extendEnv: false,
      forceKillAfter: "1 second",
      stdin: terminateAfter && process.platform === "win32" ? "pipe" : "ignore",
    });

    if (terminateAfter) {
      yield* terminateAfter;
      yield* process.platform === "win32"
        ? Stream.run(Stream.make(Uint8Array.of(1)), child.stdin)
        : child.kill({ killSignal: "SIGTERM" });
    }

    return yield* Effect.all(
      {
        code: child.exitCode,
        stderr: child.stderr.pipe(Stream.decodeText(), Stream.mkString),
        stdout: child.stdout.pipe(Stream.decodeText(), Stream.mkString),
      },
      { concurrency: 3 }
    );
  },
  Effect.scoped,
  Effect.timeout("15 seconds"),
  Effect.provide(NodeServices.layer)
);

const runAgainst = (
  mock: MockImds,
  env: Readonly<Record<string, string>> = {}
) => runCli({ AWS_EC2_METADATA_SERVICE_ENDPOINT: mock.url, ...env });

const count = (requests: readonly MockImdsRequest[], method: string) =>
  requests.filter((request) => request.method === method).length;

describe("instance-info CLI against a mock IMDS", () => {
  it.effect.each(["not JSON", "{}"])(
    "rejects malformed CLI output %j with a typed SchemaError",
    (output) =>
      Effect.gen(function* malformedOutput() {
        expect(
          Schema.isSchemaError(yield* Effect.flip(decodeInfo(output)))
        ).toBe(true);
        expect(
          Schema.isSchemaError(yield* Effect.flip(decodeFailure(output)))
        ).toBe(true);
      })
  );

  it.live("prints instance details using one IMDSv2 session token", () =>
    Effect.gen(function* healthy() {
      const mock = yield* startMockImds("healthy");

      const result = yield* runAgainst(mock);

      expect(result.stderr).toBe("");
      expect(result.code).toBe(0);
      expect(yield* decodeInfo(result.stdout)).toEqual(expectedInfo);

      const [tokenRequest, ...reads] = mock.requests;
      expect(tokenRequest).toEqual({
        method: "PUT",
        path: "/latest/api/token",
        status: 200,
        token: undefined,
        ttl: "21600",
      });
      expect(reads).toHaveLength(5);
      expect(new Set(reads.map((read) => read.token))).toEqual(
        new Set(["mock-token-1"])
      );
      expect(reads).toContainEqual(
        expect.objectContaining({ path: SPOT_ACTION_PATH, status: 404 })
      );
    })
  );

  it.live("retries throttled and unavailable responses", () =>
    Effect.gen(function* flaky() {
      const mock = yield* startMockImds("flaky");

      const result = yield* runAgainst(mock);

      expect(result.code).toBe(0);
      expect(yield* decodeInfo(result.stdout)).toEqual(expectedInfo);
      expect(mock.requests.map((request) => request.status)).toEqual(
        expect.arrayContaining([503, 429])
      );
      expect(count(mock.requests, "PUT")).toBe(2);
      // Five reads plus one retry of the throttled read.
      expect(count(mock.requests, "GET")).toBe(6);
    })
  );

  it.live("retries twice by default when IMDS_RETRIES is unset", () =>
    Effect.gen(function* defaultRetries() {
      const mock = yield* startMockImds("hang");

      const result = yield* runAgainst(mock, {
        IMDS_ATTEMPT_TIMEOUT: "200 millis",
      });

      expect(result.code).toBe(1);
      expect(yield* decodeFailure(result.stderr.trim())).toMatchObject({
        error: "token",
      });
      expect(count(mock.requests, "PUT")).toBe(3);
    })
  );

  it.live(
    "reports invalid configuration as a config error without contacting IMDS",
    () =>
      Effect.gen(function* badConfig() {
        const mock = yield* startMockImds("healthy");

        const result = yield* runAgainst(mock, { IMDS_RETRIES: "lots" });

        expect(result.code).toBe(1);
        expect(result.stdout).toBe("");
        expect(result.stderr.trim().split("\n")).toHaveLength(1);
        const failure = yield* decodeFailure(result.stderr.trim());
        expect(failure.error).toBe("config");
        expect(failure.message).toContain("IMDS_RETRIES");
        expect(mock.requests).toEqual([]);
      })
  );

  it.live("refreshes the session token when IMDS rejects it", () =>
    Effect.gen(function* refresh() {
      const mock = yield* startMockImds("expire-tokens");

      const result = yield* runAgainst(mock);

      expect(result.code).toBe(0);
      expect(yield* decodeInfo(result.stdout)).toEqual(expectedInfo);
      expect(mock.requests).toContainEqual(
        expect.objectContaining({ method: "GET", status: 401 })
      );
      // Two concurrent reads are rejected with the first token; one refresh serves both.
      expect(count(mock.requests, "PUT")).toBe(2);
      expect(count(mock.requests, "GET")).toBe(7);
    })
  );

  it.live("reports an invalid identity document with its path", () =>
    Effect.gen(function* malformed() {
      const mock = yield* startMockImds("malformed");

      const result = yield* runAgainst(mock);

      expect(result.code).toBe(1);
      expect(result.stdout).toBe("");
      expect(yield* decodeFailure(result.stderr.trim())).toMatchObject({
        error: "metadata",
        path: IDENTITY_DOCUMENT_PATH,
      });
    })
  );

  it.live("gives up on an unresponsive IMDS within the attempt budget", () =>
    Effect.gen(function* unresponsive() {
      const mock = yield* startMockImds("hang");

      const [elapsed, result] = yield* Effect.timed(
        runAgainst(mock, {
          IMDS_ATTEMPT_TIMEOUT: "200 millis",
          IMDS_RETRIES: "1",
        })
      );

      expect(result.code).toBe(1);
      expect(yield* decodeFailure(result.stderr.trim())).toMatchObject({
        error: "token",
      });
      expect(mock.requests.map((request) => request.method)).toEqual([
        "PUT",
        "PUT",
      ]);
      expect(Duration.toMillis(elapsed)).toBeLessThan(5000);
    })
  );

  it.live("aborts a stalled IMDS request before exiting on SIGTERM", () =>
    Effect.gen(function* interrupted() {
      const mock = yield* startMockImds("hang");
      const probe = new URL("observe-request-error.mjs", import.meta.url);

      const result = yield* runCli(
        {
          AWS_EC2_METADATA_SERVICE_ENDPOINT: mock.url,
          IMDS_ATTEMPT_TIMEOUT: "1 minute",
          NODE_OPTIONS: `--import=${probe.href}`,
        },
        mock.stalled
      );

      expect(result.code).toBe(130);
      expect(result.stderr.trim()).toBe("request error: AbortError");
      expect(result.stdout).toBe("");
      expect(mock.requests.map((request) => request.method)).toEqual(["PUT"]);
    })
  );

  it.live("fails with a typed token error when no IMDS is listening", () =>
    Effect.gen(function* refused() {
      const { url } = yield* Effect.scoped(startMockImds());

      const result = yield* runCli({
        AWS_EC2_METADATA_SERVICE_ENDPOINT: url,
        IMDS_RETRIES: "0",
      });

      expect(result.code).toBe(1);
      expect(result.stdout).toBe("");
      const failure = yield* decodeFailure(result.stderr.trim());
      expect(failure.error).toBe("token");
      expect(failure).not.toHaveProperty("status");
    })
  );
});

describe("mock IMDS strictness", () => {
  it.live("rejects reads without a session token", () =>
    Effect.gen(function* unauthorized() {
      const mock = yield* startMockImds("healthy");
      const client = HttpClient.withScope(yield* HttpClient.HttpClient);

      const response = yield* client.get(
        `${mock.url}${IDENTITY_DOCUMENT_PATH}`
      );

      expect(response.status).toBe(401);
    }).pipe(Effect.provide(FetchHttpClient.layer))
  );

  it.live("rejects token requests without a valid TTL or behind a proxy", () =>
    Effect.gen(function* invalidTokens() {
      const mock = yield* startMockImds("healthy");
      const client = HttpClient.withScope(yield* HttpClient.HttpClient);
      const tokenUrl = `${mock.url}/latest/api/token`;

      const missingTtl = yield* client.put(tokenUrl);

      const tooLong = yield* client.put(tokenUrl, {
        headers: { "x-aws-ec2-metadata-token-ttl-seconds": "21601" },
      });

      const forwarded = yield* client.put(tokenUrl, {
        headers: {
          "x-aws-ec2-metadata-token-ttl-seconds": "60",
          "x-forwarded-for": "203.0.113.7",
        },
      });

      expect([missingTtl.status, tooLong.status, forwarded.status]).toEqual([
        400, 400, 403,
      ]);
    }).pipe(Effect.provide(FetchHttpClient.layer))
  );

  it.live(
    "releases the listening port even when the test assertion fails",
    () =>
      Effect.gen(function* failedScope() {
        let port = 0;

        const exit = yield* Effect.gen(function* failingTest() {
          ({ port } = yield* startMockImds());
          expect(port, "deliberately failing fixture assertion").toBe(0);
        }).pipe(Effect.scoped, Effect.exit);

        if (Exit.isSuccess(exit)) {
          assert.fail("Expected the fixture assertion to fail");
        }

        expect(Cause.squash(exit.cause)).toHaveProperty(
          "message",
          expect.stringContaining("deliberately failing fixture assertion")
        );
        expect((yield* startMockImds("healthy", port)).port).toBe(port);
      })
  );
});
