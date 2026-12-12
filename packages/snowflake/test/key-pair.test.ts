import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { createHash, generateKeyPairSync, verify } from "node:crypto";
import { test } from "node:test";

import { Effect, Redacted, Result } from "effect";
import { FetchHttpClient } from "effect/http";
import { TestClock } from "effect/testing";

import { jwtAccount } from "../src/account.ts";
import { KeyPairError, makeKeyPairToken } from "../src/key-pair.ts";
import { validateConnectorSessionConfig } from "../src/session.ts";

test("normalizes JWT account identity separately from regional and legacy global routing", () => {
  assert.equal(jwtAccount("myorg-my_account.privatelink"), "MYORG-MY_ACCOUNT");
  assert.equal(jwtAccount("xy12345.dod.us-gov-east-1.aws"), "XY12345");
  assert.equal(jwtAccount("xy12345-connection.global"), "XY12345");
  assert.equal(
    jwtAccount("myorg-my_account-connection.global"),
    "MYORG-MY_ACCOUNT"
  );
  assert.equal(
    jwtAccount("myorg-my_account.snowflakecomputing.com"),
    undefined
  );
  assert.equal(
    jwtAccount("https://myorg-my_account.snowflakecomputing.com"),
    undefined
  );
});

test("signs RS256 claims and refreshes concurrent callers after 20 seconds", async () => {
  const { privateKey, publicKey } = generateKeyPairSync("rsa", {
    modulusLength: 2048,
    privateKeyEncoding: { format: "pem", type: "pkcs8" },
    publicKeyEncoding: { format: "der", type: "spki" },
  });

  const fingerprint = createHash("sha256").update(publicKey).digest("base64");
  const instant = 1_800_000_000;

  const verifyJwt = (token: Redacted.Redacted<string>, timestamp: number) => {
    const [header, payload, signature, extra] =
      Redacted.value(token).split(".");

    assert.ok(header && payload && signature && extra === undefined);
    assert.deepEqual(JSON.parse(Buffer.from(header, "base64url").toString()), {
      alg: "RS256",
      typ: "JWT",
    });
    assert.deepEqual(JSON.parse(Buffer.from(payload, "base64url").toString()), {
      exp: timestamp + 60,
      iat: timestamp,
      iss: `XY12345.SERVICE_USER.SHA256:${fingerprint}`,
      sub: "XY12345.SERVICE_USER",
    });
    assert.ok(
      verify(
        "sha256",
        Buffer.from(`${header}.${payload}`),
        { format: "der", key: publicKey, type: "spki" },
        Buffer.from(signature, "base64url")
      )
    );
  };

  await Effect.runPromise(
    Effect.gen(function* verifyRefresh() {
      yield* TestClock.setTime(instant * 1000);

      const token = yield* makeKeyPairToken({
        account: "xy12345.us-east-1.aws",
        privateKey: Redacted.make(privateKey),
        username: "service_user",
      });

      const first = yield* token;
      verifyJwt(first, instant);

      yield* TestClock.adjust("19 seconds");
      const cached = yield* token;
      assert.ok(first === cached);

      yield* TestClock.adjust("1 second");

      const [refreshed, concurrent] = yield* Effect.all([token, token], {
        concurrency: 2,
      });

      assert.ok(first !== refreshed);
      assert.ok(refreshed === concurrent);
      verifyJwt(refreshed, instant + 20);
    }).pipe(Effect.provide(TestClock.layer()))
  );
});

test("redacts malformed private key material from configuration errors", async () => {
  const secret = "sensitive-key-material";

  const result = await Effect.runPromise(
    makeKeyPairToken({
      account: "myorg-myaccount",
      privateKey: Redacted.make(secret),
      username: "service_user",
    }).pipe(Effect.result)
  );

  assert.ok(Result.isFailure(result));
  assert.ok(result.failure instanceof KeyPairError);
  assert.equal(result.failure.operation, "configure");
  assert.ok(!JSON.stringify(result.failure).includes(secret));
});

test("cold connector logins share a lazy signer, retry failed key import and follow the Effect clock", async (context) => {
  const { privateKey } = generateKeyPairSync("rsa", {
    modulusLength: 2048,
    privateKeyEncoding: { format: "pem", type: "pkcs8" },
  });

  const sign = context.mock.method(crypto.subtle, "sign");
  const imports = context.mock.method(crypto.subtle, "importKey");
  imports.mock.mockImplementationOnce(() =>
    Promise.reject(new Error("failed key import"))
  );
  const tokens: string[] = [];

  const fetch: typeof globalThis.fetch = async (input, init) => {
    const request = new Request(input, init);

    if (new URL(request.url).pathname === "/session") {
      return Response.json({ success: true });
    }

    const { data } = await request.json();
    assert.equal(data.AUTHENTICATOR, "SNOWFLAKE_JWT");
    tokens.push(data.TOKEN);

    return Response.json({
      data: { token: "physical-session" },
      success: true,
    });
  };

  await Effect.runPromise(
    Effect.gen(function* coldLogins() {
      const instant = 1_800_000_000_000;
      yield* TestClock.setTime(instant);

      const { acquire } = yield* validateConnectorSessionConfig({
        account: "fixture",
        privateKey: Redacted.make(privateKey),
        username: "fixture",
      });

      assert.equal(imports.mock.callCount(), 0);
      const failure = yield* Effect.flip(acquire);
      assert.equal(failure.kind, "configuration");
      assert.deepEqual(tokens, []);
      yield* Effect.all([acquire, acquire], { concurrency: 2 });
      assert.equal(sign.mock.callCount(), 1);
      assert.equal(tokens.length, 2);
      assert.equal(tokens[0], tokens[1]);
      const imported = imports.mock.callCount();
      yield* TestClock.adjust("20 seconds");
      yield* acquire;
      assert.notEqual(tokens[2], tokens[1]);
      yield* TestClock.setTime(instant - 1000);
      yield* acquire;
      assert.notEqual(tokens[3], tokens[2]);
      assert.equal(imports.mock.callCount(), imported);
      assert.equal(sign.mock.callCount(), 3);
    }).pipe(
      Effect.scoped,
      Effect.provide(FetchHttpClient.layer),
      Effect.provideService(FetchHttpClient.Fetch, fetch),
      Effect.provide(TestClock.layer())
    )
  );
});
