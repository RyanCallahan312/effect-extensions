import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { generateKeyPairSync, verify } from "node:crypto";
import { test } from "node:test";

import { Effect, Redacted, Result } from "effect";

import { loadEncryptedKeyPair } from "../src/key-pair-node.ts";
import { KeyPairError, makeKeyPairToken } from "../src/key-pair.ts";

test("decrypts an offline encrypted key and signs with the portable signer", async () => {
  const passphrase = "fixture only, never log this passphrase";

  const { privateKey, publicKey } = generateKeyPairSync("rsa", {
    modulusLength: 2048,
  });

  const pem = privateKey.export({
    cipher: "aes-256-cbc",
    format: "pem",
    passphrase,
    type: "pkcs8",
  });

  const encrypted = Redacted.make(pem);

  const key = await Effect.runPromise(
    loadEncryptedKeyPair({
      passphrase: Redacted.make(passphrase),
      pem: encrypted,
    })
  );

  assert.match(Redacted.value(key), /^-----BEGIN PRIVATE KEY-----/u);
  assert.doesNotMatch(JSON.stringify(key), /BEGIN PRIVATE KEY/u);

  const sign = await Effect.runPromise(
    makeKeyPairToken({
      account: "org-account",
      privateKey: key,
      username: "service_user",
    })
  );

  const token = await Effect.runPromise(sign);
  const [header, claims, signature] = Redacted.value(token).split(".");
  assert.ok(header && claims && signature);
  assert.ok(
    verify(
      "sha256",
      Buffer.from(`${header}.${claims}`),
      publicKey,
      Buffer.from(signature, "base64url")
    )
  );

  const unsupportedEc = generateKeyPairSync("ec", {
    namedCurve: "prime256v1",
  }).privateKey.export({
    cipher: "aes-256-cbc",
    format: "pem",
    passphrase,
    type: "pkcs8",
  });

  const candidates = [
    { passphrase: Redacted.make("wrong fixture passphrase"), pem: encrypted },
    { passphrase: Redacted.make(passphrase), pem: key },
    {
      passphrase: Redacted.make(passphrase),
      pem: Redacted.make("invalid key material"),
    },
    {
      passphrase: Redacted.make(passphrase),
      pem: Redacted.make(unsupportedEc),
    },
  ];

  const failures = await Promise.all(
    candidates.map((candidate) =>
      Effect.runPromise(loadEncryptedKeyPair(candidate).pipe(Effect.result))
    )
  );

  for (const result of failures) {
    assert.ok(Result.isFailure(result));
    assert.ok(result.failure instanceof KeyPairError);
    assert.equal(result.failure.operation, "configure");
    assert.equal(result.failure.cause, undefined);
    assert.doesNotMatch(
      JSON.stringify(result.failure),
      /fixture passphrase|BEGIN PRIVATE KEY|invalid key material|bad decrypt/u
    );
  }
});
