import {
  Clock,
  Data,
  Effect,
  Predicate,
  Redacted,
  Ref,
  Result,
  Semaphore,
} from "effect";
import { Base64, Base64Url } from "effect/encoding";

import { jwtAccount } from "./account.ts";

export interface KeyPairOptions {
  /** Organization-account identifier or account locator, without the Snowflake DNS suffix. */
  readonly account: string;
  /** LOGIN_NAME of the Snowflake user. */
  readonly username: string;
  /** Unencrypted PKCS#8 PEM for an RSA key of at least 2048 bits. */
  readonly privateKey: Redacted.Redacted<string>;
}

export class KeyPairError extends Data.TaggedError("KeyPairError")<{
  readonly operation: "configure" | "sign";
  readonly message: string;
}> {}

const algorithm = { hash: "SHA-256", name: "RSASSA-PKCS1-v1_5" };

const privateKeyPem =
  /^-----BEGIN PRIVATE KEY-----\s+(?<body>[\sA-Za-z\d+/=]+?)\s+-----END PRIVATE KEY-----$/u;

const header = Base64Url.encode(JSON.stringify({ alg: "RS256", typ: "JWT" }));

// Snowflake rejects JWTs arriving more than 60 seconds after issue time.
const maxReuseMs = 20_000;
const lifetimeSeconds = 60;

const invalidKey = () =>
  new KeyPairError({
    message:
      "Expected an unencrypted PKCS#8 PEM RSA private key of at least 2048 bits and a Web Crypto runtime",
    operation: "configure",
  });

const importKey = (der: Uint8Array<ArrayBuffer>) =>
  Effect.tryPromise({
    catch: invalidKey,
    try: async () => {
      try {
        const temporary = await crypto.subtle.importKey(
          "pkcs8",
          der,
          algorithm,
          true,
          ["sign"]
        );

        if (
          !("modulusLength" in temporary.algorithm) ||
          Number(temporary.algorithm.modulusLength) < 2048
        ) {
          throw invalidKey();
        }

        const { e, n } = await crypto.subtle.exportKey("jwk", temporary);

        if (!e || !n) {
          throw invalidKey();
        }

        const publicKey = await crypto.subtle.importKey(
          "jwk",
          { e, kty: "RSA", n },
          algorithm,
          true,
          ["verify"]
        );

        const spki = await crypto.subtle.exportKey("spki", publicKey);

        const fingerprint = new Uint8Array(
          await crypto.subtle.digest("SHA-256", spki)
        );

        const signingKey = await crypto.subtle.importKey(
          "pkcs8",
          der,
          algorithm,
          false,
          ["sign"]
        );

        return {
          fingerprint: `SHA256:${Base64.encode(fingerprint)}`,
          signingKey,
        };
      } finally {
        der.fill(0);
      }
    },
  });

interface CachedToken {
  readonly mintedAtMs: number;
  readonly token: Redacted.Redacted<string>;
}

/** Import the key once and sign a fresh token on demand. */
export const makeKeyPairToken = Effect.fnUntraced(function* makeKeyPairToken(
  options: KeyPairOptions
) {
  const { account, key, username } = yield* Effect.try({
    catch: invalidKey,
    try: () => {
      const {
        account: rawAccount,
        privateKey,
        username: rawUsername,
      } = options;

      return {
        account: jwtAccount(rawAccount),
        key: Redacted.isRedacted(privateKey)
          ? Redacted.value(privateKey)
          : undefined,
        username: Predicate.isString(rawUsername)
          ? rawUsername.trim().toUpperCase()
          : undefined,
      };
    },
  });

  if (!account || !username) {
    return yield* new KeyPairError({
      message:
        "Snowflake key-pair authentication requires an account and login username",
      operation: "configure",
    });
  }

  const body = Predicate.isString(key)
    ? privateKeyPem.exec(key.trim())?.groups?.["body"]
    : undefined;

  if (!body) {
    return yield* invalidKey();
  }

  const decoded = Base64.decode(body.replaceAll(/\s+/gu, ""));

  if (Result.isFailure(decoded)) {
    return yield* invalidKey();
  }

  const der = Uint8Array.from(decoded.success);
  decoded.success.fill(0);
  const { fingerprint, signingKey } = yield* importKey(der);
  const subject = `${account}.${username}`;
  const issuer = `${subject}.${fingerprint}`;
  const lock = yield* Semaphore.make(1);
  const cached = yield* Ref.make<CachedToken | null>(null);

  // This constructor returns a deferred token lookup for each HTTP request.
  // @effect-diagnostics-next-line returnEffectInGen:off
  return lock.withPermits(1)(
    Effect.gen(function* mintToken() {
      const now = yield* Clock.currentTimeMillis;
      const previous = yield* Ref.get(cached);

      if (
        previous &&
        now >= previous.mintedAtMs &&
        now - previous.mintedAtMs < maxReuseMs
      ) {
        return previous.token;
      }

      const issuedAt = Math.floor(now / 1000);

      const claims = Base64Url.encode(
        JSON.stringify({
          exp: issuedAt + lifetimeSeconds,
          iat: issuedAt,
          iss: issuer,
          sub: subject,
        })
      );

      const input = `${header}.${claims}`;

      const signature = yield* Effect.tryPromise({
        catch: () =>
          new KeyPairError({
            message: "Could not sign the Snowflake key-pair JWT",
            operation: "sign",
          }),
        try: () =>
          crypto.subtle.sign(
            algorithm,
            signingKey,
            new TextEncoder().encode(input)
          ),
      });

      const token = Redacted.make(
        `${input}.${Base64Url.encode(new Uint8Array(signature))}`
      );

      yield* Ref.set(cached, { mintedAtMs: now, token });

      return token;
    })
  );
});
