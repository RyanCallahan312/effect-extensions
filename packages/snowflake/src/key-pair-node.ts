import { createPrivateKey } from "node:crypto";

import { Effect, Redacted } from "effect";

import { KeyPairError } from "./key-pair.ts";

export interface EncryptedKeyPairOptions {
  /** PEM text with an ENCRYPTED PRIVATE KEY envelope. */
  readonly pem: Redacted.Redacted<string>;
  readonly passphrase: Redacted.Redacted<string>;
}

const encryptedHeader = "-----BEGIN ENCRYPTED PRIVATE KEY-----";
const encryptedFooter = "-----END ENCRYPTED PRIVATE KEY-----";

const encryptedPkcs8 = (pem: string) =>
  pem.startsWith(encryptedHeader) &&
  pem.endsWith(encryptedFooter) &&
  /^\r?\n[A-Za-z\d+/=\r\n]+\r?\n$/u.test(
    pem.slice(encryptedHeader.length, -encryptedFooter.length)
  );

const invalidEncryptedKey = () =>
  new KeyPairError({
    message: "Could not load the encrypted PKCS#8 PEM RSA private key",
    operation: "configure",
  });

/** Decrypt an encrypted PKCS#8 PEM for the existing key-pair signer in Node. */
export const loadEncryptedKeyPair = (
  options: EncryptedKeyPairOptions
): Effect.Effect<Redacted.Redacted<string>, KeyPairError> =>
  Effect.try({
    catch: invalidEncryptedKey,
    try: () => {
      const pem = Redacted.value(options.pem).trim();

      if (!encryptedPkcs8(pem)) {
        throw invalidEncryptedKey();
      }

      const privateKey = createPrivateKey({
        format: "pem",
        key: pem,
        passphrase: Redacted.value(options.passphrase),
      });

      if (
        privateKey.asymmetricKeyType !== "rsa" ||
        (privateKey.asymmetricKeyDetails?.modulusLength ?? 0) < 2048
      ) {
        throw invalidEncryptedKey();
      }

      return Redacted.make(privateKey.export({ format: "pem", type: "pkcs8" }));
    },
  });
