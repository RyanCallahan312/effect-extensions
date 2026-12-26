import { describe, it } from "@effect/vitest";
import { Deferred, Effect, Exit, Fiber, Latch, Schema } from "effect";
import { TestSchema } from "effect/testing";
import { expect } from "vitest";

import * as AwsImds from "../src/index.ts";
import { count, document, fakeImds, text } from "./fixtures.ts";

const { addedByAwsLater: _extra, ...wire } = document;

const decode = Schema.decodeUnknownExit(AwsImds.IdentityDocument);

type Override = Partial<
  Record<keyof typeof wire, string | readonly string[] | null>
>;

// Modelled on the example in the EC2 User Guide's instance identity documents page.
const awsDocumentationExample = {
  accountId: "123456789012",
  architecture: "x86_64",
  availabilityZone: "us-west-2b",
  billingProducts: null,
  devpayProductCodes: null,
  imageId: "ami-5fb8c835",
  instanceId: "i-1234567890abcdef0",
  instanceType: "t2.micro",
  kernelId: null,
  marketplaceProductCodes: ["1abc2defghijklm3nopqrs4tu"],
  pendingTime: "2016-11-19T16:32:11Z",
  privateIp: "10.158.112.84",
  ramdiskId: null,
  region: "us-west-2",
  version: "2017-09-30",
};

describe("IdentityDocument schema", () => {
  const documentAsserts = new TestSchema.Asserts(AwsImds.IdentityDocument);

  it.effect.prop(
    "decodes missing nullable fields and encodes canonical UTC dates without unknown keys",
    {
      account: Schema.Int.check(
        Schema.isBetween({ minimum: 0, maximum: 999_999_999_999 })
      ),
      architecture: Schema.Literals(["i386", "x86_64", "arm64"]),
      products: Schema.NullOr(Schema.Array(Schema.String)),
      launched: Schema.Int.check(
        Schema.isBetween({ minimum: 0, maximum: 2_000_000_000_000 })
      ),
    },
    ({ account, architecture, products, launched }) =>
      Effect.gen(function* wireContract() {
        const pendingTime = new Date(launched);

        const input = {
          accountId: String(account).padStart(12, "0"),
          architecture,
          availabilityZone: "eu-west-1a",
          imageId: "ami-00001234",
          instanceId: "i-0123456789abcdef0",
          instanceType: "m7g.large",
          marketplaceProductCodes: products,
          privateIp: "10.0.0.8",
          region: "eu-west-1",
          version: "2017-09-30",
        };

        const expected = {
          ...input,
          billingProducts: null,
          devpayProductCodes: null,
          kernelId: null,
          ramdiskId: null,
          pendingTime,
        };

        yield* documentAsserts.decoding().succeedEffect(
          {
            ...input,
            pendingTime: pendingTime.toISOString().replace("Z", "+00:00"),
            newField: { id: account },
          },
          expected
        );
        yield* documentAsserts.encoding().succeedEffect(expected, {
          ...expected,
          pendingTime: pendingTime.toISOString(),
        });
      }),
    { arbitrary: { seed: 42, runs: 100 } }
  );

  it("decodes the example document from the AWS documentation", () => {
    const decoded = Schema.decodeUnknownSync(AwsImds.IdentityDocument)(
      awsDocumentationExample
    );

    expect(decoded.marketplaceProductCodes).toEqual([
      "1abc2defghijklm3nopqrs4tu",
    ]);
    expect(decoded.pendingTime).toEqual(new Date("2016-11-19T16:32:11Z"));
  });

  const accepted: readonly (readonly [string, Override])[] = [
    ["a GovCloud region", { region: "us-gov-west-1" }],
    ["a China region", { region: "cn-north-1" }],
    ["an ISO partition region", { region: "us-iso-east-1" }],
    ["the European Sovereign Cloud", { region: "eusc-de-east-1" }],
    ["a two-digit region number", { region: "ap-southeast-10" }],
    ["an IPv6 private address", { privateIp: "2600:1f14:abcd::1" }],
    ["uppercase hex in IDs", { imageId: "ami-0ABCDEF", instanceId: "i-0ABC" }],
    ["each architecture: i386", { architecture: "i386" }],
    ["each architecture: arm64", { architecture: "arm64" }],
    ["billing products", { billingProducts: ["bp-6ba54002"] }],
  ];

  for (const [label, override] of accepted) {
    it(`accepts ${label}`, () => {
      expect(Exit.isSuccess(decode({ ...wire, ...override }))).toBe(true);
    });
  }

  const rejected: readonly (readonly [string, Override])[] = [
    ["an 11-digit account", { accountId: "12345678901" }],
    ["a non-numeric account", { accountId: "12345678901a" }],
    ["an unknown architecture", { architecture: "riscv64" }],
    ["an AMI without the ami- prefix", { imageId: "0abcdef" }],
    ["an instance without the i- prefix", { instanceId: "0abcdef" }],
    ["non-hex instance characters", { instanceId: "i-xyz" }],
    ["a region without a number", { region: "us-east" }],
    ["an uppercase region", { region: "US-EAST-1" }],
    ["a malformed version", { version: "2017-9-30" }],
    ["an unparseable launch time", { pendingTime: "yesterday" }],
    ["a private IP with whitespace", { privateIp: " 10.0.0.12" }],
    ["an empty availability zone", { availabilityZone: "" }],
    ["an empty instance type", { instanceType: "" }],
  ];

  for (const [label, override] of rejected) {
    it(`rejects ${label}`, () => {
      expect(Exit.isFailure(decode({ ...wire, ...override }))).toBe(true);
    });
  }

  for (const field of [
    "accountId",
    "architecture",
    "availabilityZone",
    "imageId",
    "instanceId",
    "instanceType",
    "pendingTime",
    "privateIp",
    "region",
    "version",
  ] as const satisfies readonly (keyof typeof wire)[]) {
    it(`requires ${field}`, () => {
      const { [field]: _removed, ...incomplete } = wire;
      expect(Exit.isFailure(decode(incomplete))).toBe(true);
    });
  }
});

describe("InstanceIdentity service", () => {
  it.effect.each(["success", "invalid document"])(
    "does not let a late %s overwrite or evict a newer document after clearCache",
    (late) =>
      Effect.gen(function* staleDocument() {
        const entered = yield* Latch.make();
        const release = yield* Latch.make();

        const imds = fakeImds({
          put: (_request, attempt) => text(`token-${attempt}`),
          get: (_request, attempt) =>
            attempt === 1
              ? entered.open.pipe(
                  Effect.andThen(release.await),
                  Effect.andThen(() =>
                    text(late === "success" ? JSON.stringify(wire) : "{}")
                  )
                )
              : text(JSON.stringify({ ...wire, instanceId: "i-2222" })),
        });

        yield* Effect.gen(function* refresh() {
          const old = yield* AwsImds.identityDocument.pipe(
            Effect.exit,
            Effect.forkChild
          );

          yield* entered.await;
          yield* AwsImds.clearCache;

          const current = yield* AwsImds.identityDocument.pipe(
            Effect.ensuring(release.open)
          );

          const previous = yield* Fiber.join(old);

          if (late === "success") {
            expect((yield* previous).instanceId).toBe(wire.instanceId);
          } else {
            const error = yield* Effect.flip(previous);
            expect(error).toBeInstanceOf(AwsImds.AwsImdsMetadataError);
            expect(error).toMatchObject({
              path: "/latest/dynamic/instance-identity/document",
            });
          }

          expect(current.instanceId).toBe("i-2222");
          expect(yield* AwsImds.identityDocument).toBe(current);
          expect(
            imds.requests.map(
              ({ headers }) => headers["x-aws-ec2-metadata-token"]
            )
          ).toEqual([undefined, "token-1", undefined, "token-2"]);
        }).pipe(Effect.provide(imds.layer()));
      })
  );

  it.effect(
    "finishes and caches a shared document read after its first caller leaves",
    () => {
      const started = Deferred.makeUnsafe<AbortSignal>();
      const finish = Latch.makeUnsafe();

      const imds = fakeImds({
        get: (_request, _attempt, signal) =>
          Deferred.succeed(started, signal).pipe(
            Effect.andThen(finish.await),
            Effect.andThen(() => text(JSON.stringify(wire)))
          ),
      });

      return Effect.gen(function* concurrentDocuments() {
        yield* AwsImds.AwsImdsToken.use((token) => token.get);
        const first = yield* Effect.forkChild(AwsImds.identityDocument);
        const signal = yield* Deferred.await(started);

        const second = yield* Effect.forkChild(AwsImds.identityDocument, {
          startImmediately: true,
        });

        expect(count(imds.requests, "GET")).toBe(1);
        yield* Fiber.interrupt(first);
        expect(signal.aborted).toBe(false);
        yield* finish.open;
        const shared = yield* Fiber.join(second);
        expect(shared.instanceId).toBe(wire.instanceId);
        expect(yield* AwsImds.identityDocument).toBe(shared);
        expect(count(imds.requests, "GET")).toBe(1);
      }).pipe(Effect.provide(imds.layer()));
    }
  );

  it.effect(
    "re-reads the document after invalidate but keeps the token",
    () => {
      const imds = fakeImds({ get: () => text(JSON.stringify(wire)) });

      return Effect.gen(function* invalidateDocument() {
        yield* AwsImds.identityDocument;
        yield* AwsImds.InstanceIdentity.use((identity) => identity.invalidate);
        yield* AwsImds.identityDocument;

        expect(count(imds.requests, "GET")).toBe(2);
        expect(count(imds.requests, "PUT")).toBe(1);
      }).pipe(Effect.provide(imds.layer()));
    }
  );

  it.effect("fails with the document path when the body is not JSON", () => {
    const imds = fakeImds({ get: () => text("<html>not json</html>") });

    return Effect.gen(function* notJson() {
      const error = yield* Effect.flip(AwsImds.identityDocument);

      expect(error).toBeInstanceOf(AwsImds.AwsImdsMetadataError);
      expect(error).toMatchObject({
        path: "/latest/dynamic/instance-identity/document",
      });
      expect(error).not.toHaveProperty("status");
    }).pipe(Effect.provide(imds.layer()));
  });
});
