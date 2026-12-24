# Thin CLI adapters

Import the group and literal schema from [shared contracts](./rpc-http.md).
The first declarations stand in for those imports. Only the entry point
chooses a transport. The command receives a scoped client and formats a
single response; it owns no retry, validation or persistence policy.

```ts test
import * as BunServices from "@effect/platform-bun/BunServices"
import { it } from "@effect/vitest"
import { Console, Context, Effect, Layer, Schema } from "effect"
import { Command, Flag } from "effect/cli"
import { FetchHttpClient } from "effect/http"
import { Rpc, RpcClient, RpcGroup, RpcSerialization, RpcTest } from "effect/rpc"
import { TestConsole } from "effect/testing"
import { expect } from "vitest"

const Region = Schema.Literals(["north", "south"])
const Report = Schema.Struct({ count: Schema.Natural })

const Api = RpcGroup.make(Rpc.make("Summary", {
  payload: { region: Region },
  success: Report,
  error: Schema.Literal("Unavailable")
}))

const makeClient = RpcClient.make(Api)

class Client extends Context.Service<Client, Effect.Success<typeof makeClient>>()("reports/Client") {
  static readonly make = makeClient
  static readonly layer = Layer.effect(this, this.make)
}

export const live = (url: string) => Client.layer.pipe(
  Layer.provide(RpcClient.layerProtocolHttp({ url })),
  Layer.provide([FetchHttpClient.layer, RpcSerialization.layerNdjson])
)

const encode = Schema.encodeEffect(Schema.fromJsonString(Report))

const summary = Command.make("summary", {
  region: Flag.Literals("region", Region.literals)
}, ({ region }) => Client.use((client) => client.Summary({ region })).pipe(
  Effect.flatMap(encode),
  Effect.flatMap((line) => Console.log(line))
))

export const runWith = Command.runWith(summary, { version: "1.0.0" })
export const program = Command.run(summary, { version: "1.0.0" })

const fixture = Api.toLayer({
  Summary: ({ region }) => Effect.succeed({ count: { north: 3, south: 8 }[region] })
})

it.effect("routes parsed flags through the RPC and prints only a JSON record", () =>
  Effect.gen(function* checkSummary() {
    const client = yield* RpcTest.makeClient(Api)
    yield* runWith(["--region", "south"]).pipe(Effect.provideService(Client, client))
    expect(yield* TestConsole.logLines).toEqual(['{"count":8}'])
    expect(yield* TestConsole.errorLines).toEqual([])
  }).pipe(Effect.provide([fixture, TestConsole.layer, BunServices.layer]))
)
```

Provide `live(url)` and the Bun platform services at `src/main.ts`. Use
`Command.run` for process argv; call `runWith(["--region", "north"])` with
a test layer for parser/handler tests. Keep failures typed through the command:
at the process edge translate usage, `Unavailable` and transport errors to
distinct safe diagnostics on stderr and nonzero exit statuses. Don't print
a successful JSON envelope on failure. For stdin mode, bound input size,
decode once using the contract codec and reject conflicting flags.

## Real CLI proof

Run the built entry with Bun via a scoped [child process](./platform.md) against
an isolated port-0 RPC fixture. Pass its bound URL through the same config
path as production. Drain stdout and stderr concurrently, then inspect exit:

- Valid `--region north`: assert the received request, exit `0`, one
  schema-decodable JSON record with the fixture count, and empty stderr.
- Unknown region: nonzero usage exit, no RPC invocation. Also check `--help`
  lists exactly the contract choices and does not need a live server.
- Typed service failure and disconnected server: check the distinct exit
  policies, no success record and no credentials in either output.
