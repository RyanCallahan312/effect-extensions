# RPC over HTTP and WebSocket

Contents: [Contract and adapters](#contract-and-adapters) · [Ephemeral-port proof](#ephemeral-port-proof)

## Contract and adapters

Own schemas, the group and type helpers in a browser-safe contracts package.
Only the server supplies handlers. Clients share the group and framing, not a
dependency on the app. The single fence shows the three pieces together.

```ts
import * as BunHttpServer from "@effect/platform-bun/BunHttpServer"
import { Effect, Layer, Schema, Stream } from "effect"
import { FetchHttpClient, HttpRouter } from "effect/http"
import { Rpc, RpcClient, RpcGroup, RpcSerialization, RpcServer } from "effect/rpc"
import { Socket } from "effect/socket"

class Missing extends Schema.TaggedError<Missing, {
  readonly brand: unique symbol
}>()("Missing", { id: Schema.String }) {}

export const Catalog = RpcGroup.make(
  Rpc.make("Lookup", {
    payload: { id: Schema.String },
    success: Schema.String,
    error: Missing
  }),
  Rpc.make("Revisions", { success: Schema.Int, stream: true })
)

type Methods = RpcGroup.Rpcs<typeof Catalog>

type Method = Rpc.Tag<Methods>

export type Payload<K extends Method> = Rpc.PayloadConstructor<Rpc.ExtractTag<Methods, K>>

export type Success<K extends Method> = Rpc.Success<Rpc.ExtractTag<Methods, K>>

const known = Schema.is(Schema.Literal("a"))

const handlers = Catalog.toLayer({
  Lookup: ({ id }) => known(id) ? Effect.succeed("Atlas") : Effect.fail(new Missing({ id })),
  Revisions: () => Stream.make(1, 2)
})

const routes = HttpRouter.use((router) =>
  Effect.gen(function* registerCatalog() {
    const post = yield* RpcServer.toHttpEffect(Catalog)
    const upgrade = yield* RpcServer.toHttpEffectWebsocket(Catalog)
    yield* router.add("POST", "/rpc", post)
    yield* router.add("GET", "/rpc/ws", upgrade)
  })
).pipe(Layer.provide([handlers, RpcSerialization.layerNdjson]))

export const server = HttpRouter.serve(routes).pipe(
  Layer.provideMerge(BunHttpServer.layer({ hostname: "127.0.0.1", port: 0 }))
)

export const http = (url: string) =>
  RpcClient.layerProtocolHttp({ url }).pipe(
    Layer.provide([FetchHttpClient.layer, RpcSerialization.layerNdjson])
  )

export const websocket = (url: string) =>
  RpcClient.layerProtocolSocket().pipe(
    Layer.provide([
      Socket.layerWebSocket(url).pipe(Layer.provide(Socket.layerWebSocketConstructorGlobal)),
      RpcSerialization.layerNdjson
    ])
  )

export const sample = Effect.fn("Catalog.sample")(function* sample(input: Payload<"Lookup">) {
  const client = yield* RpcClient.make(Catalog)
  const title: Success<"Lookup"> = yield* client.Lookup(input)
  const revisions = yield* Stream.runCollect(client.Revisions())

  return { title, revisions }
}, Effect.scoped)
```

`Payload` describes constructor input, not encoded bytes. `Success` is the
decoded result; for a streaming procedure it is the **stream**, not one item.
Keep the client scope open through consumption. Provide `http` with the full
HTTP `/rpc` URL or `websocket` with the WS `/rpc/ws` URL around `sample`.
For repeated calls capture one client in a service layer as in the [CLI](./cli.md).

Build both outer server effects **once** in the router layer scope. They fork
servers and return request effects. Route those effects in the request scope.
Before exposing the fixture beyond tests, apply [host, origin and auth checks](./http.md)
to both paths, including before upgrade. Preserve `Accept` through proxies.

## Ephemeral-port proof

1. In a Bun integration test, build `server` in the test scope. Retaining the
   server service via `Layer.provideMerge` lets the fixture read
   `HttpServer.HttpServer` and its `address` after binding. Use the actual TCP
   port; preserve `0` in config defaults with `??`. Never probe a free port and
   release it before binding.
2. Run `sample({ id: "a" })` over each protocol with that port. Expect `Atlas`
   and ordered revisions `1, 2`. Check an unknown ID yields the declared
   `Missing` failure, not a generic transport error.
3. For a long-lived stream, signal handler acquisition, cancel the consumer
   and await a server release signal. Close clients before the server. Under
   Node Vitest, spawn the Bun app with a private data directory and decode a
   readiness record instead of importing Bun-only server code.
