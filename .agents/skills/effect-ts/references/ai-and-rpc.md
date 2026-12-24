# AI and RPC design patterns

The examples target Effect 4.2.2. Its AI and RPC modules mark these APIs unstable. Check their signatures when upgrading. Provider and browser integrations belong in the package that runs them.

For [HTTP and WebSocket RPC](./rpc-http.md), export `Payload` and `Success`
from the contract package alongside the group. Select from `RpcGroup.Rpcs`
with `Rpc.ExtractTag`, then use `Rpc.PayloadConstructor` for call inputs and
`Rpc.Success` for decoded results. Adapters import those aliases; don't copy
method signatures per consumer. Expose only an explicit subset as [MCP tools](./mcp.md).

Contents: [Chat isolation](#branch-a-chat-from-one-snapshot) · [Model comparison](#compare-implementations-of-a-model) · [Typed decisions](#ask-for-a-decision-a-caller-can-act-on) · [Generated schemas](#generate-a-schema-in-two-stages) · [Browser RPC](#put-an-rpc-server-behind-a-browser-message-port)

## Branch a chat from one snapshot

Use this when reviewers need the same prior conversation and each review must have its own follow-up turns. Take the snapshot once, before starting the branches. Each execution of `Chat.fromPrompt` allocates a new history reference.

```ts test
import { it } from "@effect/vitest"
import { Context, Effect, Ref, Stream } from "effect"
import { Chat, LanguageModel } from "effect/ai"
import { expect } from "vitest"

const review = Effect.fn("Review.focus")(function* review(focus: string) {
  const chat = yield* Chat.Chat
  const response = yield* chat.generateText({ prompt: focus })

  return response.text
})

export const reviewBranches = Effect.fn("Review.branches")(function* reviewBranches() {
  const parent = yield* Chat.Chat
  const snapshot = yield* Ref.get(parent.history)

  return yield* Effect.forEach(
    ["Check correctness", "Check readability"],
    (focus) => review(focus).pipe(
      Effect.provideServiceEffect(Chat.Chat, Chat.fromPrompt(snapshot))
    ),
    { concurrency: 2 }
  )
})

it.effect("each reviewer sees only the opening and its own turn", () => Effect.gen(function* checkBranches() {
  const parent = yield* Chat.fromPrompt("Shared opening")
  const before = yield* Ref.get(parent.history)
  const prompts: string[] = []

  const model = yield* LanguageModel.make({
    generateText: ({ prompt }) => Effect.sync(() => {
      prompts.push(JSON.stringify(prompt.content))

      return [{ type: "text", text: "Reviewed" }]
    }),
    streamText: () => Stream.empty
  })

  const services = Context.make(Chat.Chat, parent).pipe(Context.add(LanguageModel.LanguageModel, model))
  yield* reviewBranches().pipe(Effect.provideContext(services))
  expect(yield* Ref.get(parent.history)).toEqual(before)
  expect(prompts).toHaveLength(2)

  for (const prompt of prompts) {
    expect(prompt).toContain("Shared opening")
  }

  expect(prompts.filter((p) => p.includes("Check correctness"))).toHaveLength(1)
  expect(prompts.filter((p) => p.includes("Check readability"))).toHaveLength(1)
  expect(prompts.some((p) => p.includes("Check correctness") && p.includes("Check readability"))).toBe(false)
}))
```

A shared chat is appropriate for sequential turns that build on one another. For independent reviews, reject a child chat allocated once outside the loop. Its history reference is then shared by both reviewers, even when a semaphore serializes the calls.

## Compare implementations of a model

Use this when the prompt and workload must stay identical across model providers. Keep the model requirement on the reusable effect. Choose concrete layers at the app or test boundary; this test supplies a different model to each branch.

```ts test
import { it } from "@effect/vitest"
import { Effect, Layer, Stream } from "effect"
import { LanguageModel } from "effect/ai"
import { expect } from "vitest"

const model = (venue: string) => Layer.effect(
  LanguageModel.LanguageModel,
  LanguageModel.make({
    generateText: () => Effect.succeed([{ type: "text", text: venue }]),
    streamText: () => Stream.empty
  })
)

const idea = LanguageModel.generateText({ prompt: "Suggest one meetup venue." })
  .pipe(Effect.map((response) => response.text))

it.effect("keeps provider answers separate", () => Effect.gen(function* compare() {
  const answers = yield* Effect.all({
    first: idea.pipe(Effect.provide(model("Library"))),
    second: idea.pipe(Effect.provide(model("Park")))
  }, { concurrency: 2 })

  expect(answers).toEqual({ first: "Library", second: "Park" })
}))
```

Give two stub providers different response markers. Both must receive identical input and each result must contain its own provider's marker. Seeing one marker twice usually means the model was resolved outside the per-run layer. Use fail-fast behavior when comparison requires both answers. If partial results are useful, wrap each candidate in `Effect.result` and test one provider failure alongside one success. For a runtime-sized provider list, choose a concurrency limit from the available request budget.

## Ask for a decision a caller can act on

Choose `Decision.classify` for one label, `rate` for an ordered scale, `probability` for a yes/no likelihood, and `locate` for a box in an image. Pair location with a separate presence question when the object might be absent. Let application code own action thresholds.

A reusable code-review trait is one application. Store a human-approved requirement and the cases where it applies. Treat the edit under review as evidence. Return an inconclusive result when there is too little evidence.

```ts
import { Effect, Result, Schema } from "effect"
import { Decision, DecisionModel } from "effect/ai"

const tupleReview = Decision.make({
  input: Schema.Struct({ edit: Schema.String }),
  decisions: {
    finding: Decision.classify({
      instructions: "Assess immutable literal tuple declarations in the edit.",
      criteria: {
        compliant: "Uses as const to retain literal tuple elements",
        violation: "Widens a tuple intended to retain its literal elements",
        outsideScope: "The edit has no applicable tuple",
        inconclusive: "The intended mutability is unclear"
      }
    })
  }
})

export const checkTuple = Effect.fn("Review.tuple")(function* checkTuple(edit: string) {
  const { outcomes } = yield* DecisionModel.decideSettled(tupleReview, { input: { edit } })
  const { finding } = outcomes

  if (Result.isFailure(finding)) {
    return { unanswered: finding.failure.reason } as const
  }

  return { label: finding.success.label, probabilities: finding.success.probabilities } as const
})
```

Use `decide` when every answer is required. Use `decideSettled` when another decision in a batch can still be useful after a refusal or missing answer. If a consumer files a review finding, test a qualifying violation, an inconclusive label, a refused or missing answer, and provider failure separately. Only the qualifying violation should create a finding. Keep a provider failure in the error channel unless the caller has a recovery policy. For an action gated by a probability, test the boundary and the value just below it.

## Generate a schema in two stages

Use this when the input determines which combination of fields another component will consume. Let the model select a bounded list of distinct field names. Let the application own each field's type and constraints. When every input has the same shape, use one fixed schema.

```ts test
import { it } from "@effect/vitest"
import { Effect, Schema, Stream } from "effect"
import { LanguageModel } from "effect/ai"
import { expect } from "vitest"

const Field = Schema.Literals(["tone", "length"])

const fieldPlan = Schema.Struct({
  fields: Schema.UniqueArray(Field).check(Schema.isMinLength(1), Schema.isMaxLength(2))
})

const fieldTypes = {
  tone: Schema.NonEmptyString,
  length: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0))
} satisfies Record<typeof Field.Type, Schema.Constraint>

export const describe = Effect.fn("Document.describe")(function* describeDocument(document: string) {
  const { value: plan } = yield* LanguageModel.generateObject({
    schema: fieldPlan,
    prompt: `Choose the useful fields for this document: ${document}`
  })

  const selected = Object.fromEntries(plan.fields.map((field) => [field, fieldTypes[field]] as const))

  const { value } = yield* LanguageModel.generateObject({
    schema: Schema.Struct(selected),
    prompt: `Describe this document using the selected fields: ${document}`
  })

  return { plan, value }
})

const tryReplies = Effect.fnUntraced(function* tryReplies(plan: string, answer: string) {
  let calls = 0
  let accepted = 0

  const model = yield* LanguageModel.make({
    generateText: () => Effect.sync(() => {
      calls += 1

      return [{ type: "text", text: calls === 1 ? plan : answer }]
    }),
    streamText: () => Stream.empty
  })

  const ok = yield* describe("hello").pipe(
    Effect.provideService(LanguageModel.LanguageModel, model),
    Effect.tap(() => Effect.sync(() => { accepted += 1 })),
    Effect.isSuccess
  )

  return { ok, calls, accepted }
})

it.effect("only validated fields and values reach the consumer", () => Effect.gen(function* checkValidation() {
  const badPlan = { ok: false, calls: 1, accepted: 0 }
  expect(yield* tryReplies('{"fields":["salary"]}', '{}')).toEqual(badPlan)
  expect(yield* tryReplies('{"fields":["tone","tone"]}', '{}')).toEqual(badPlan)
  expect(yield* tryReplies('{"fields":["tone"]}', '{"tone":5}'))
    .toEqual({ ok: false, calls: 2, accepted: 0 })
  expect(yield* tryReplies('{"fields":["tone","length"]}', '{"tone":"neutral","length":5}'))
    .toEqual({ ok: true, calls: 2, accepted: 1 })
}))
```

Consume the decoded value returned by the second call. Keep the plan when a later consumer needs the actual field names. If a future plan accepts nested fields, bound its depth and total field count before constructing a schema.

## Put an RPC server behind a browser message port

Use this when code in another browser origin owns state or credentials and the host needs a small typed interface. Share the RPC group between the client and server. Keep the worker protocol in the integration layer so the handlers can also run over another transport.

```ts
import { Effect, Layer, Schema } from "effect"
import { Rpc, RpcClient, RpcGroup, RpcServer } from "effect/rpc"

const FrameApi = RpcGroup.make(Rpc.make("GetVersion", { success: Schema.String }))
const handlers = FrameApi.toLayer({ GetVersion: () => Effect.succeed("1") })

export const frameServer = RpcServer.layer(FrameApi).pipe(
  Layer.provide(handlers),
  Layer.provide(RpcServer.layerProtocolWorkerRunner)
)

export const readVersion = Effect.fn("Frame.readVersion")(function* readVersion() {
  const client = yield* RpcClient.make(FrameApi)

  return yield* client.GetVersion()
}, Effect.scoped)

export const hostProtocol = RpcClient.layerProtocolWorker({ size: 1 })
```

Only at the host app boundary, wire `readVersion().pipe(Effect.provide(hostProtocol))`. The host layer still needs a worker platform and spawner. The frame server still needs a worker runner. In a browser package with compatible `@effect/platform-browser` installed, use `BrowserWorker.layer(() => hostPort)` on the host and `BrowserWorkerRunner.layerMessagePort(framePort)` inside the frame to adapt opposite ends of one `MessageChannel`.

Install the ready listener and register teardown before mounting the frame. Accept one introduction with the expected message shape, exact origin and sending window. Wait for a valid message before removing the listener. Transfer one port to that window using its exact target origin. On timeout, interruption or shutdown, remove the listener and frame and close each port still owned by that side. Authorize sensitive operations in the handler using the caller's actual permissions.

Exercise the handshake in a browser. Two ready messages from the frame must establish one channel. A different window on the same origin must receive no port. Cancel before readiness and after connection and check that listeners, owned ports and frame are released in both cases. A worker round trip verifies the protocol contract. Checking window identity and iframe cleanup requires a browser fixture.
