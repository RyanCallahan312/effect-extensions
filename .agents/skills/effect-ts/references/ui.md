# Effect UI in the browser

Contents: [Component and host](#component-and-host) · [Kit chooser](#kit-chooser) · [Overlays](#overlays-and-docking) · [Storage](#isolate-browser-storage) · [Session](#session-and-time) · [Bundle](#bundle-boundary) · [Layout](#responsive-layout-and-charts)

## Component and host

These 4.2.2 APIs are experimental. The integrated workspace permits them via
`"allowedExperimentalApis": ["effect/ui"]` in the Effect plugin in
`tsconfig.base.json`. The unstable API setting alone does not cover them.

Use `effect/ui` for logic, `effect/ui/html` for the renderer and browser,
and `effect/ui/kit` for controls. Model state and messages with schemas.
Keep `init`, `update` and `view` pure. Return commands as data; the handler
layer owns I/O, and the host attaches and releases subscriptions.

```ts
import { Clock, Effect, Schema } from "effect"
import { Command, Component, UiSchema } from "effect/ui"
import { BrowserHost, Html, HtmlSubscription } from "effect/ui/html"
import { Button } from "effect/ui/kit"

const connectivity = (online: boolean | null) => {
  if (online === null) {
    return "Connecting"
  }

  return online ? "Online" : "Offline"
}

const Message = UiSchema.TaggedEnum({
  RequestedTime: {},
  Tick: { millis: Schema.Finite },
  Online: { online: Schema.Boolean },
  DockChanged: { docked: Schema.Boolean }
})

class ReadTime extends Command.Service<ReadTime>()("shell/ReadTime", {
  success: Message
}) {
  static readonly layer = this.toLayer(() =>
    Clock.currentTimeMillis.pipe(Effect.map((millis) => Message.Tick({ millis })))
  )
}

export const Shell = Html.component({
  name: "Shell",
  model: Schema.Struct({
    online: Schema.NullOr(Schema.Boolean),
    docked: Schema.Boolean,
    millis: Schema.NullOr(Schema.Finite)
  }),
  message: Message
}).make({
  init: () => ({ online: null, docked: false, millis: null }),
  update: {
    RequestedTime: ($) => $.run(ReadTime.make({})),
    Tick: ($, { millis }) => $.evolve({ millis }),
    Online: ($, { online }) => $.evolve({ online }),
    DockChanged: ($, { docked }) => $.evolve({ docked })
  },
  subscriptions: () => [
    HtmlSubscription.onConnectivity((online) => Message.Online({ online })),
    HtmlSubscription.onMediaQuery("(min-width: 75rem)", (docked) => Message.DockChanged({ docked }))
  ],
  view: (h, model) => h.main(
    h.p(model.docked ? "Docked" : "Compact"),
    h.p(connectivity(model.online)),
    Button(h, { onPress: Message.RequestedTime() }).children("Read clock"),
    h.output(String(model.millis ?? "—"))
  )
}).pipe(Component.provide(ReadTime.layer))

export const mount = (root: Parameters<typeof BrowserHost.mount>[2]) =>
  BrowserHost.mount(Shell, {}, root)
```

Resolve a real container in the DOM-enabled browser entry. Launch the mount
layer with `Layer.launch` in the app runtime; interrupt that fiber on teardown
or hot replacement. `BrowserHost.mountEffect` exposes the root for scoped
interaction. Provide platform layers there and feature clients once near the
component. Map typed command failures into explicit messages. Use a keyed
`Subscription.make` for service streams; let the host retire obsolete listeners.

**One writer per external fact.** Only `HtmlSubscription.onConnectivity`
drives `online`. Handle the offline-to-online edge in `Online` and issue one
pending-sync command there. `Tick` updates time only; sampling connectivity
there can consume the edge. Feed a mounted test `offline → edit → Tick →
Online(true) → Online(true)` and count exactly one sync through a fake layer.

## Kit chooser

Inspect `node_modules/effect/src/ui/kit/` **before building a custom control**.
Read the part anatomy, event schemas, focus and keyboard behavior in the
installed module. Check its export in `index.ts`; task names are not always
component names.

| Task | 4.2.2 primitive and decision |
| --- | --- |
| Invoke an action | `Button` with a message in `onPress` |
| Edit in a modal / confirm a destructive action | `Dialog` / `AlertDialog` |
| Temporary side panel | `Drawer`; use an ordinary region when permanently docked |
| Label, description and validation | `Field` with `Input`; group related fields with `Fieldset` |
| Form membership | `Checkbox` or `CheckboxGroup` |
| Persistent on/off setting / pressed action | `Switch` / `Toggle` |
| Segmented choice | `ToggleGroup`; use `RadioGroup` for radio semantics |
| One visible panel among peers | `Tabs` |
| Disclosure | `Collapsible` for one section, `Accordion` for related sections |
| Anchored contextual content | `Popover`; use `Menu` for menu actions |
| Work completion | `Progress`; `Meter` measures a value instead |
| Roving focus among actions | `Toolbar` |
| Navigation | `NavigationLinks` for links, `NavigationMenu` for richer panels |

Two 4.2.2 traps:

- `Button` throws at render if the projected element has a raw `onClick`
  (including a chained click handler) alongside `onPress`. Use one press
  message; test pointer, Enter and Space. `focusableWhenDisabled` also owns click.
- Single-select `ToggleGroup` emits `Toggled` with `value: []` when the pressed
  item is clicked again. For a required choice keep the current value. For a
  clearable choice store `[]` and render no pressed item. Test both re-clicks.

```ts test
import { it } from "@effect/vitest"
import { Effect, Schema } from "effect"
import { UiSchema } from "effect/ui"
import { Html } from "effect/ui/html"
import { HtmlLocator, HtmlPlay } from "effect/ui/html/testing"
import { makeToggleGroup } from "effect/ui/kit"
import { TestHost } from "effect/ui/testing"

const Mode = Schema.Literals(["grid", "list"])
const Layout = makeToggleGroup({ value: Mode })
const Message = UiSchema.TaggedEnum({ Chose: { value: Schema.Array(Mode) } })

export const Picker = Html.component({
  name: "Picker",
  model: Schema.Struct({ mode: Mode }),
  message: Message
}).make({
  init: () => ({ mode: "grid" }),
  update: {
    Chose: ($, { value }) => $.evolve({ mode: value[0] ?? $.model.mode })
  },
  view: (h, model) => Layout(h, {
    props: { value: [model.mode], items: Mode.literals.map((value) => ({ value })) },
    onEmit: ({ value }) => Message.Chose({ value }),
    view: (parts) => parts.root(h.div.attr("aria-label", "Layout")).children(
      Mode.literals.map((value) => parts.item({ element: h.button, value }).children(value))
    )
  })
})

it.effect("keeps the required mode pressed when selected twice", () =>
  Effect.gen(function* checkPicker() {
    const play = yield* HtmlPlay.make(Picker, {})
    const list = HtmlLocator.role("button", { name: "list" })
    yield* play.click(list)
    yield* play.click(list)
    yield* play.expect(list).toHaveAttribute("aria-pressed", "true")
  }).pipe(Effect.provide(TestHost.layer()))
)
```

Use `HtmlPlay` here because the child must handle the press and emit a change
back to its parent. A parent-only scene does not run the child's update.

## Overlays and docking

Kit parts project behavior onto elements you supply. The popup need not be
a native dialog. Compose trigger, portal, popup, title and description; handle
open/close requests in the parent. Project initial focus onto the editable
field or, for an irreversible action, **Cancel**.

```ts
import { Schema } from "effect"
import { constUndefined } from "effect/Function"
import { UiSchema } from "effect/ui"
import { Html } from "effect/ui/html"
import { AlertDialog, Button } from "effect/ui/kit"

const Message = UiSchema.TaggedEnum({ Open: {}, Cancel: {}, Discard: {} })

export const Draft = Html.component({
  name: "Draft",
  model: Schema.Struct({ open: Schema.Boolean, text: Schema.String }),
  message: Message
}).make({
  init: () => ({ open: false, text: "Unsaved draft" }),
  update: {
    Open: ($) => $.evolve({ open: true }),
    Cancel: ($) => $.evolve({ open: false }),
    Discard: ($) => $.evolve({ open: false, text: "" })
  },
  view: (h, model) => AlertDialog(h, {
    props: { open: model.open },
    onEmit: {
      RequestedOpen: () => Message.Open(),
      RequestedClose: () => Message.Cancel(),
      Settled: constUndefined
    },
    view: (parts) => h.div(
      h.p(model.text),
      parts.trigger(h.button).children("Discard draft"),
      parts.portal(h.div)?.children(
        parts.popup(h.div).children(
          parts.title(h.h2).children("Discard draft?"),
          parts.description(h.p).children("Unsaved changes will be lost."),
          parts.initialFocus(parts.close(h.button)).children("Cancel"),
          Button(h, { onPress: Message.Discard() }).children("Discard")
        )
      )
    )
  })
})
```

Suspend global Escape shortcuts while a local popover, drawer or dialog
owns dismissal. Do not close two layers on one key. In Playwright, use
`getByRole("alertdialog", { name: "Discard draft?" })`, check Cancel focus,
Tab containment, Escape, restored trigger focus and unchanged text. Query
the page for portalled content, not only descendants of the trigger.

Use CSS for visual reflow. Use `HtmlSubscription.onMediaQuery` when behavior
changes: switch between a modal drawer and an always-visible sidebar. On
docking retire the overlay, its focus trap and dismissal listener. Resize
with the drawer open, then narrow again: assert one navigation landmark,
predictable focus and no spontaneous reopening.

## Isolate browser storage

Read `localStorage` pending edits separately from `sessionStorage` selection.
Wrap access **including the storage getter** in `Effect.try` in the browser
adapter. A missing key supplies its empty default; a thrown read or broken
JSON is not absence. Here the two effects supply raw strings after that step.

```ts test
import { it } from "@effect/vitest"
import { Context, Effect, Layer, Ref, Schema } from "effect"
import { expect } from "vitest"

class RecoveryRequired extends Schema.TaggedError<RecoveryRequired, {
  readonly brand: unique symbol
}>()("RecoveryRequired", {}) {}

const Edits = Schema.Array(Schema.String)

class Persistence extends Context.Service<Persistence, {
  readonly save: (values: typeof Edits.Type) => Effect.Effect<void, RecoveryRequired>
}>()("Browser/Persistence") {}

const locked = Layer.succeed(Persistence, {
  save: Effect.fn("Persistence.locked")(() => new RecoveryRequired())
})

const selectPersistence = (writable: boolean, live: Layer.Layer<Persistence>) =>
  writable ? live : locked

const pending = Schema.decodeUnknownEffect(Schema.fromJsonString(Edits))
const selection = Schema.decodeUnknownEffect(Schema.fromJsonString(Schema.NullOr(Schema.String)))

const restore = Effect.fn("Browser.restore")(function* restore(
  local: Effect.Effect<string, Error>, session: Effect.Effect<string, Error>
) {
  const edits = yield* local.pipe(Effect.flatMap(pending), Effect.match({
    onSuccess: (values) => ({ values, writable: true }),
    onFailure: () => ({ values: [], writable: false })
  }))

  const selected = yield* session.pipe(
    Effect.flatMap(selection),
    Effect.orElseSucceed(() => null)
  )

  return { edits, selected }
})

it.effect("isolates stale selection from pending edits and locks corrupt storage", () =>
  Effect.gen(function* checkStorage() {
    const valid = yield* restore(Effect.succeed('["edit"]'), Effect.succeed("{"))
    expect(valid).toEqual({ edits: { values: ["edit"], writable: true }, selected: null })
    const broken = yield* restore(Effect.succeed("{"), Effect.succeed('"a"'))
    expect(broken.edits.writable).toBe(false)
    expect(broken.selected).toBe("a")

    const writes = yield* Ref.make(0)

    const live = Layer.succeed(Persistence, {
      save: Effect.fn("Persistence.save")(() => Ref.update(writes, (n) => n + 1))
    })

    const failure = yield* Persistence.use((store) => store.save([])).pipe(
      Effect.provide(selectPersistence(broken.edits.writable, live)),
      Effect.flip
    )

    expect(failure).toBeInstanceOf(RecoveryRequired)
    expect(yield* Ref.get(writes)).toBe(0)
  }))
```

Select the persistence layer **before** mounting autosave. On `writable: false`
show a recovery error and provide a non-writing service whose save fails
explicitly. Preserve the raw bytes until recovery or explicit reset. Verify
with a write spy that startup, edits, reconnect and unmount never overwrite
corrupt data, including when the browser denies access.

## Session and time

Bootstrap via authenticated, non-cacheable `GET /api/identity` on the app
origin. Require the server to verify `Sec-Fetch-Site: same-origin`, the exact
allowed Host and any Origin, plus the session itself. Browser code cannot set
fetch metadata. Fail closed on missing metadata for this browser-only route;
a static client marker alone proves nothing. Keep credentials out of HTML,
storage, URLs and static bundles; prefer an HttpOnly session cookie. Apply
the same [origin and authorization policy](./http.md) before WS upgrades.

Stamp `completedAt` from `DateTime.now` when the response completes, not
from page load, request start or a periodic tick. For `[approvedAt, expiresAt)`
accept equality at approval and reject equality at expiry. Test both edges
and a response crossing expiry; the server rechecks at the actual mutation.

```ts test
import { it } from "@effect/vitest"
import { DateTime, Effect, Schema } from "effect"
import { TestClock } from "effect/testing"
import { expect } from "vitest"

const Approval = Schema.Struct({
  approvedAt: Schema.DateTimeUtc,
  expiresAt: Schema.DateTimeUtc
})

const checkResponse = Effect.fn("Session.checkResponse")(function* checkResponse(
  response: Effect.Effect<typeof Approval.Type>
) {
  const { approvedAt, expiresAt } = yield* response
  const completedAt = yield* DateTime.now

  return DateTime.isGreaterThanOrEqualTo(completedAt, approvedAt) &&
    DateTime.isLessThan(completedAt, expiresAt)
})

it.effect("uses the response clock, including approval and excluding expiry", () =>
  Effect.gen(function* checkWindow() {
    const approval = Approval.make({
      approvedAt: DateTime.makeUnsafe(1000),
      expiresAt: DateTime.makeUnsafe(2000)
    })

    yield* TestClock.setTime(999)
    expect(yield* checkResponse(TestClock.setTime(1000).pipe(Effect.as(approval)))).toBe(true)
    expect(yield* checkResponse(TestClock.setTime(2000).pipe(Effect.as(approval)))).toBe(false)
  }))
```

## Bundle boundary

Use a separate DOM-enabled app config. Call `Bun.build` with
`target: "browser"`, `env: "disable"`, `metafile: true` and no public
output directory. Fail on unsuccessful builds or a missing metafile before
writing files. Inspect every key in `result.metafile.inputs`: resolve relative
to the build root, canonicalize symlinks, and require path-segment containment
in explicit client, contract and approved dependency roots. Reject unknown
virtual inputs and unexpected externals. Publish only validated outputs and
local assets. A fixture importing a server-only package through a barrel must
fail the build. Keep [E2E fixtures app-owned](./architecture.md#workspaces-and-dependency-direction).

## Responsive layout and charts

Use semantic spacing, surface, text and focus tokens. Lay out a flat 12-column
Bento mosaic; keep source order meaningful when panels stack. Use bounded
`auto-fill` tracks to keep a sparse last row from stretching across the screen.

```css
:root { --gap: 1rem; --surface: #fff; --ink: #172135; --focus: #184ecc; }
.mosaic, .cards { display: grid; gap: var(--gap); align-items: stretch; }
.mosaic { grid-template-columns: repeat(12, minmax(0, 1fr)); }
.mosaic > * { grid-column: span 12; min-width: 0; }
@media (min-width: 60rem) {
  .mosaic > .summary { grid-column: span 8; }
  .mosaic > .aside { grid-column: span 4; }
}
.cards { grid-template-columns: repeat(auto-fill, minmax(min(100%, 18rem), 22rem)); }
.card { display: flex; flex-direction: column; min-width: 0; background: var(--surface); color: var(--ink); }
.card > footer { margin-top: auto; }
:focus-visible { outline: 2px solid var(--focus); }
```

A scaled SVG `viewBox` can shrink nominal 12px labels below readability.
Use container queries to swap to a compact chart with fewer ticks, HTML
labels or an accessible data table. In Playwright at **375 / 1440 / 2560px**
wait for fonts and layout. For each visible SVG text node require a non-null
`getScreenCTM()` matrix `m`; multiply `parseFloat(getComputedStyle(node).fontSize)`
by `Math.hypot(m.c, m.d)` (scale along the local vertical axis). Require
**≥12px rendered text** and **0px document overflow** (`scrollWidth - clientWidth`
on the document element). Check long labels and sparse and dense grids;
clipping or hiding horizontal overflow is not a fix.
