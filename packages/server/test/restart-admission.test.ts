import { expect } from "bun:test"
import { Effect, Fiber } from "effect"
import { it } from "../../core/test/lib/effect"
import { ServerFetch } from "../src/fetch"
import { assertFailedPreparation, assertLiveChild, assertPreparing, request, restartFixture } from "./fixture/restart"

it.live("fetch preparation excludes new admission without waiting for recovered model completion", () =>
  Effect.gen(function* () {
    const fixture = yield* restartFixture
    const startup = yield* ServerFetch.make(fixture.options, { overrides: fixture.overrides }).pipe(Effect.forkScoped)
    const admission = yield* Fiber.join(startup).pipe(
      Effect.flatMap((handler) => request(handler, `/api/session/${fixture.ids.child}/prompt`, { text: "New work" })),
      Effect.forkScoped)
    yield* assertPreparing(fixture, startup, admission)
    const response = yield* Fiber.join(admission)
    expect(response.status).toBe(200)
    yield* Effect.promise(() => response.arrayBuffer())
    yield* assertLiveChild(fixture)
    const handler = yield* Fiber.join(startup)
    const history = yield* request(handler, `/api/session/${fixture.ids.child}/message`)
    expect(history.status).toBe(200)
    expect(JSON.stringify(yield* Effect.promise(() => history.json()))).not.toContain('"type":"idle"')
  }),
)

for (const mode of ["failure", "cancel"] as const) {
  it.live(`fetch recovery ${mode} never exposes a healthy handler`, () => Effect.gen(function* () {
    const fixture = yield* restartFixture
    const startup = yield* ServerFetch.make(fixture.options, { overrides: fixture.overrides }).pipe(Effect.forkScoped)
    yield* assertFailedPreparation(fixture, startup, mode)
  }))
}
