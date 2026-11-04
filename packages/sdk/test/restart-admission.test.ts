import { expect } from "bun:test"
import { Effect, Fiber } from "effect"
import { it } from "../../core/test/lib/effect"
import { assertFailedPreparation, assertLiveChild, assertPreparing, restartFixture } from "../../server/test/fixture/restart"
import { OpenCode } from "../src/effect"

it.live("SDK preparation excludes new admission without waiting for recovered model completion", () =>
  Effect.gen(function* () {
    const fixture = yield* restartFixture
    const startup = yield* OpenCode.create(fixture.options, { overrides: fixture.overrides }).pipe(Effect.forkScoped)
    const admission = yield* Fiber.join(startup).pipe(
      Effect.flatMap((sdk) => sdk.sessions.prompt({ sessionID: fixture.ids.child, text: "New work" })),
      Effect.forkScoped)
    yield* assertPreparing(fixture, startup, admission)
    yield* Fiber.join(admission)
    yield* assertLiveChild(fixture)
    const sdk = yield* Fiber.join(startup)
    const history = yield* sdk.sessions.context({ sessionID: fixture.ids.child })
    expect(history.some((message) => message.type === "idle")).toBe(false)
  }),
)

for (const mode of ["failure", "cancel"] as const) {
  it.live(`SDK recovery ${mode} never exposes a healthy host`, () => Effect.gen(function* () {
    const fixture = yield* restartFixture
    const startup = yield* OpenCode.create(fixture.options, { overrides: fixture.overrides }).pipe(Effect.forkScoped)
    yield* assertFailedPreparation(fixture, startup, mode)
  }))
}
