import { expect } from "bun:test"
import path from "node:path"
import { DatabaseSync } from "node:sqlite"
import { Session } from "@opencode/schema/session"
import { SessionExecution } from "@opencode/core/session/execution"
import { SessionStore } from "@opencode/core/session/store"
import { SessionRunnerModel } from "@opencode/core/session/runner/model"
import { Cause, Context, Deferred, Effect, Exit, Fiber, Layer, Schema } from "effect"
import { tmpdirScoped } from "../../../core/test/fixture/tmpdir"
import { ServerFetch } from "../../src/fetch"

// Runtime-profile overrides decorate the real store and execution graph. Only model
// resolution is held; no alternate execution or recovery implementation participates.
export const restartFixture = Effect.gen(function* () {
  const directory = yield* tmpdirScoped("restart-admission-")
  const options = {
    database: { path: path.join(directory.path, "restart.db") },
    config: { directory: directory.path, project: false, claude: false },
    models: { fetch: false }, fs: { filewatcher: false },
    experimental: { externalPlugins: false },
  }
  const ids = yield* Effect.gen(function* () {
    const handler = yield* ServerFetch.make(options)
    const create = (parentID?: Session.ID) => request(handler, "/api/session", {
      location: { directory: directory.path }, parentID,
    }).pipe(Effect.flatMap((response) => Effect.promise(() => response.json())),
      Effect.map(Schema.decodeUnknownSync(Schema.Struct({ data: Schema.toEncoded(Session.Info) }))),
      Effect.map((result) => Session.ID.make(result.data.id)))
    const parent = yield* create()
    return { parent, orphan: yield* create(parent), child: yield* create(parent) }
  }).pipe(Effect.scoped)
  const db = yield* Effect.acquireRelease(Effect.sync(() => new DatabaseSync(options.database.path)),
    (db) => Effect.sync(() => db.close()))
  db.prepare("UPDATE session_v2 SET time_suspended = 1 WHERE id IN (?, ?)").run(ids.parent, ids.orphan)
  const entered = yield* Deferred.make<void>()
  const release = yield* Deferred.make<void, Error>()
  const model = yield* Deferred.make<void>()
  const childModel = yield* Deferred.make<void>()
  const orphanModel = yield* Deferred.make<void>()
  const execution = yield* Deferred.make<SessionExecution.Interface>()
  const overrides = [
    SessionStore.node.replace(SessionStore.node.mapLayer((base) => Layer.effect(SessionStore.Service,
      Effect.map(SessionStore.Service, (store) => ({
        ...store,
        listSuspended: () => Deferred.succeed(entered, undefined).pipe(
          Effect.andThen(Deferred.await(release).pipe(Effect.orDie)),
          Effect.andThen(store.listSuspended())),
      }))).pipe(Layer.provide(base)))),
    SessionExecution.node.replace(SessionExecution.node.mapLayer((base) => base.pipe(
      Layer.tap((context) => Deferred.succeed(execution, Context.get(context, SessionExecution.Service)))))),
    SessionRunnerModel.node.replace(Layer.succeed(SessionRunnerModel.Service, {
      select: (session) => Deferred.succeed(session.id === ids.parent ? model : session.id === ids.orphan ? orphanModel : childModel, undefined)
        .pipe(Effect.andThen(Effect.never)),
      resolve: () => Effect.die("model selection is held"),
    })),
  ]
  const claim = (id: Session.ID) => db.prepare("SELECT time_suspended FROM session_v2 WHERE id = ?").get(id)?.time_suspended
  return { options, ids, entered, release, model, childModel, orphanModel, execution, overrides, claim }
})

export const request = (handler: (request: Request) => Promise<Response>, endpoint: string, body?: unknown) =>
  Effect.promise(() => handler(new Request(`http://opencode.local${endpoint}`, {
    method: body === undefined ? "GET" : "POST",
    headers: { "content-type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  })))

export const assertPreparing = Effect.fn(function* <A, E>(
  fixture: Effect.Success<typeof restartFixture>, startup: Fiber.Fiber<A, E>, admission: Fiber.Fiber<unknown, unknown>,
) {
  yield* Deferred.await(fixture.entered)
  yield* Effect.yieldNow
  expect(startup.pollUnsafe()).toBeUndefined()
  expect(admission.pollUnsafe()).toBeUndefined()
  expect(fixture.claim(fixture.ids.orphan)).toBe(1)
  expect(fixture.claim(fixture.ids.child)).toBeNull()
  yield* Deferred.succeed(fixture.release, undefined)
})

export const assertFailedPreparation = Effect.fn(function* <A, E>(
  fixture: Effect.Success<typeof restartFixture>, startup: Fiber.Fiber<A, E>, mode: "failure" | "cancel",
) {
  yield* Deferred.await(fixture.entered)
  expect(startup.pollUnsafe()).toBeUndefined()
  if (mode === "cancel") yield* Fiber.interrupt(startup)
  if (mode === "failure") yield* Deferred.fail(fixture.release, new Error("recovery dependency failed"))
  const exit = yield* Fiber.join(startup).pipe(Effect.exit)
  expect(Exit.isFailure(exit)).toBe(true)
  if (Exit.isFailure(exit)) {
    if (mode === "cancel") expect(Cause.hasInterruptsOnly(exit.cause)).toBe(true)
    if (mode === "failure") expect(Cause.pretty(exit.cause)).toContain("recovery dependency failed")
  }
  expect(fixture.claim(fixture.ids.orphan)).toBe(1)
})

export const assertLiveChild = Effect.fn(function* (fixture: Effect.Success<typeof restartFixture>) {
  const execution = yield* Deferred.await(fixture.execution)
  // The recovered parent is held at model resolution, yet startup/admission already returned.
  yield* Deferred.await(fixture.model)
  yield* Deferred.await(fixture.childModel)
  yield* Deferred.await(fixture.orphanModel)
  expect(yield* execution.isActive(fixture.ids.parent)).toBe(true)
  expect(yield* execution.isActive(fixture.ids.orphan)).toBe(true)
  expect(fixture.claim(fixture.ids.orphan)).not.toBeNull()
  expect(yield* execution.isActive(fixture.ids.child)).toBe(true)
  expect(fixture.claim(fixture.ids.child)).not.toBeNull()
})
