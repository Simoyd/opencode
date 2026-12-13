import { expect } from "bun:test"
import { DatabaseSync } from "node:sqlite"
import path from "node:path"
import { Deferred, Effect, Fiber, Schema } from "effect"
import { HttpServer } from "effect/http"
import { Session } from "@opencode/schema/session"
import { tmpdirScoped } from "../../core/test/fixture/tmpdir"
import { it } from "../../core/test/lib/effect"
import { ServerProcess } from "../src/process"
import { restartFixture } from "./fixture/restart"

for (const mode of ["unowned", "exclusive", "managed"] as const) {
  it.live(`${mode} server only sweeps restart claims with lifetime ownership`, () =>
    Effect.gen(function* () {
      const directory = yield* tmpdirScoped()
      const options = {
        hostname: "127.0.0.1", port: 0, password: "fixture-only",
        database: { path: path.join(directory.path, "restart.db") },
        config: { directory: directory.path, project: false, claude: false },
        models: { fetch: false }, fs: { filewatcher: false },
        experimental: { externalPlugins: false },
      }
      const headers = { authorization: `Basic ${btoa("opencode:fixture-only")}`, "content-type": "application/json" }
      const id = yield* Effect.gen(function* () {
        const server = yield* ServerProcess.start<never, never>(options)
        const response = yield* Effect.promise(() => fetch(new URL("/api/session", HttpServer.formatAddress(server.address)), {
          method: "POST", headers, body: JSON.stringify({ location: { directory: directory.path } }),
        }))
        expect(response.status).toBe(200)
        return Schema.decodeUnknownSync(Schema.Struct({ data: Schema.toEncoded(Session.Info) }))(
          yield* Effect.promise(() => response.json()),
        ).data.id
      }).pipe(Effect.scoped)
      const database = yield* Effect.acquireRelease(
        Effect.sync(() => new DatabaseSync(options.database.path)),
        (db) => Effect.sync(() => db.close()),
      )
      // An exhausted real claim proves startup calls the existing engine without a model/provider.
      database.prepare("UPDATE session_v2 SET time_suspended = 1, resume_attempts = 10 WHERE id = ?").run(id)
      const server = yield* ServerProcess.start<never, never>(
        { ...options, experimental: { ...options.experimental, restartContinuity: mode === "exclusive" } },
        mode === "managed" ? { onListen: () => Effect.succeed(Effect.void) } : undefined,
      )
      // start itself is the admission barrier; an HTTP round trip or polling here hides the race.
      expect(database.prepare("SELECT time_suspended, resume_attempts FROM session_v2 WHERE id = ?").get(id))
        .toMatchObject(mode === "unowned"
          ? { time_suspended: 1, resume_attempts: 10 }
          : { time_suspended: null, resume_attempts: 0 })
      const response = yield* Effect.promise(() => fetch(new URL("/api/info", HttpServer.formatAddress(server.address)), { headers }))
      expect(response.status).toBe(200)
      yield* Effect.promise(() => response.arrayBuffer())
      const claim = Effect.sync(() => database.prepare("SELECT time_suspended, resume_attempts FROM session_v2 WHERE id = ?").get(id))
      if (mode === "unowned") {
        expect(yield* claim).toMatchObject({ time_suspended: 1, resume_attempts: 10 })
        return
      }
      expect(yield* claim).toMatchObject({ time_suspended: null, resume_attempts: 0 })
      const messages = yield* Effect.promise(() => fetch(new URL(`/api/session/${id}/message`, HttpServer.formatAddress(server.address)), { headers }).then((response) => response.json()))
      expect(messages).toMatchObject({ data: [{ type: "idle", outcome: "failed", error: { type: "aborted" } }] })
    }),
  )
}

it.live("process keeps admission closed during boot but exposes ready while recovered model I/O is held", () =>
  Effect.gen(function* () {
    const fixture = yield* restartFixture
    const providerEntered = yield* Deferred.make<void>()
    const provider = yield* Effect.acquireRelease(Effect.sync(() => Bun.serve({
      hostname: "127.0.0.1", port: 0,
      fetch: () => {
        Deferred.doneUnsafe(providerEntered, Effect.void)
        return new Response(new ReadableStream(), { headers: { "content-type": "text/event-stream" } })
      },
    })), (server) => Effect.promise(() => server.stop(true)))
    const listening = yield* Deferred.make<string>()
    const release = yield* Deferred.make<void>()
    const startup = yield* ServerProcess.start({
      ...fixture.options, hostname: "127.0.0.1", port: 0, password: "fixture-only",
      config: { ...fixture.options.config, content: JSON.stringify({
        model: "held/model", providers: { held: {
          package: "aisdk:@ai-sdk/openai-compatible",
          settings: { baseURL: `${provider.url}v1`, apiKey: "fixture-only" }, models: { model: {} },
        } },
      }) },
    }, { onListen: (address) => Deferred.succeed(listening, HttpServer.formatAddress(address)).pipe(
      Effect.andThen(Deferred.await(release)), Effect.as(Effect.void)) }).pipe(Effect.forkScoped)
    const base = yield* Deferred.await(listening)
    const request = (endpoint: string, body?: unknown) => Effect.promise(() => fetch(new URL(endpoint, base), {
      method: body === undefined ? "GET" : "POST",
      headers: { authorization: `Basic ${btoa("opencode:fixture-only")}`, "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
    }))
    expect((yield* request("/api/info")).status).toBe(503)
    const denied = yield* request(`/api/session/${fixture.ids.child}/prompt`, { text: "Too early" })
    expect(denied.status).toBe(503)
    expect(yield* Effect.promise(() => denied.json())).toMatchObject({ code: "service_starting" })
    expect(fixture.claim(fixture.ids.child)).toBeNull()
    yield* Deferred.succeed(release, undefined)
    yield* Fiber.join(startup)
    // Direct children now recover their own claimed execution instead of being discarded at boot.
    expect(fixture.claim(fixture.ids.orphan)).not.toBeNull()
    yield* Deferred.await(providerEntered).pipe(Effect.timeout("3 seconds"))
    expect(fixture.claim(fixture.ids.parent)).not.toBeNull()
    expect((yield* request("/api/info")).status).toBe(200)
  }),
)
