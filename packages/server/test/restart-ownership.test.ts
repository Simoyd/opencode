import { expect } from "bun:test"
import { DatabaseSync } from "node:sqlite"
import path from "node:path"
import { Effect, Schedule, Schema } from "effect"
import { HttpServer } from "effect/http"
import { Session } from "@opencode/schema/session"
import { tmpdirScoped } from "../../core/test/fixture/tmpdir"
import { it } from "../../core/test/lib/effect"
import { ServerProcess } from "../src/process"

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
      const response = yield* Effect.promise(() => fetch(new URL("/api/info", HttpServer.formatAddress(server.address)), { headers }))
      expect(response.status).toBe(200)
      yield* Effect.promise(() => response.arrayBuffer())
      const claim = Effect.sync(() => database.prepare("SELECT time_suspended, resume_attempts FROM session_v2 WHERE id = ?").get(id))
      if (mode === "unowned") {
        expect(yield* claim).toMatchObject({ time_suspended: 1, resume_attempts: 10 })
        return
      }
      yield* claim.pipe(Effect.repeat({ until: (row) => row?.time_suspended === null, schedule: Schedule.spaced("10 millis") }), Effect.timeout("3 seconds"))
      expect(yield* claim).toMatchObject({ time_suspended: null, resume_attempts: 0 })
      const messages = yield* Effect.promise(() => fetch(new URL(`/api/session/${id}/message`, HttpServer.formatAddress(server.address)), { headers }).then((response) => response.json()))
      expect(messages).toMatchObject({ data: [{ type: "idle", outcome: "failed", error: { type: "aborted" } }] })
    }),
  )
}
