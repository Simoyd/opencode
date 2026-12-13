export * as Database from "./database.js"

import { EffectDrizzleSqlite } from "./drizzle.js"
import { sqliteLayer } from "#sqlite"
import { Context, Effect, Layer, Schema, Semaphore } from "effect"
import type { SqlClient } from "effect/sql"
import { Global } from "@opencode/util/global"
import { closeSync, existsSync, openSync } from "node:fs"
import { chmod, realpath } from "node:fs/promises"
import { isAbsolute, join, resolve } from "path"
import { SidecarEnvironment } from "@opencode/util/sidecar-environment"
import { DatabaseMigration } from "./migration.js"
import { makeGlobalNode } from "@opencode/util/effect/app-node"

const makeDatabase = EffectDrizzleSqlite.makeWithDefaults()
type DatabaseShape = Effect.Success<typeof makeDatabase>

export interface Interface {
  db: DatabaseShape
}

export const Options = Schema.Struct({
  path: Schema.optional(Schema.String),
})
export type Options = typeof Options.Type

export class Service extends Context.Service<Service, Interface>()("@opencode/storage/Database") {}

// The bootstrap lock is scoped to the database being built, never to this
// module: on workerd every Durable Object in an isolate shares module state, and
// releasing a shared semaphore resumes the waiting object's fiber inside the
// releasing object's I/O context, where its first storage call is rejected as
// cross-object I/O.
// Only a database file the user opens imports their legacy auth.json; in-memory and injected databases belong to
// embedders and tests, which must not pick up the user's credentials.
const databaseLayer = (lock: Effect.Effect<Semaphore.Semaphore>, legacyCredentials = false, privateProfile = false) =>
  Layer.effect(
    Service,
    Effect.gen(function* () {
      const db = yield* makeDatabase
      // Durable Object SQLite rejects tuning pragmas and `PRAGMA foreign_keys` (which it enforces by default).
      if (!EffectDrizzleSqlite.managesTransactionsNatively(db.$client)) {
        yield* db.run("PRAGMA journal_mode = WAL")
        yield* db.run("PRAGMA synchronous = NORMAL")
        yield* db.run("PRAGMA busy_timeout = 5000")
        yield* db.run("PRAGMA cache_size = -64000")
        yield* db.run("PRAGMA foreign_keys = ON")
      }
      const semaphore = yield* lock
      yield* semaphore.withPermit(
        DatabaseMigration.apply(db, { legacyCredentials }).pipe(
          Effect.andThen(privateProfile ? DatabaseMigration.resetPrivateSessionOverrides(db) : Effect.void),
        ),
      )

      return { db }
    }).pipe(Effect.orDie),
  )

// Two instances over one file bootstrap the same schema, so file databases
// share a lock per path. Each in-memory database is its own connection.
const locks = new Map<string, Semaphore.Semaphore>()

function lockFor(filename: string) {
  const existing = locks.get(filename)
  if (existing) return existing
  const lock = Semaphore.makeUnsafe(1)
  locks.set(filename, lock)
  return lock
}

export function layer(options: Options = { path: ":memory:" }) {
  return Layer.unwrap(
    Effect.gen(function* () {
      const provide = (filename: string, privateProfile = false) =>
        (filename === ":memory:"
          ? databaseLayer(Semaphore.make(1))
          : databaseLayer(Effect.succeed(lockFor(filename)), true, privateProfile)
        ).pipe(Layer.provide(sqliteLayer({ filename })))
      const filename = options.path ?? ":memory:"
      if (filename === ":memory:") return provide(filename)
      const file = isAbsolute(filename) ? filename : join((yield* Global.Service).data, filename)
      yield* Effect.promise(() => restrictToOwner(file))
      const isolated = SidecarEnvironment.isolatedPaths()
      // The trusted launcher isolation context AND its exact database select the reset.
      // An arbitrary SDK database in the same process is not an OCA private database.
      const privateProfile = isolated !== undefined && resolve(file) === resolve(join(isolated.data, "opencode-v2.db"))
      if (
        privateProfile &&
        (yield* Effect.promise(() => realpath(file))) !==
          join(yield* Effect.promise(() => realpath(isolated.data)), "opencode-v2.db")
      )
        return yield* Effect.die(
          new Error("The private database must not alias a database outside its isolation data directory"),
        )
      return provide(file, privateProfile)
    }),
  )
}

// SQLite creates new sidecars with the database's mode, but does not tighten existing sidecars.
// Windows relies on the user profile directory's inherited ACLs instead of POSIX modes.
async function restrictToOwner(filename: string) {
  // Opening and closing an existing database can release another connection's POSIX locks.
  // Create missing files synchronously so another fiber cannot open one before it is restricted.
  // Windows also needs the file to exist before the private database identity check.
  if (!existsSync(filename)) closeSync(openSync(filename, "a", 0o600))
  if (process.platform === "win32") return
  await chmod(filename, 0o600)
  await Promise.all(
    [`${filename}-wal`, `${filename}-shm`].map((file) =>
      chmod(file, 0o600).catch((error: NodeJS.ErrnoException) => {
        if (error.code !== "ENOENT") throw error
      }),
    ),
  )
}

// The database service over an injected SqlClient, for runtimes that receive
// database storage instead of opening a filesystem path. Any client provided
// here still goes through the pragma guards and migrations; Global is required
// because migrations may read it (the v1 import). The lock is created per build
// because every Durable Object builds this layer over its own storage.
export const layerFromClient: Layer.Layer<Service, never, SqlClient.SqlClient | Global.Service> = databaseLayer(
  Semaphore.make(1),
)

export function configured(options?: Options) {
  return makeGlobalNode({ service: Service, layer: layer(options), deps: [Global.node] })
}

/** `configured`, but over an injected SqlClient layer instead of a filesystem path. */
export function configuredClient(client: Layer.Layer<SqlClient.SqlClient>) {
  return makeGlobalNode({
    service: Service,
    layer: layerFromClient.pipe(Layer.provide(client)),
    deps: [Global.node],
  })
}

export const node = configured({ path: ":memory:" })
