import { describe, expect, test } from "bun:test"
import { chmod, mkdir, stat, writeFile } from "node:fs/promises"
import path from "path"
import { Effect, Layer } from "effect"
import { Database } from "@opencode/core/database/database"
import { Global } from "@opencode/util/global"
import { tmpdir } from "./fixture/tmpdir"
import { withEnv } from "./fixture/env"
import { sql } from "drizzle-orm"

const resetID = "20261104000000_oca_private_session_permission_reset"
const privateEnv = (root?: string) => ({
  OPENCODE_AVALONIA_ENVIRONMENT_ROOT: root,
  OPENCODE_CONFIG_DIR: undefined,
  OPENCODE_DB: undefined,
  OPENCODE_PLUGIN_META_FILE: undefined,
  OPENCODE_CONFIG: undefined,
  OPENCODE_CONFIG_CONTENT: undefined,
  OPENCODE_AUTH_CONTENT: undefined,
})

const openDatabase = <A, E>(filename: string, effect: Effect.Effect<A, E, Database.Service>) =>
  Effect.scoped(effect.pipe(Effect.provide(Database.layer({ path: filename })))).pipe(
    Effect.provideService(Global.Service, Global.make({ data: path.dirname(filename) })),
  )

test("fresh private database opens before identity validation and reopening preserves new overrides", async () => {
  await using tmp = await tmpdir()
  await mkdir(path.join(tmp.path, "data"))
  const filename = path.join(tmp.path, "data", "opencode-v2.db")
  await Effect.runPromise(withEnv(privateEnv(tmp.path), () => Effect.gen(function* () {
    yield* openDatabase(filename, Effect.gen(function* () {
      const { db } = yield* Database.Service
      expect(yield* db.get(sql`SELECT id FROM migration WHERE id = ${resetID}`)).toEqual({ id: resetID })
      yield* db.run(sql`INSERT INTO project (id, worktree, time_created, time_updated, sandboxes) VALUES ('project', '/', 1, 1, '[]')`)
      yield* db.run(sql`INSERT INTO session_v2 (id, project_id, slug, directory, version, time_created, time_updated, permission)
        VALUES ('new', 'project', 'new', '/', '2', 1, 1, '[{"action":"*","resource":"*","effect":"deny"}]')`)
    }))
    yield* openDatabase(filename, Effect.gen(function* () {
      const { db } = yield* Database.Service
      expect(yield* db.get(sql`SELECT permission FROM session_v2 WHERE id = 'new'`)).toEqual({
        permission: '[{"action":"*","resource":"*","effect":"deny"}]',
      })
    }))
  })))
})

test("private reset is atomic, clears all old overrides once and preserves nonprivate data and project grants", async () => {
  await using tmp = await tmpdir()
  await mkdir(path.join(tmp.path, "data"))
  const filename = path.join(tmp.path, "data", "opencode-v2.db")
  const overrides = JSON.stringify([
    ...["allow", "ask", "deny"].map((effect) => ({ action: "*", resource: "*", effect })),
    { action: "*", resource: "*", effect: "allow", experimental: { inherit: false } },
  ])
  await Effect.runPromise(withEnv(privateEnv(), () => openDatabase(filename, Effect.gen(function* () {
    const { db } = yield* Database.Service
    yield* db.run(sql`INSERT INTO project (id, worktree, time_created, time_updated, sandboxes) VALUES ('project', '/', 1, 1, '[]')`)
    yield* db.run(sql`INSERT INTO permission (id, project_id, action, resource, time_created, time_updated) VALUES ('grant', 'project', 'read', '/fixture/*', 1, 1)`)
    yield* db.run(sql`INSERT INTO session_v2 (id, project_id, slug, directory, version, time_created, time_updated, permission, metadata, continuation)
      VALUES ('old', 'project', 'old', '/', '2', 1, 1, ${overrides}, '{"ocaApprovalHistory":["historical"]}', '{"paused":true}')`)
    yield* db.run(sql`CREATE TRIGGER refuse_reset BEFORE INSERT ON migration WHEN NEW.id = ${sql.raw("'" + resetID + "'")}
      BEGIN SELECT RAISE(ABORT, 'fixture rollback'); END`)
  }))))

  await expect(Effect.runPromise(withEnv(privateEnv(tmp.path), () =>
    openDatabase(filename, Effect.void)))).rejects.toThrow("Failed query: INSERT INTO")

  await Effect.runPromise(withEnv(privateEnv(), () => openDatabase(filename, Effect.gen(function* () {
    const { db } = yield* Database.Service
    expect(yield* db.get(sql`SELECT permission FROM session_v2 WHERE id = 'old'`)).toEqual({ permission: overrides })
    expect(yield* db.get(sql`SELECT id FROM migration WHERE id = ${resetID}`)).toBeUndefined()
    yield* db.run(sql`DROP TRIGGER refuse_reset`)
  }))))
  await Effect.runPromise(withEnv(privateEnv(tmp.path), () => openDatabase(filename, Effect.gen(function* () {
    const { db } = yield* Database.Service
    expect(yield* db.get(sql`SELECT permission, metadata, continuation FROM session_v2 WHERE id = 'old'`)).toEqual({
      permission: null, metadata: '{"ocaApprovalHistory":["historical"]}', continuation: '{"paused":true}',
    })
    expect(yield* db.get(sql`SELECT action, resource FROM permission WHERE id = 'grant'`)).toEqual({ action: "read", resource: "/fixture/*" })
    expect(yield* db.get(sql`SELECT id FROM migration WHERE id = ${resetID}`)).toEqual({ id: resetID })
  }))))
})

// Read while the connection is open: SQLite may remove the sidecars on close.
const openModes = (filename: string) =>
  Effect.runPromise(
    Effect.gen(function* () {
      yield* Layer.build(Database.layer({ path: filename }))
      return yield* Effect.promise(() =>
        Promise.all(["", "-wal", "-shm"].map(async (suffix) => (await stat(filename + suffix)).mode & 0o777)),
      )
    }).pipe(Effect.scoped, Effect.provideService(Global.Service, Global.make({ data: path.dirname(filename) }))),
  )

describe.skipIf(process.platform === "win32")("Database file permissions", () => {
  test("creates the database and sidecars readable only by the owner", async () => {
    await using tmp = await tmpdir()

    expect(await openModes(path.join(tmp.path, "opencode.db"))).toEqual([0o600, 0o600, 0o600])
  })

  test("tightens an existing database and sidecars", async () => {
    await using tmp = await tmpdir()
    const filename = path.join(tmp.path, "opencode.db")
    await Promise.all(
      ["", "-wal", "-shm"].map(async (suffix) => {
        await writeFile(filename + suffix, "")
        await chmod(filename + suffix, 0o644)
      }),
    )

    expect(await openModes(filename)).toEqual([0o600, 0o600, 0o600])
  })
})
