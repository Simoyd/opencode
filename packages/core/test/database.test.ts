import { describe, expect, test } from "bun:test"
import { chmod, mkdir, readFile, stat, symlink, writeFile } from "node:fs/promises"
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
  const config = path.join(tmp.path, "config", "opencode.json")
  const projectConfig = path.join(tmp.path, "project", "opencode.json")
  for (const file of [config, projectConfig]) {
    await mkdir(path.dirname(file))
    await writeFile(file, '{"permissions":[{"action":"read","resource":"*","effect":"deny"}]}')
  }
  const preserved = Effect.gen(function* () {
    const { db } = yield* Database.Service
    return yield* Effect.all([
      db.all(sql`SELECT * FROM session_message ORDER BY seq`),
      db.all(sql`SELECT * FROM session_part ORDER BY ordinal`),
      db.all(sql`SELECT * FROM session_inbox ORDER BY enqueued_seq`),
      db.all(sql`SELECT * FROM permission`),
      db.all(sql`SELECT id, title, metadata, continuation, time_suspended, resume_attempts FROM session_v2`),
    ])
  })
  await Effect.runPromise(withEnv(privateEnv(), () => openDatabase(filename, Effect.gen(function* () {
    const { db } = yield* Database.Service
    yield* db.run(sql`INSERT INTO project (id, worktree, time_created, time_updated, sandboxes) VALUES ('project', '/', 1, 1, '[]')`)
    yield* db.run(sql`INSERT INTO permission (id, project_id, action, resource, time_created, time_updated) VALUES ('grant', 'project', 'read', '/fixture/*', 1, 1)`)
    yield* db.run(sql`INSERT INTO session_v2 (id, project_id, slug, directory, version, time_created, time_updated, permission, metadata, continuation)
      VALUES ('old', 'project', 'old', '/', '2', 1, 1, ${overrides}, '{"ocaApprovalHistory":["historical"]}', '{"paused":true}')`)
    yield* db.run(sql`UPDATE session_v2 SET title = 'Retained conversation', time_suspended = 42, resume_attempts = 1 WHERE id = 'old'`)
    yield* db.run(sql`INSERT INTO session_message (id, session_id, type, seq, time_created, time_updated, data)
      VALUES ('message', 'old', 'assistant', 1, 1, 1, '{"status":"completed"}'),
             ('summary', 'old', 'compaction', 2, 2, 2, '{"summary":"retained summary","status":"completed"}')`)
    yield* db.run(sql`INSERT INTO session_part (message_id, session_id, ordinal, type, time_created, time_updated, data)
      VALUES ('message', 'old', 0, 'text', 1, 1, '{"text":"retained body"}')`)
    yield* db.run(sql`INSERT INTO session_inbox (id, session_id, type, payload, delivery, enqueued_seq, time_created)
      VALUES ('pending', 'old', 'user', '{"text":"retained pending input"}', 'queue', 3, 3)`)
    yield* db.run(sql`CREATE TRIGGER refuse_reset BEFORE INSERT ON migration WHEN NEW.id = ${sql.raw("'" + resetID + "'")}
      BEGIN SELECT RAISE(ABORT, 'fixture rollback'); END`)
  }))))
  const before = await Effect.runPromise(withEnv(privateEnv(), () => openDatabase(filename, preserved)))

  await expect(Effect.runPromise(withEnv(privateEnv(tmp.path), () =>
    openDatabase(filename, Effect.void)))).rejects.toThrow("Failed query: INSERT INTO")

  await Effect.runPromise(withEnv(privateEnv(), () => openDatabase(filename, Effect.gen(function* () {
    const { db } = yield* Database.Service
    expect(yield* db.get(sql`SELECT permission FROM session_v2 WHERE id = 'old'`)).toEqual({ permission: overrides })
    expect(yield* db.get(sql`SELECT id FROM migration WHERE id = ${resetID}`)).toBeUndefined()
    expect(yield* preserved).toEqual(before)
    yield* db.run(sql`DROP TRIGGER refuse_reset`)
  }))))
  await Effect.runPromise(withEnv(privateEnv(tmp.path), () => openDatabase(filename, Effect.gen(function* () {
    const { db } = yield* Database.Service
    expect(yield* db.get(sql`SELECT permission, metadata, continuation FROM session_v2 WHERE id = 'old'`)).toEqual({
      permission: null, metadata: '{"ocaApprovalHistory":["historical"]}', continuation: '{"paused":true}',
    })
    expect(yield* db.get(sql`SELECT action, resource FROM permission WHERE id = 'grant'`)).toEqual({ action: "read", resource: "/fixture/*" })
    expect(yield* db.get(sql`SELECT id FROM migration WHERE id = ${resetID}`)).toEqual({ id: resetID })
    expect(yield* preserved).toEqual(before)
  }))))
  for (const file of [config, projectConfig])
    expect(await readFile(file, "utf8")).toBe('{"permissions":[{"action":"read","resource":"*","effect":"deny"}]}')
})

test("private reset requires the exact trusted database and rejects an external database alias", async () => {
  await using tmp = await tmpdir()
  await mkdir(path.join(tmp.path, "data"))
  const other = path.join(tmp.path, "other.db")
  await Effect.runPromise(withEnv(privateEnv(tmp.path), () => openDatabase(other, Effect.gen(function* () {
    const { db } = yield* Database.Service
    expect(yield* db.get(sql`SELECT id FROM migration WHERE id = ${resetID}`)).toBeUndefined()
    yield* db.run(sql`INSERT INTO project (id, worktree, time_created, time_updated, sandboxes) VALUES ('p', '/', 1, 1, '[]')`)
    yield* db.run(sql`INSERT INTO session_v2 (id, project_id, slug, directory, version, time_created, time_updated, permission)
      VALUES ('s', 'p', 's', '/', '2', 1, 1, '[{"action":"*","resource":"*","effect":"ask"}]')`)
  }))))
  // Creating file symlinks needs privileges on Windows; the exact-path guard above is portable.
  if (process.platform !== "win32") {
    const alias = path.join(tmp.path, "data", "opencode-v2.db")
    await symlink(other, alias)
    await expect(Effect.runPromise(withEnv(privateEnv(tmp.path), () => openDatabase(alias, Effect.void))))
      .rejects.toThrow("must not alias")
  }
  await Effect.runPromise(withEnv(privateEnv(), () => openDatabase(other, Effect.gen(function* () {
    const { db } = yield* Database.Service
    expect(yield* db.get(sql`SELECT permission FROM session_v2 WHERE id = 's'`)).toEqual({
      permission: '[{"action":"*","resource":"*","effect":"ask"}]',
    })
    expect(yield* db.get(sql`SELECT id FROM migration WHERE id = ${resetID}`)).toBeUndefined()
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
