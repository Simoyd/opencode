export * as SessionContextInput from "./context-input.js"

import { and, eq, inArray, sql } from "drizzle-orm"
import { Effect } from "effect"
import type { SessionContextInput } from "@opencode/schema/session-context-input"
import { Bus } from "../bus.js"
import { Database } from "../database/database.js"
import { SessionEvent } from "./event.js"
import { SessionMessageTable, SessionTable } from "./sql.js"
import { AbsolutePath } from "../schema.js"
import type { SessionSchema } from "./schema.js"

type DB = Database.Interface["db"]

export const pending = Effect.fn("SessionContextInput.pending")(function* (db: DB, sessionID: SessionSchema.ID) {
  const row = yield* db.select({ items: SessionTable.staged_context }).from(SessionTable)
    .where(eq(SessionTable.id, sessionID)).get().pipe(Effect.orDie)
  return row?.items ?? []
})

/** Delivery is proven by the canonical message row, including after compaction or process restart. */
export const ready = Effect.fn("SessionContextInput.ready")(function* (db: DB, sessionID: SessionSchema.ID) {
  const items = yield* pending(db, sessionID)
  const ids = items.flatMap((item) => item.promptID ? [item.promptID] : [])
  if (ids.length === 0) return []
  const rows = yield* db.select({ id: SessionMessageTable.id }).from(SessionMessageTable).where(and(
    eq(SessionMessageTable.session_id, sessionID), eq(SessionMessageTable.type, "user"), inArray(SessionMessageTable.id, ids),
  )).all().pipe(Effect.orDie)
  const delivered = new Set(rows.map((row) => row.id))
  return items.filter((item) => item.promptID && delivered.has(item.promptID))
})

export function status(items: ReadonlyArray<SessionContextInput.Pending>, through: number): SessionContextInput.Status {
  const byteCount = items.reduce((sum, item) => sum + Buffer.byteLength(item.text, "utf8"), 0)
  return { through, count: items.length, byteCount,
    estimatedTokenCount: items.reduce((sum, item) => sum + Math.round(item.text.length / 4), 0) }
}

export const read = Effect.fn("SessionContextInput.read")(function* (db: DB, sessionID: SessionSchema.ID) {
  return yield* db.transaction(() => Effect.gen(function* () {
    return status(yield* pending(db, sessionID), yield* Bus.latestSequence(db, sessionID))
  })).pipe(Effect.orDie)
})

export const publishStatus = Effect.fn("SessionContextInput.publishStatus")(function* (
  db: DB, bus: Bus.Interface, sessionID: SessionSchema.ID,
) {
  const value = yield* read(db, sessionID)
  // Projector observers run globally, without an ambient Location service. Public
  // session clients route by the canonical envelope location, not by guessing it.
  const owner = yield* db.select({ directory: SessionTable.directory, workspaceID: SessionTable.workspace_id })
    .from(SessionTable).where(eq(SessionTable.id, sessionID)).get().pipe(Effect.orDie)
  if (owner) yield* bus.publish(SessionEvent.ContextStatus, { sessionID, status: value }, {
    location: { directory: AbsolutePath.make(owner.directory), ...(owner.workspaceID ? { workspaceID: owner.workspaceID } : {}) },
  })
  return value
})

/** Called only inside the owning durable projector transaction. */
export const update = (db: DB, sessionID: SessionSchema.ID,
  change: (items: ReadonlyArray<SessionContextInput.Pending>) => ReadonlyArray<SessionContextInput.Pending>) =>
  pending(db, sessionID).pipe(Effect.flatMap((items) => db.update(SessionTable)
    .set({ staged_context: change(items), time_updated: sql`${SessionTable.time_updated}` }).where(eq(SessionTable.id, sessionID)).run().pipe(Effect.orDie)))
