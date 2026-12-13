export * as SessionContinuation from "./continuation.js"

import { eq, sql } from "drizzle-orm"
import { Effect } from "effect"
import type { Database } from "../database/database.js"
import type { SessionSchema } from "./schema.js"
import { SessionTable } from "./sql.js"

type State = NonNullable<typeof SessionTable.$inferSelect.continuation>

const read = Effect.fn("SessionContinuation.read")(function* (db: Database.Interface["db"], sessionID: SessionSchema.ID) {
  const row = yield* db.select({ state: SessionTable.continuation }).from(SessionTable)
    .where(eq(SessionTable.id, sessionID)).get().pipe(Effect.orDie)
  return row?.state ?? {}
})

export const paused = Effect.fn("SessionContinuation.paused")(function* (db: Database.Interface["db"], sessionID: SessionSchema.ID) {
  const state = yield* read(db, sessionID)
  // Compare admission with compaction start, not completion or eventual inbox delivery.
  // Retries publish no new admission; automated and visible-only inputs never advance this watermark.
  return state.paused !== undefined && (state.input ?? 0) <= state.paused
})

/** Called inside the event's projection transaction, so completion and pause commit together. */
export const update = Effect.fn("SessionContinuation.update")(function* (
  db: Database.Interface["db"], sessionID: SessionSchema.ID, change: (state: State) => State,
) {
  const state = yield* read(db, sessionID)
  yield* db.update(SessionTable).set({ continuation: change(state), time_updated: sql`${SessionTable.time_updated}` }).where(eq(SessionTable.id, sessionID))
    .run().pipe(Effect.orDie)
})
