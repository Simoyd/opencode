import { and, asc, desc, eq, gt, gte, inArray, lt, lte, or, sql } from "drizzle-orm"
import { Message } from "@opencode/ai/effect"
import { DateTime, Effect, Option, Schema, SchemaGetter, Struct } from "effect"
import type { Model } from "@opencode/schema/model"
import { SessionLegacy } from "@opencode/schema/session-legacy"
import { isRecord } from "@opencode/util/record"
import { Database } from "../database/database.js"
import { DatabaseBatch } from "../database/batch.js"
import { MessageDecodeError } from "./error.js"
import { SessionMessage } from "./message.js"
import type { SessionSchema } from "./schema.js"
import { Instructions } from "../instructions/index.js"
import { InstructionState } from "./instruction-state.js"
import { SessionBlob } from "./blob.js"
import { SessionRecentText } from "./recent-text.js"
import { SessionInboxTable, SessionMessageTable, SessionPartTable, SessionTable } from "./sql.js"
import { SessionStored } from "./stored.js"
import { SessionTranscript } from "@opencode/schema/session-transcript"
import { Bus } from "../bus.js"
import { SessionInbox } from "./inbox.js"
import { fromRow } from "./info.js"
import { SessionSubagent } from "@opencode/schema/session-subagent"
import { SessionBackground } from "@opencode/schema/session-background"
import { JobTable } from "../job/sql.js"
import { SessionContextInput } from "./context-input.js"
import { SessionContinuation } from "./continuation.js"
import { LiveText } from "./runner/live-text.js"
import { LiveToolMetadata } from "./runner/live-tool-metadata.js"

type DatabaseService = Database.Interface["db"]

const decode = Schema.decodeUnknownEffect(SessionMessage.Info)
const decodeSync = Schema.decodeUnknownSync(SessionMessage.Info)
const decodeStoredUser = Schema.decodeUnknownEffect(SessionStored.User)
const decodeMedia = Schema.decodeUnknownEffect(SessionMessage.MediaInfo)
const decodePartSync = Schema.decodeUnknownSync(SessionMessage.AssistantContent)
export const encodePart = Schema.encodeSync(SessionMessage.AssistantContent)

/**
 * Which completed compactions bound a history read. Local summaries always do. Native
 * windows do for model-neutral readers (`latest`), never for the original transcript
 * (`local`), and only when the target model can replay them.
 */
export type Boundary = "latest" | "local" | Model.Ref

/** A completed provider compaction, which replays `native.messages` instead of a summary. */
export const isNativeCompaction = (
  message: SessionMessage.Info,
): message is SessionMessage.CompactionCompleted & { readonly native: { readonly messages: unknown } } =>
  message.type === "compaction" && message.status === "completed" && message.native?.messages !== undefined

/**
 * A native compaction's window: canonical AI messages, stored as JSON. Windows stored before `@opencode/ai` named
 * provider metadata `native` keep it as `providerMetadata`, so it moves before decoding; stored rows stay as written.
 */
export const NativeWindow = Schema.Unknown.pipe(
  Schema.decodeTo(Schema.Unknown, {
    decode: SchemaGetter.transform((messages) => (Array.isArray(messages) ? messages.map(upgradeMessage) : messages)),
    encode: SchemaGetter.passthrough({ strict: false }),
  }),
  Schema.decodeTo(Schema.toCodecJson(Schema.Array(Message))),
)
const decodeNativeWindow = Schema.decodeUnknownOption(NativeWindow)
const decodesWindow = (messages: unknown) => Option.isSome(decodeNativeWindow(messages))

function upgradeMessage(message: unknown) {
  if (!isRecord(message) || !Array.isArray(message.content)) return message
  return { ...renameMetadata(message), content: message.content.map(upgradePart) }
}

function upgradePart(part: unknown) {
  if (!isRecord(part)) return part
  const renamed = renameMetadata(part)
  return part.type === "media" && isRecord(part.media) ? { ...renamed, media: renameMetadata(part.media) } : renamed
}

// The current name wins when a value carries both.
function renameMetadata(value: Record<string, unknown>) {
  if (!("providerMetadata" in value)) return value
  const { providerMetadata, ...rest } = value
  return "native" in rest ? rest : { ...rest, native: providerMetadata }
}

// Like other native data, a window only replays on the model that made it. One that no longer decodes, for example
// a malformed one from a compaction hook, is skipped the same way instead of failing the session.
const replayable = (message: SessionMessage.Info, boundary: Boundary) =>
  !isNativeCompaction(message) ||
  boundary === "latest" ||
  (boundary !== "local" &&
    message.model?.providerID === boundary.providerID &&
    message.model.id === boundary.id &&
    decodesWindow(message.native.messages))

const latestCompaction = Effect.fnUntraced(function* (
  db: DatabaseService,
  sessionID: SessionSchema.ID,
  boundary: Boundary,
  before?: number,
) {
  return yield* db
    .select({ seq: SessionMessageTable.seq })
    .from(SessionMessageTable)
    .where(
      and(
        eq(SessionMessageTable.session_id, sessionID),
        eq(SessionMessageTable.type, "compaction"),
        sql`json_extract(${SessionMessageTable.data}, '$.status') = 'completed'`,
        before === undefined ? undefined : lt(SessionMessageTable.seq, before),
        boundary === "latest"
          ? undefined
          : or(
              // Rows written before v2.1 hold the window in `providerContext`.
              sql`coalesce(json_extract(${SessionMessageTable.data}, '$.native.messages'), json_extract(${SessionMessageTable.data}, '$.providerContext')) is null`,
              boundary === "local"
                ? undefined
                : and(
                    sql`json_extract(${SessionMessageTable.data}, '$.model.providerID') = ${boundary.providerID}`,
                    sql`json_extract(${SessionMessageTable.data}, '$.model.id') = ${boundary.id}`,
                  ),
            ),
      ),
    )
    .orderBy(desc(SessionMessageTable.seq))
    .limit(1)
    .get()
    .pipe(Effect.orDie)
})

/**
 * Puts each assistant row's `session_part` rows into its `data.content`, in ordinal order. Rows without parts keep
 * their inline content, so legacy rows read unchanged. A row an older build wrote inline content to after its parts
 * were split reads as the parts followed by that content, the order the projector moves them in. Runs before blob
 * hydration so media in parts restores too.
 */
export const withParts = Effect.fnUntraced(function* (
  db: DatabaseService,
  rows: ReadonlyArray<typeof SessionMessageTable.$inferSelect>,
) {
  const assistantIDs = rows.flatMap((row) => (row.type === "assistant" ? [row.id] : []))
  if (assistantIDs.length === 0) return rows
  const partsByMessage = new Map<SessionMessage.ID, Array<(typeof SessionPartTable.$inferSelect)["data"]>>()
  for (const ids of DatabaseBatch.batches(assistantIDs, 1)) {
    const partRows = yield* db
      .select()
      .from(SessionPartTable)
      .where(inArray(SessionPartTable.message_id, ids))
      .orderBy(asc(SessionPartTable.message_id), asc(SessionPartTable.ordinal))
      .all()
      .pipe(Effect.orDie)
    for (const part of partRows) {
      const list = partsByMessage.get(part.message_id)
      if (list) list.push(part.data)
      else partsByMessage.set(part.message_id, [part.data])
    }
  }
  if (partsByMessage.size === 0) return rows
  return rows.map((row) => {
    const parts = partsByMessage.get(row.id)
    if (!parts) return row
    const inline = "content" in row.data ? row.data.content : undefined
    return { ...row, data: { ...row.data, content: Array.isArray(inline) ? [...parts, ...inline] : parts } }
  })
})

// Every stored message row decodes through here, so rows written in older shapes are upgraded in one place.
const rowInput = (row: typeof SessionMessageTable.$inferSelect) => ({
  ...SessionLegacy.message(row.type, row.data),
  id: row.id,
  type: row.type,
})

export const decodePartRowSync = (row: typeof SessionPartTable.$inferSelect) =>
  decodePartSync(SessionLegacy.part({ ...row.data, type: row.type }))

export const decodeMessageRowSync = (row: typeof SessionMessageTable.$inferSelect) => decodeSync(rowInput(row))

const decodeError = (row: typeof SessionMessageTable.$inferSelect) => () =>
  new MessageDecodeError({
    sessionID: row.session_id,
    messageID: row.id,
  })

export const decodeMessageRow = (row: typeof SessionMessageTable.$inferSelect) =>
  decode(rowInput(row)).pipe(Effect.mapError(decodeError(row)))

/** Decodes a row without its blobs, so user files may stay refs. Only for readers that never use file bytes. */
const decodeStoredRow = (
  row: typeof SessionMessageTable.$inferSelect,
): Effect.Effect<SessionMessage.Info | SessionStored.User, MessageDecodeError> =>
  row.type === "user" ? decodeStoredUser(rowInput(row)).pipe(Effect.mapError(decodeError(row))) : decodeMessageRow(row)

/** Decodes rows after restoring media stored in `blob`. Reads that return media must use this. */
export const decodeMessageRows = Effect.fnUntraced(function* (
  db: DatabaseService,
  rows: ReadonlyArray<typeof SessionMessageTable.$inferSelect>,
) {
  return yield* Effect.forEach(yield* SessionBlob.hydrate(db, yield* withParts(db, rows)), decodeMessageRow, {
    concurrency: 1,
  })
})

/** {@link decodeMessageRows} for one row. */
export const loadMessageRow = Effect.fnUntraced(function* (
  db: DatabaseService,
  row: typeof SessionMessageTable.$inferSelect,
) {
  const [hydrated = row] = yield* SessionBlob.hydrate(db, yield* withParts(db, [row]))
  return yield* decodeMessageRow(hydrated)
})

/** Decodes rows for clients that fetch media themselves, so files stored in `blob` stay `media:` refs. */
export const decodeMessageRowsWithRefs = Effect.fnUntraced(function* (
  db: DatabaseService,
  rows: ReadonlyArray<typeof SessionMessageTable.$inferSelect>,
) {
  const kept = yield* SessionBlob.keepRefs(db, yield* withParts(db, rows))
  return yield* Effect.forEach(
    kept.rows,
    (row) =>
      decodeMedia(rowInput(row)).pipe(
        Effect.mapError(decodeError(row)),
        Effect.map((message) =>
          message.type === "user" && message.files
            ? { ...message, files: SessionBlob.describe(message.files, kept.meta) }
            : message,
        ),
      ),
    { concurrency: 1 },
  )
})

const messageEntries = Effect.fnUntraced(function* (
  db: DatabaseService,
  sessionID: SessionSchema.ID,
  boundary: Boundary,
  before?: number,
): Effect.fn.Return<
  ReadonlyArray<{ readonly seq: number; readonly message: SessionMessage.Info }>,
  MessageDecodeError
> {
  const compaction = yield* latestCompaction(db, sessionID, boundary, before)
  const rows = yield* db
    .select()
    .from(SessionMessageTable)
    .where(
      and(
        eq(SessionMessageTable.session_id, sessionID),
        compaction ? gte(SessionMessageTable.seq, compaction.seq) : undefined,
      ),
    )
    .orderBy(asc(SessionMessageTable.seq))
    .all()
    .pipe(Effect.orDie)
  const decoded = yield* Effect.forEach(
    yield* SessionBlob.hydrate(db, yield* withParts(db, rows)),
    (row) => decodeMessageRow(row).pipe(Effect.map((message) => ({ seq: row.seq, message }))),
    { concurrency: 1 },
  )
  // A window that cannot replay leaves nothing to start from, so read from the compaction before it.
  const start = decoded[0]
  if (compaction && start && !replayable(start.message, boundary))
    return yield* messageEntries(db, sessionID, boundary, compaction.seq)
  const entries = compaction ? yield* withRecentText(db, sessionID, decoded) : decoded
  // Re-expansion may cross a native checkpoint whose completion already advanced the instruction
  // epoch: the baseline supersedes the chronological updates before it. Forks seed their baseline
  // at sequence 0 but retain parent sequences, so the copied checkpoint still retires them.
  const native = entries.findLast((entry) => isNativeCompaction(entry.message))
  // The instruction baseline covers every update before its epoch. A committed revert that removes an
  // update clears the state, so the next baseline is rendered fresh and covers every surviving update.
  const epoch = (yield* InstructionState.epochStart(db, sessionID)) ?? Number.POSITIVE_INFINITY
  // Skipped native checkpoints are not textual summaries. Their original transcript remains available.
  return entries.filter(
    (entry) =>
      !(entry.message.type === "system" && native && entry.seq < native.seq) &&
      !(entry.message.type === "system" && entry.message.metadata?.notice === "instructions" && entry.seq < epoch) &&
      replayable(entry.message, boundary),
  )
})

/**
 * A summary compaction references its kept messages by `metadata.keepID` instead of storing them, so
 * history rebuilds their text from the messages between that one and the compaction, in memory only (see
 * `SessionRecentText.kept`). Compactions written before the reference have none and keep the text they stored.
 */
const withRecentText = Effect.fnUntraced(function* (
  db: DatabaseService,
  sessionID: SessionSchema.ID,
  entries: ReadonlyArray<{ readonly seq: number; readonly message: SessionMessage.Info }>,
) {
  const first = entries[0]
  const compaction = first?.message
  if (compaction?.type !== "compaction" || compaction.status !== "completed") return entries
  const keepID = compaction.metadata?.keepID
  if (!Schema.is(SessionMessage.ID)(keepID)) return entries
  const start = yield* db
    .select({ seq: SessionMessageTable.seq })
    .from(SessionMessageTable)
    .where(and(eq(SessionMessageTable.session_id, sessionID), eq(SessionMessageTable.id, keepID)))
    .get()
    .pipe(Effect.orDie)
  if (!start) return entries
  const rows = yield* db
    .select()
    .from(SessionMessageTable)
    .where(
      and(
        eq(SessionMessageTable.session_id, sessionID),
        gte(SessionMessageTable.seq, start.seq),
        lt(SessionMessageTable.seq, first.seq),
      ),
    )
    .orderBy(asc(SessionMessageTable.seq))
    .all()
    .pipe(Effect.orDie)
  // The recent text names attachments by mime and name only, so their bytes are never read.
  const kept = yield* Effect.forEach(yield* withParts(db, rows), decodeStoredRow, { concurrency: 1 })
  const recent = kept.map(SessionRecentText.messageToText).filter(Boolean).join("\n\n")
  return [{ ...first, message: { ...compaction, metadata: { ...compaction.metadata, recent } } }, ...entries.slice(1)]
})

export const load = Effect.fn("SessionHistory.load")(function* (
  db: DatabaseService,
  sessionID: SessionSchema.ID,
  boundary: Boundary,
) {
  return (yield* messageEntries(db, sessionID, boundary)).map((entry) => entry.message)
})

export const entriesForRunner = Effect.fn("SessionHistory.entriesForRunner")(function* (
  db: DatabaseService,
  sessionID: SessionSchema.ID,
  instructions: Instructions.List,
  boundary: Boundary,
) {
  return yield* db
    .transaction(() =>
      Effect.gen(function* () {
        const messages = yield* messageEntries(db, sessionID, boundary)
        return {
          initial: yield* InstructionState.initial(db, sessionID, instructions),
          entries: messages,
        }
      }),
    )
    .pipe(Effect.orDie)
})

export const preview = Effect.fn("SessionHistory.preview")(function* (
  db: DatabaseService,
  sessionID: SessionSchema.ID,
  instructions: Instructions.List,
  boundary: Boundary,
) {
  const observed = yield* Instructions.read(instructions)
  return yield* db
    .transaction(() =>
      Effect.gen(function* () {
        const messages = yield* messageEntries(db, sessionID, boundary)
        // An active assistant may contain an unresolved tool call, so only preview the settled prefix.
        const unsettled = messages.findIndex(
          (entry) => entry.message.type === "assistant" && entry.message.time.completed === undefined,
        )
        const settled = unsettled === -1 ? messages : messages.slice(0, unsettled)
        const assembled = yield* InstructionState.preview(db, sessionID, instructions, observed)
        return {
          initial: assembled.initial,
          messages: settled.map((entry) => entry.message),
          instructionUpdate: assembled.update,
        }
      }),
    )
    .pipe(Effect.catch((error) => (error instanceof Instructions.InitializationBlocked ? error : Effect.die(error))))
})

/**
 * The synthetic messages `load(db, sessionID, "latest")` would return, read without the rest of the transcript. Under
 * that boundary every row from the latest completed compaction on is kept, and synthetic rows carry no media.
 */
export const synthetics = Effect.fn("SessionHistory.synthetics")(function* (
  db: DatabaseService,
  sessionID: SessionSchema.ID,
) {
  const compaction = yield* latestCompaction(db, sessionID, "latest")
  const rows = yield* db
    .select()
    .from(SessionMessageTable)
    .where(
      and(
        eq(SessionMessageTable.session_id, sessionID),
        eq(SessionMessageTable.type, "synthetic"),
        compaction ? gte(SessionMessageTable.seq, compaction.seq) : undefined,
      ),
    )
    .orderBy(asc(SessionMessageTable.seq))
    .all()
    .pipe(Effect.orDie)
  return yield* Effect.forEach(rows, decodeMessageRow, { concurrency: 1 })
})

/**
 * The unfinished assistant messages `load(db, sessionID, "latest")` would return, read without the rest of the
 * transcript. Only these can hold a tool call that is still streaming or running.
 */
export const incompleteAssistants = Effect.fn("SessionHistory.incompleteAssistants")(function* (
  db: DatabaseService,
  sessionID: SessionSchema.ID,
) {
  const compaction = yield* latestCompaction(db, sessionID, "latest")
  const rows = yield* db
    .select()
    .from(SessionMessageTable)
    .where(
      and(
        eq(SessionMessageTable.session_id, sessionID),
        eq(SessionMessageTable.type, "assistant"),
        sql`json_extract(${SessionMessageTable.data}, '$.time.completed') is null`,
        compaction ? gte(SessionMessageTable.seq, compaction.seq) : undefined,
      ),
    )
    .orderBy(asc(SessionMessageTable.seq))
    .all()
    .pipe(Effect.orDie)
  return yield* decodeMessageRows(db, rows)
})

/** The id and text of the session's first user message. */
export const firstUserMessage = Effect.fn("SessionHistory.firstUserMessage")(function* (
  db: DatabaseService,
  sessionID: SessionSchema.ID,
) {
  const row = yield* db
    .select({
      id: SessionMessageTable.id,
      text: sql<unknown>`json_extract(${SessionMessageTable.data}, '$.text')`,
    })
    .from(SessionMessageTable)
    .where(and(eq(SessionMessageTable.session_id, sessionID), eq(SessionMessageTable.type, "user")))
    .orderBy(asc(SessionMessageTable.seq))
    .limit(1)
    .get()
    .pipe(Effect.orDie)
  return row && Schema.is(Schema.String)(row.text) ? { id: row.id, text: row.text } : undefined
})

/** One SQLite read transaction owns the seam, descriptors and native event watermark. */
export const transcript = Effect.fn("SessionHistory.transcript")(function* (
  db: DatabaseService,
  sessionID: SessionSchema.ID,
  regionID?: SessionMessage.ID,
): Effect.fn.Return<SessionTranscript.View | SessionTranscript.Body | undefined> {
  return yield* db
    .transaction(() =>
      Effect.gen(function* () {
        const session = yield* db
          .select()
          .from(SessionTable)
          .where(eq(SessionTable.id, sessionID))
          .get()
          .pipe(Effect.orDie)
        if (!session) return undefined
        const through = yield* Bus.latestSequence(db, sessionID)
        const revertID = session.revert && "messageID" in session.revert ? session.revert.messageID : undefined
        const revert = revertID
          ? yield* db
              .select({ seq: SessionMessageTable.seq })
              .from(SessionMessageTable)
              .where(and(eq(SessionMessageTable.session_id, sessionID), eq(SessionMessageTable.id, revertID)))
              .get()
              .pipe(Effect.orDie)
          : undefined
        const visible = and(
          eq(SessionMessageTable.session_id, sessionID),
          revert ? lt(SessionMessageTable.seq, revert.seq) : undefined,
        )
        // Descriptor grammar is whitespace-normalized and at most 80 UTF-16 code units, including "...".
        // This query never materializes archived bodies or provider replay windows.
        const checkpoints = yield* db
          .select({
            id: SessionMessageTable.id,
            seq: SessionMessageTable.seq,
            created: SessionMessageTable.time_created,
            summaryPreview: sql<string>`json_extract(${SessionMessageTable.data}, '$.summary')`,
          })
          .from(SessionMessageTable)
          .where(
            and(
              visible,
              eq(SessionMessageTable.type, "compaction"),
              sql`json_extract(${SessionMessageTable.data}, '$.status') = 'completed'`,
            ),
          )
          .orderBy(asc(SessionMessageTable.seq))
          .all()
          .pipe(Effect.orDie)
        const regions: SessionTranscript.Region[] = []
        for (const [index, checkpoint] of checkpoints.entries()) {
          const preview = (checkpoint.summaryPreview ?? "").replace(/\s+/g, " ").trim()
          const previous = checkpoints[index - 1]
          const range = and(
            visible,
            previous ? sql`${SessionMessageTable.seq} > ${previous.seq}` : undefined,
            lt(SessionMessageTable.seq, checkpoint.seq),
          )
          const first = yield* db
            .select({ id: SessionMessageTable.id, created: SessionMessageTable.time_created })
            .from(SessionMessageTable)
            .where(range)
            .orderBy(asc(SessionMessageTable.seq))
            .limit(1)
            .get()
            .pipe(Effect.orDie)
          const count = yield* db
            .select({ value: sql<number>`count(*)` })
            .from(SessionMessageTable)
            .where(range)
            .get()
            .pipe(Effect.orDie)
          regions.push({
            ...checkpoint,
            startID: first?.id ?? checkpoint.id,
            startCreated: first?.created ?? checkpoint.created,
            count: (count?.value ?? 0) + 1,
            precedingID: previous?.id,
            summaryPreview: preview.length > 80 ? preview.slice(0, 77) + "..." : preview,
          })
        }
        const selected = regionID ? regions.find((region) => region.id === regionID) : undefined
        if (regionID && !selected) return undefined
        const previous = selected ? checkpoints[regions.indexOf(selected) - 1] : checkpoints.at(-1)
        // The latest canonical summary is also current continuity, without loading its archived region.
        const lower = previous ? gte(SessionMessageTable.seq, previous.seq) : undefined
        const rows = yield* db
          .select()
          .from(SessionMessageTable)
          .where(and(visible, lower, selected ? sql`${SessionMessageTable.seq} <= ${selected.seq}` : undefined))
          .orderBy(asc(SessionMessageTable.seq))
          .all()
          .pipe(Effect.orDie)
        const messages = yield* decodeMessageRows(db, rows)
        const entries = messages.map((message, index) => ({
          seq: rows[index].seq,
          message: selected ? message : LiveText.overlay(LiveToolMetadata.overlay(message)),
        }))
        if (selected) return { through, region: selected, entries } satisfies SessionTranscript.Body
        const inbox = yield* SessionInbox.entries(db, sessionID)
        // Older sessions can still store inline parts. If both representations exist, inline content follows
        // the part rows, just as withParts reconstructs it; never lose an existing todo list on upgrade.
        const todo = yield* db
          .get<{ data: string }>(
            sql`
        SELECT data FROM (
          SELECT ${SessionMessageTable.seq} AS seq, 0 AS storage, ${SessionPartTable.ordinal} AS ordinal,
            ${SessionPartTable.data} AS data
          FROM ${SessionPartTable}
          JOIN ${SessionMessageTable} ON ${SessionPartTable.message_id} = ${SessionMessageTable.id}
          WHERE ${visible} AND ${SessionPartTable.type} = 'tool'
            AND json_extract(${SessionPartTable.data}, '$.name') = 'todowrite'
            AND json_extract(${SessionPartTable.data}, '$.state.status') = 'completed'
          UNION ALL
          SELECT ${SessionMessageTable.seq} AS seq, 1 AS storage, CAST(content.key AS INTEGER) AS ordinal,
            content.value AS data
          FROM ${SessionMessageTable}, json_each(${SessionMessageTable.data}, '$.content') AS content
          WHERE ${visible} AND ${SessionMessageTable.type} = 'assistant'
            AND json_extract(content.value, '$.type') = 'tool'
            AND json_extract(content.value, '$.name') = 'todowrite'
            AND json_extract(content.value, '$.state.status') = 'completed'
        ) ORDER BY seq DESC, storage DESC, ordinal DESC LIMIT 1
      `,
          )
          .pipe(Effect.orDie)
        const tool = todo
          ? decodePartSync(
              SessionLegacy.part(Schema.decodeUnknownSync(Schema.fromJsonString(Schema.Unknown))(todo.data)),
            )
          : undefined
        const todos =
          tool?.type === "tool" && tool.state.status === "completed"
            ? Schema.decodeUnknownOption(Schema.Array(SessionTranscript.Todo))(tool.state.metadata?.todos)
            : Option.none()
        return {
          through,
          session: fromRow(session),
          inbox,
          regions,
          current: entries,
          todos: Option.getOrElse(todos, () => []),
          stagedContext: SessionContextInput.status(session.staged_context ?? [], through),
        } satisfies SessionTranscript.View
      }),
    )
    .pipe(Effect.orDie)
})

/** Reconstruct the same checkpoint text the next model would receive, including an unsummarized retained tail. */
const checkpointOutput = Effect.fnUntraced(function* (
  db: DatabaseService,
  sessionID: SessionSchema.ID,
  through?: number,
  after?: number,
) {
  const row = yield* db
    .select()
    .from(SessionMessageTable)
    .where(
      and(
        eq(SessionMessageTable.session_id, sessionID),
        eq(SessionMessageTable.type, "compaction"),
        sql`json_extract(${SessionMessageTable.data}, '$.status') = 'completed'`,
        through === undefined ? undefined : lte(SessionMessageTable.seq, through),
        after === undefined ? undefined : gt(SessionMessageTable.seq, after),
      ),
    )
    .orderBy(desc(SessionMessageTable.seq))
    .limit(1)
    .get()
    .pipe(Effect.orDie)
  if (!row) return undefined
  const entries = yield* withRecentText(db, sessionID, [{ seq: row.seq, message: yield* decodeMessageRow(row) }])
  const checkpoint = entries[0]?.message
  if (checkpoint?.type !== "compaction" || checkpoint.status !== "completed") return undefined
  const recent = SessionRecentText.kept(checkpoint)
  return recent ? `${checkpoint.summary}\n\n<recent-context>\n${recent}\n</recent-context>` : checkpoint.summary
})

/** The latest settled execution (or an un-settled durable pause), with an optional admission boundary. */
export const compacted = Effect.fn("SessionHistory.compacted")(function* (
  db: DatabaseService,
  sessionID: SessionSchema.ID,
  after?: number,
) {
  if (yield* SessionContinuation.paused(db, sessionID))
    return yield* checkpointOutput(db, sessionID, undefined, after).pipe(Effect.orDie)
  // A fresh prompt can rearm between settlement and a job observer reading its result.
  const idle = yield* db
    .select()
    .from(SessionMessageTable)
    .where(and(eq(SessionMessageTable.session_id, sessionID), eq(SessionMessageTable.type, "idle")))
    .orderBy(desc(SessionMessageTable.seq))
    .limit(1)
    .get()
    .pipe(Effect.orDie)
  if (!idle) return undefined
  const message = yield* decodeMessageRow(idle).pipe(Effect.orDie)
  if (message.type !== "idle" || message.reason !== "compaction") return undefined
  return yield* checkpointOutput(db, sessionID, idle.seq, after).pipe(Effect.orDie)
})

const decodeOrigin = Schema.decodeUnknownOption(SessionSubagent.Origin)
const decodeStoredOrigin = Schema.decodeUnknownOption(Schema.fromJsonString(SessionSubagent.Origin))
const sameOrigin = Schema.toEquivalence(SessionSubagent.Origin)

/** A receipt is derived from ordinary rows, never from a retained duplicate child transcript. */
export const subagent = Effect.fn("SessionHistory.subagent")(function* (
  db: DatabaseService,
  sessionID: SessionSchema.ID,
  messageID: SessionMessage.ID,
  toolCallID: string,
): Effect.fn.Return<SessionSubagent.Receipt | undefined> {
  return yield* db
    .transaction(() =>
      Effect.gen(function* () {
        const owners = yield* db
          .select()
          .from(SessionMessageTable)
          .where(and(eq(SessionMessageTable.session_id, sessionID), eq(SessionMessageTable.id, messageID)))
          .all()
          .pipe(Effect.orDie)
        const owner = (yield* decodeMessageRowsWithRefs(db, owners))[0]
        if (owner?.type !== "assistant") return undefined
        const calls = owner.content.filter((part) => part.type === "tool" && part.id === toolCallID)
        if (calls.length !== 1) return undefined
        const tool = calls[0]
        if (tool?.type !== "tool" || tool.name !== "subagent" || tool.state.status === "streaming") return undefined
        const experimental = tool.state.metadata?.experimental
        const decoded = decodeOrigin(isRecord(experimental) ? experimental.subagent : undefined)
        if (Option.isNone(decoded)) return undefined
        const origin = decoded.value
        if (
          origin.parentSessionID !== sessionID ||
          origin.parentMessageID !== messageID ||
          origin.toolCallID !== toolCallID
        )
          return undefined
        const child = yield* db
          .select()
          .from(SessionTable)
          .where(eq(SessionTable.id, origin.childSessionID))
          .get()
          .pipe(Effect.orDie)
        if (child?.parent_id !== sessionID) return undefined
        const parent = yield* db
          .select()
          .from(SessionTable)
          .where(eq(SessionTable.id, sessionID))
          .get()
          .pipe(Effect.orDie)
        // Moving either session changes placement, not the exact invocation or parent identity.
        if (!parent || child.workspace_id !== parent.workspace_id) return undefined
        const through = yield* Bus.latestSequence(db, origin.childSessionID)
        const promptRow = yield* db
          .select()
          .from(SessionMessageTable)
          .where(
            and(eq(SessionMessageTable.session_id, origin.childSessionID), eq(SessionMessageTable.id, origin.promptID)),
          )
          .get()
          .pipe(Effect.orDie)
        // Revert staging hides rows before they are physically removed. Hidden owners cannot
        // authorize interaction even when a caller still holds their exact identifiers.
        let hidden: number | undefined
        for (const [session, row] of [
          [parent, owners[0]],
          [child, promptRow],
        ] as const) {
          if (!row || !session.revert || !("messageID" in session.revert)) continue
          const boundary = yield* db
            .select({ seq: SessionMessageTable.seq })
            .from(SessionMessageTable)
            .where(
              and(eq(SessionMessageTable.session_id, session.id), eq(SessionMessageTable.id, session.revert.messageID)),
            )
            .get()
            .pipe(Effect.orDie)
          if (boundary && row.seq >= boundary.seq) return undefined
          if (session === child) hidden = boundary?.seq
        }
        const prompt = promptRow ? yield* decodeStoredRow(promptRow) : undefined
        if (prompt && prompt.type !== "user") return undefined
        // Never hydrate attachments or the rest of the child's inbox to check admission.
        const admission = prompt
          ? undefined
          : yield* db
              .select({
                seq: SessionInboxTable.enqueued_seq,
                origin: sql<unknown>`json_extract(${SessionInboxTable.payload}, '$.metadata.experimental.subagent')`,
              })
              .from(SessionInboxTable)
              .where(
                and(
                  eq(SessionInboxTable.session_id, child.id),
                  eq(SessionInboxTable.id, origin.promptID),
                  eq(SessionInboxTable.type, "user"),
                  sql`json_type(${SessionInboxTable.payload}, '$.metadata.experimental.subagent') = 'object'`,
                ),
              )
              .get()
              .pipe(Effect.orDie)
        const metadata = prompt?.metadata?.experimental
        const admittedOrigin = admission
          ? decodeStoredOrigin(admission.origin)
          : decodeOrigin(isRecord(metadata) ? metadata.subagent : undefined)
        if (
          Option.isNone(admittedOrigin) ||
          // A foreground invocation may have moved to the background, never the reverse.
          (admittedOrigin.value.background && !origin.background) ||
          !sameOrigin(origin, { ...admittedOrigin.value, background: origin.background })
        )
          return undefined
        if (!prompt || !promptRow) {
          // A steered compaction can overtake this verified follow-up without consuming it.
          // Only a checkpoint started after its admission belongs to this invocation.
          const output = admission ? yield* compacted(db, origin.childSessionID, admission.seq) : undefined
          return {
            origin,
            through,
            current: false,
            routing: false,
            status: output === undefined ? "pending" : "compacted",
            output,
            messageCount: 0,
            partCount: 0,
            toolCount: 0,
            tools: [],
          } satisfies SessionSubagent.Receipt
        }
        // Probe the indexed boundaries before loading bodies. A later user after
        // idle still revokes routing, but cannot change this invocation's output.
        const afterPrompt = and(
          eq(SessionMessageTable.session_id, child.id),
          gt(SessionMessageTable.seq, promptRow.seq),
          hidden === undefined ? undefined : lt(SessionMessageTable.seq, hidden),
        )
        const next = (type: "idle" | "user") =>
          db
            .select({ seq: SessionMessageTable.seq })
            .from(SessionMessageTable)
            .where(and(afterPrompt, eq(SessionMessageTable.type, type)))
            .orderBy(asc(SessionMessageTable.seq))
            .limit(1)
            .get()
            .pipe(Effect.orDie)
        const successor = yield* next("user")
        const stop = yield* next("idle")
        const rows = yield* db
          .select()
          .from(SessionMessageTable)
          .where(
            and(
              afterPrompt,
              successor ? lt(SessionMessageTable.seq, successor.seq) : undefined,
              stop ? lte(SessionMessageTable.seq, stop.seq) : undefined,
            ),
          )
          .orderBy(asc(SessionMessageTable.seq))
          .all()
          .pipe(Effect.orDie)
        const messages = yield* decodeMessageRowsWithRefs(db, rows)
        const assistants = messages.filter((message) => message.type === "assistant")
        const parts = assistants.flatMap((message) => message.content)
        const tools = parts.filter((part) => part.type === "tool")
        const last = assistants.findLast(
          (message) => message.time.completed !== undefined && message.error === undefined,
        )
        const output = last?.content
          .filter((part) => part.type === "text")
          .map((part) => part.text)
          .join("\n\n")
        const lastRow = messages.at(-1)
        const idle = lastRow?.type === "idle" ? lastRow : undefined
        const current = !successor
        const checkpointed =
          idle?.reason === "compaction" || (!idle && current && (yield* SessionContinuation.paused(db, child.id)))
        const status = checkpointed
          ? "compacted"
          : idle
            ? idle.outcome === "succeeded"
              ? "completed"
              : idle.outcome === "interrupted"
                ? "interrupted"
                : "error"
            : !current
              ? "superseded"
              : "running"
        const background = yield* db
          .select({ id: JobTable.id })
          .from(JobTable)
          .where(
            and(
              eq(JobTable.session_id, sessionID),
              eq(JobTable.child_session_id, origin.childSessionID),
              eq(JobTable.status, "running"),
              sql`json_extract(${JobTable.recovery}, '$.experimental.subagent.promptID') = ${origin.promptID}`,
              sql`json_extract(${JobTable.recovery}, '$.experimental.subagent.parentMessageID') = ${messageID}`,
              sql`json_extract(${JobTable.recovery}, '$.experimental.subagent.toolCallID') = ${toolCallID}`,
            ),
          )
          .limit(1)
          .get()
          .pipe(Effect.orDie)
        // Queued follow-ups have not replaced the delivered invocation. In particular they
        // cannot revoke approval of its still-running child tool while it waits at a safe step.
        return {
          origin: background ? { ...origin, background: true } : origin,
          through,
          status,
          current,
          routing:
            current &&
            status === "running" &&
            (tool.state.status === "running" ||
              (tool.state.status === "completed" && (origin.background || background !== undefined))),
          started: DateTime.toEpochMillis(prompt.time.created),
          completed: idle ? DateTime.toEpochMillis(idle.time.created) : undefined,
          output:
            status === "compacted"
              ? yield* checkpointOutput(db, child.id, stop?.seq ?? through)
              : status === "completed"
                ? output
                : undefined,
          messageCount: messages.length + 1, // Include the admitted prompt.
          partCount: parts.length,
          toolCount: tools.filter((part) => part.state.status !== "streaming").length,
          tools: assistants.flatMap((message) =>
            message.content
              .filter((part) => part.type === "tool")
              .map((part) => ({
                messageID: message.id,
                id: part.id,
                name: part.name,
                status: part.state.status,
                title:
                  part.state.status !== "streaming" && typeof part.state.input.description === "string"
                    ? part.state.input.description
                    : undefined,
              })),
          ),
          retry: assistants.at(-1)?.retry?.attempt,
        } satisfies SessionSubagent.Receipt
      }),
    )
    .pipe(Effect.orDie)
})

/** Independent of transcript/compaction windows. Existing rows remain the sole authority. */
export const background = Effect.fn("SessionHistory.background")(function* (
  db: DatabaseService,
  sessionID: SessionSchema.ID,
): Effect.fn.Return<SessionBackground.View> {
  return yield* db
    .transaction(() =>
      Effect.gen(function* () {
        const jobs = yield* db
          .select({
            id: JobTable.id,
            notificationID: JobTable.notification_id,
            title: JobTable.title,
            status: JobTable.status,
            taskStatus: JobTable.task_status,
            started: JobTable.time_created,
            updated: JobTable.time_updated,
            recovery: JobTable.recovery,
          })
          .from(JobTable)
          .where(eq(JobTable.session_id, sessionID))
          .orderBy(asc(JobTable.time_created), asc(JobTable.notification_id))
          .all()
          .pipe(Effect.orDie)
        // Read only producer metadata, not archived user text or a duplicate transcript.
        // The latest delivered prompt and every still-pending prompt cover a child blocked
        // in a tool even when a newer follow-up has already replaced its Job recovery input.
        const delivered = yield* db
          .select({
            origin: sql<unknown>`json_extract(${SessionMessageTable.data}, '$.metadata.experimental.subagent')`,
          })
          .from(SessionMessageTable)
          .innerJoin(SessionTable, eq(SessionMessageTable.session_id, SessionTable.id))
          .where(
            and(
              eq(SessionTable.parent_id, sessionID),
              eq(SessionMessageTable.type, "user"),
              sql`not exists (select 1 from session_message boundary
          where boundary.session_id = ${SessionTable.id} and boundary.id = json_extract(${SessionTable.revert}, '$.messageID')
          and boundary.seq <= ${SessionMessageTable.seq})`,
              sql`not exists (select 1 from session_message newer
          where newer.session_id = ${SessionMessageTable.session_id} and newer.type = 'user' and newer.seq > ${SessionMessageTable.seq}
          and not exists (select 1 from session_message boundary
            where boundary.session_id = ${SessionTable.id} and boundary.id = json_extract(${SessionTable.revert}, '$.messageID')
            and boundary.seq <= newer.seq))`,
            ),
          )
          .all()
          .pipe(Effect.orDie)
        const pending = yield* db
          .select({
            origin: sql<unknown>`json_extract(${SessionInboxTable.payload}, '$.metadata.experimental.subagent')`,
          })
          .from(SessionInboxTable)
          .innerJoin(SessionTable, eq(SessionInboxTable.session_id, SessionTable.id))
          .where(and(eq(SessionTable.parent_id, sessionID), eq(SessionInboxTable.type, "user")))
          .all()
          .pipe(Effect.orDie)
        const candidates = new Map<string, SessionSubagent.Origin>()
        for (const row of [...delivered, ...pending]) {
          const origin = decodeStoredOrigin(row.origin)
          if (Option.isSome(origin) && origin.value.parentSessionID === sessionID)
            candidates.set(origin.value.promptID, origin.value)
        }
        for (const job of jobs) {
          const origin = job.recovery.kind === "subagent" ? job.recovery.experimental?.subagent : undefined
          if (origin?.parentSessionID === sessionID) candidates.set(origin.promptID, origin)
        }
        const receipts = new Map<SessionMessage.ID, SessionSubagent.Receipt>()
        for (const origin of candidates.values()) {
          const receipt = yield* subagent(db, sessionID, origin.parentMessageID, origin.toolCallID)
          if (receipt?.origin.promptID === origin.promptID) receipts.set(origin.promptID, receipt)
        }
        const facts: SessionBackground.Job[] = jobs.flatMap((job) => {
          const origin = job.recovery.kind === "subagent" ? job.recovery.experimental?.subagent : undefined
          // A reverted, mismatched or otherwise unverifiable origin is not a navigable job.
          if (origin && !receipts.has(origin.promptID)) return []
          return [
            {
              id: job.id,
              notificationID: job.notificationID,
              completionID: origin ? SessionMessage.ID.make(`${origin.promptID}_completion`) : job.notificationID,
              kind: job.recovery.kind,
              title: job.title ?? undefined,
              status: job.status,
              taskStatus: job.taskStatus ?? undefined,
              started: job.started,
              completed: job.status === "running" ? undefined : job.updated,
              shell:
                job.recovery.kind === "shell"
                  ? {
                      id: job.recovery.shellID,
                      location: job.recovery.location ? { directory: job.recovery.location.directory } : undefined,
                    }
                  : undefined,
              origin: origin ? receipts.get(origin.promptID)?.origin : undefined,
            },
          ]
        })
        return {
          sessionID,
          jobs: facts,
          subagents: [...receipts.values()]
            .filter(
              (receipt) =>
                receipt.status === "pending" ||
                (receipt.current && receipt.status === "running") ||
                facts.some((job) => job.origin?.promptID === receipt.origin.promptID),
            )
            .map((receipt) => Struct.omit(receipt, ["output"])),
        }
      }),
    )
    .pipe(Effect.orDie)
})

export * as SessionHistory from "./history.js"
