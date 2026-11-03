export * as SessionSubagent from "./session-subagent.js"

import { Schema } from "effect"
import { SessionID } from "./session-id.js"
import { SessionMessage } from "./session-message.js"
import { optional } from "./schema.js"

/** Experimental producer-owned identity, stored on the parent tool and admitted child prompt. */
export const Origin = Schema.Struct({
  parentSessionID: SessionID,
  parentMessageID: SessionMessage.ID,
  toolCallID: Schema.String,
  childSessionID: SessionID,
  promptID: SessionMessage.ID,
  agent: Schema.String,
  description: Schema.String,
  resumed: Schema.Boolean,
  background: Schema.Boolean,
}).annotate({ identifier: "Session.Subagent.Origin" })
export interface Origin extends Schema.Schema.Type<typeof Origin> {}

export const Receipt = Schema.Struct({
  origin: Origin,
  through: Schema.Int,
  current: Schema.Boolean,
  routing: Schema.Boolean,
  status: Schema.Literals(["pending", "running", "completed", "compacted", "error", "interrupted", "superseded"]),
  started: Schema.Finite.pipe(optional),
  completed: Schema.Finite.pipe(optional),
  output: Schema.String.pipe(optional),
  messageCount: Schema.Int,
  partCount: Schema.Int,
  toolCount: Schema.Int,
  tools: Schema.Array(Schema.Struct({ messageID: SessionMessage.ID, id: Schema.String,
    name: Schema.String, status: Schema.String, title: Schema.String.pipe(optional) })),
  retry: Schema.Int.pipe(optional),
}).annotate({ identifier: "Session.Subagent.Receipt" })
export interface Receipt extends Schema.Schema.Type<typeof Receipt> {}
