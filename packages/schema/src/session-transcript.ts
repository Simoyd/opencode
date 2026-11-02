export * as SessionTranscript from "./session-transcript.js"

import { Schema } from "effect"
import { SessionMessage } from "./session-message.js"
import { Session } from "./session.js"
import { SessionInbox } from "./session-inbox.js"
import { optional } from "./schema.js"
import { SessionContextInput } from "./session-context-input.js"

/** Experimental canonical transcript read model; no independent persisted history. */
export const Entry = Schema.Struct({ seq: Schema.Int, message: SessionMessage.Info })
export interface Entry extends Schema.Schema.Type<typeof Entry> {}
export const Region = Schema.Struct({
  id: SessionMessage.ID,
  seq: Schema.Int,
  created: Schema.Number,
  startID: SessionMessage.ID,
  startCreated: Schema.Number,
  count: Schema.Int,
  summaryPreview: Schema.String,
  precedingID: SessionMessage.ID.pipe(optional),
}).annotate({ identifier: "Session.Transcript.Region" })
export interface Region extends Schema.Schema.Type<typeof Region> {}
export const Todo = Schema.Struct({ content: Schema.String, status: Schema.String })
export const View = Schema.Struct({
  through: Schema.Int,
  session: Session.Info,
  inbox: Schema.Array(Schema.Struct({ seq: Schema.Int, item: SessionInbox.Info })),
  regions: Schema.Array(Region),
  current: Schema.Array(Entry).annotate({ description: "Current rows, beginning with the latest completed canonical compaction summary when one exists; older region bodies require explicit selection." }),
  todos: Schema.Array(Todo),
  stagedContext: SessionContextInput.Status,
}).annotate({ identifier: "Session.Transcript.View" })
export interface View extends Schema.Schema.Type<typeof View> {}
export const Body = Schema.Struct({
  through: Schema.Int,
  region: Region,
  entries: Schema.Array(Entry),
}).annotate({ identifier: "Session.Transcript.Body" })
export interface Body extends Schema.Schema.Type<typeof Body> {}
