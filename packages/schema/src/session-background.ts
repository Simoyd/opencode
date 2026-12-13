export * as SessionBackground from "./session-background.js"

import { Schema, Struct } from "effect"
import { SessionID } from "./session-id.js"
import { SessionMessage } from "./session-message.js"
import { SessionSubagent } from "./session-subagent.js"
import { Location } from "./location.js"
import { optional } from "./schema.js"

/** No transcript, result, error, or shell output bodies. Fetch exact receipts/output separately. */
export const Subagent = Schema.Struct(Struct.omit(SessionSubagent.Receipt.fields, ["output"])).annotate({
  identifier: "Session.Background.Subagent",
})
export interface Subagent extends Schema.Schema.Type<typeof Subagent> {}

export const Job = Schema.Struct({
  id: Schema.String,
  notificationID: SessionMessage.ID,
  completionID: SessionMessage.ID,
  kind: Schema.Literals(["shell", "subagent", "image", "video", "codemode"]),
  title: Schema.String.pipe(optional),
  status: Schema.Literals(["running", "completed", "error", "cancelled"]),
  taskStatus: Schema.Literal("compacted").pipe(optional),
  started: Schema.Finite,
  completed: Schema.Finite.pipe(optional),
  shell: Schema.Struct({ id: Schema.String, location: Location.PublicRef.pipe(optional) }).pipe(optional),
  origin: SessionSubagent.Origin.pipe(optional),
}).annotate({ identifier: "Session.Background.Job" })
export interface Job extends Schema.Schema.Type<typeof Job> {}

export const View = Schema.Struct({
  sessionID: SessionID,
  jobs: Schema.Array(Job),
  subagents: Schema.Array(Subagent),
}).annotate({ identifier: "Session.Background.View" })
export interface View extends Schema.Schema.Type<typeof View> {}
