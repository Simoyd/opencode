export * as SessionContextInput from "./session-context-input.js"

import { Schema } from "effect"
import { NonNegativeInt, optional } from "./schema.js"
import { SessionMessage } from "./session-message.js"

/** Experimental provider-only, once, next-manual-prompt input. Never a transcript message. */
export const Staged = Schema.Struct({
  id: Schema.String,
  text: Schema.String,
  label: Schema.String.pipe(optional),
}).annotate({ identifier: "Session.ContextInput.Staged" })
export interface Staged extends Schema.Schema.Type<typeof Staged> {}

/** Private session-row projection; prompt binding is assigned by durable manual admission. */
export interface Pending extends Staged { readonly promptID?: SessionMessage.ID }

export const Status = Schema.Struct({
  through: Schema.Int,
  count: NonNegativeInt,
  byteCount: NonNegativeInt,
  estimatedTokenCount: NonNegativeInt,
}).annotate({ identifier: "Session.ContextInput.Status" })
export interface Status extends Schema.Schema.Type<typeof Status> {}

export const Visible = Schema.Struct({
  id: SessionMessage.ID,
  text: Schema.String,
  metadata: SessionMessage.User.fields.metadata,
}).annotate({ identifier: "Session.ContextInput.Visible" })
export interface Visible extends Schema.Schema.Type<typeof Visible> {}
