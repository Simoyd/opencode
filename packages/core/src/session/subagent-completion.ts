export * as SubagentCompletion from "./subagent-completion.js"

import { Effect } from "effect"
import type { Job } from "../job.js"
import type { Session } from "../session.js"
import { SessionMessage } from "./message.js"

export const NO_TEXT = "Subagent completed without a text response."

export const compactedText = (sessionID: string, summary: string) =>
  `<subagent sessionID="${sessionID}" state="compacted">\nTask unfinished: the subagent stopped after compaction.\n\n${summary}\n</subagent>`

export function text(message: SessionMessage.Info | undefined) {
  if (message?.type !== "assistant") return NO_TEXT
  return (
    message.content
      .filter((part) => part.type === "text")
      .map((part) => part.text)
      .filter((text) => text.length > 0)
      .join("\n\n") || NO_TEXT
  )
}

export const deliver = Effect.fnUntraced(function* (
  sessions: Pick<Session.Interface, "synthetic" | "subagent" | "compacted">,
  jobs: Pick<Job.Interface, "completeBackground">,
  input: Pick<Job.Info, "status" | "taskStatus" | "output" | "error" | "notificationID"> & {
    recovery: Extract<Job.Recovery, { kind: "subagent" }>
    resume?: boolean
  },
) {
  if (input.status === "running") return
  const recovery = input.recovery
  const origin = recovery.experimental?.subagent
  const receipt = origin ? yield* sessions.subagent(origin.parentSessionID, origin.parentMessageID, origin.toolCallID) : undefined
  const compacted = origin ? receipt?.status === "compacted" ? receipt.output : undefined
    : input.status !== "completed" ? undefined
      : input.taskStatus === "compacted" ? input.output : yield* sessions.compacted(recovery.childSessionID)
  // Joined jobs may span several admitted follow-ups. Their cached output is not a per-invocation result.
  const status = compacted !== undefined ? "compacted" : origin ? receipt?.status === "completed" ? "completed"
    : receipt?.status === "interrupted" || receipt?.status === "superseded" || (receipt && input.status === "cancelled") ? "cancelled" : "error" : input.status
  const text =
    status === "compacted" ? `Task unfinished: the subagent stopped after compaction.\n\n${compacted}` : status === "completed"
      ? ((origin ? receipt?.output : input.output) ?? NO_TEXT)
      : status === "error"
        ? (input.error ?? "Subagent failed")
        : receipt?.status === "superseded" ? "Subagent invocation superseded by a follow-up." : "Subagent cancelled"
  yield* sessions.synthetic({
    ...(origin ? { id: SessionMessage.ID.make(`${origin.promptID}_completion`) }
      : input.notificationID ? { id: input.notificationID } : {}),
    sessionID: recovery.parentSessionID,
    ...(input.resume === false ? { resume: false } : {}),
    description: recovery.description,
    text: `<subagent sessionID="${recovery.childSessionID}" state="${status}" description="${recovery.description}">\n${text}\n</subagent>`,
    metadata: { source: "subagent", childID: recovery.childSessionID, agent: recovery.agent, state: status,
      ...(recovery.experimental ? { experimental: recovery.experimental } : {}) },
  })
  if (input.notificationID) yield* jobs.completeBackground(input.notificationID, origin?.promptID)
})
