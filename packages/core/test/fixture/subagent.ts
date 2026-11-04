import { Agent } from "@opencode/core/agent"
import { Bus } from "@opencode/core/bus"
import { Session } from "@opencode/core/session"
import { SessionEvent } from "@opencode/core/session/event"
import { SessionMessage } from "@opencode/core/session/message"
import { Model } from "@opencode/schema/model"
import { Provider } from "@opencode/schema/provider"
import { SessionSubagent } from "@opencode/schema/session-subagent"
import { Effect } from "effect"

export const invocation = Effect.fnUntraced(function* (
  parentSessionID: Session.ID,
  childSessionID: Session.ID,
  options: { pending?: boolean; background?: boolean; resumed?: boolean } = {},
) {
  const bus = yield* Bus.Service
  const sessions = yield* Session.Service
  const origin: SessionSubagent.Origin = {
    parentSessionID,
    childSessionID,
    parentMessageID: SessionMessage.ID.create(),
    promptID: SessionMessage.ID.create(),
    toolCallID: "child-call",
    agent: "build",
    description: "Child task",
    resumed: options.resumed ?? false,
    background: options.background ?? true,
  }
  const owner = { sessionID: parentSessionID, assistantMessageID: origin.parentMessageID }
  yield* bus.publish(SessionEvent.Step.Started, {
    ...owner,
    agent: Agent.defaultID,
    model: { providerID: Provider.ID.make("test"), id: Model.ID.make("test") },
    started: 0,
  })
  yield* bus.publish(SessionEvent.Tool.Input.Started, { ...owner, id: origin.toolCallID, name: "subagent" })
  yield* bus.publish(SessionEvent.Tool.Called, { ...owner, id: origin.toolCallID, input: {}, executed: false })
  yield* sessions.bindSubagent(origin)
  if (origin.background)
    yield* bus.publish(SessionEvent.Tool.Success, {
      ...owner,
      id: origin.toolCallID,
      content: [{ type: "text", text: "Background launch body" }],
      executed: false,
      metadata: { experimental: { subagent: origin } },
    })
  yield* sessions.prompt({
    id: origin.promptID,
    sessionID: childSessionID,
    resume: false,
    text: "PRIVATE CHILD PROMPT",
    metadata: { experimental: { subagent: origin } },
  })
  if (!options.pending)
    yield* bus.publish(SessionEvent.InboxDelivered, { sessionID: childSessionID, inboxID: origin.promptID })
  return origin
})
