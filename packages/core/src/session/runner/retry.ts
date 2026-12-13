export * as SessionRunnerRetry from "./retry.js"

import { AIError } from "@opencode/ai/effect"
import { Agent } from "@opencode/schema/agent"
import { Model } from "@opencode/schema/model"
import { SessionError } from "@opencode/schema/session-error"
import { Clock, Duration, Effect } from "effect"
import { Bus } from "../../bus.js"
import { ModelRetry } from "../../model-retry.js"
import type { PluginHooks } from "../../plugin/hooks.js"
import { SessionEvent } from "../event.js"
import { SessionMessage } from "../message.js"
import { SessionSchema } from "../schema.js"

interface Input {
  readonly cause: AIError
  readonly error: SessionError.Error
  readonly agent: Agent.ID
  readonly model: Model.Ref
  readonly hook: (event: PluginHooks.Domains["session"]["retry"]) => Effect.Effect<void>
  readonly retry: boolean
}

export interface Decision {
  readonly retry: true
  readonly attempt: number
  readonly delay: number
  /** Retry count allowance; absent for the independent unreachable-network time window. */
  readonly budget?: number
  readonly windowMs?: number
}

export const policy = (sessionID: SessionSchema.ID) =>
  Effect.gen(function* () {
    const decide = yield* ModelRetry.policy
    return (input: Input) =>
      Effect.gen(function* () {
        const next = yield* decide(input)
        if (!next) return { retry: false as const, ...(input.retry ? { exhausted: true } : {}) }
        const event: PluginHooks.Domains["session"]["retry"] = {
          sessionID,
          agent: input.agent,
          model: input.model,
          error: input.error,
          attempt: next.attempt,
          decision: next.retry ? { retry: true, delay: next.delay } : { retry: false },
        }
        yield* input.hook(event)
        if (!event.decision.retry) return { retry: false as const, ...(next.exhausted ? { exhausted: true } : {}) }
        const normalized =
          Number.isFinite(event.decision.delay) && event.decision.delay >= 0
            ? Math.ceil(event.decision.delay)
            : next.delay
        return {
          retry: true as const,
          attempt: next.attempt,
          delay: normalized,
          ...("budget" in next ? { budget: next.budget } : { windowMs: next.windowMs }),
        }
      })
  })

export const make = (bus: Bus.Interface, sessionID: SessionSchema.ID) =>
  Effect.gen(function* () {
    const policyDecision = yield* policy(sessionID)
    let exhausted = false
    let pending: { assistantMessageID: SessionMessage.ID; attempt: number } | undefined
    const decide = (input: Input) =>
      policyDecision(input).pipe(
        Effect.tap((decision) =>
          Effect.sync(() => {
            exhausted = !decision.retry && decision.exhausted === true
          }),
        ),
      )
    const settle = (disposition: typeof SessionMessage.RetryDisposition.Type) =>
      Effect.gen(function* () {
        if (!pending) return
        yield* bus.publish(SessionEvent.RetryChanged, {
          sessionID,
          ...pending,
          disposition: disposition === "failed" && exhausted ? "exhausted" : disposition,
        })
        pending = undefined
      })
    const start = (nextMessageID: SessionMessage.ID) =>
      Effect.gen(function* () {
        if (!pending) return
        yield* bus.publish(SessionEvent.RetryChanged, {
          sessionID,
          ...pending,
          nextMessageID,
          started: yield* Clock.currentTimeMillis,
        })
      })
    const wait = (input: {
      readonly decision: Decision
      readonly assistantMessageID: SessionMessage.ID
      readonly error: SessionError.Error
    }) =>
      Effect.gen(function* () {
        const scheduled = yield* Clock.currentTimeMillis
        yield* bus.publish(SessionEvent.RetryScheduled, {
          sessionID,
          assistantMessageID: input.assistantMessageID,
          attempt: input.decision.attempt,
          at: scheduled + input.decision.delay,
          error: input.error,
          experimental: {
            ...(input.decision.budget === undefined ? {} : { budget: input.decision.budget }),
            ...(input.decision.windowMs === undefined ? {} : { windowMs: input.decision.windowMs }),
          },
        })
        pending = { assistantMessageID: input.assistantMessageID, attempt: input.decision.attempt }
        const remaining = Math.max(0, scheduled + input.decision.delay - (yield* Clock.currentTimeMillis))
        yield* Effect.sleep(Duration.millis(remaining))
      })
    return { decide, wait, start, settle, attempt: () => pending?.attempt }
  })
