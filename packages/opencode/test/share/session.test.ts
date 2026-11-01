import { expect } from "bun:test"
import { Effect, Exit, Layer, Result } from "effect"
import { AppNodeBuilder } from "@opencode-ai/core/effect/app-node-builder"
import { LayerNode } from "@opencode-ai/core/effect/layer-node"
import { SessionProjector } from "@opencode-ai/core/session/projector"
import { Session } from "@/session/session"
import { SessionLifecycle } from "@/session/lifecycle"
import { SessionShare } from "@/share/session"
import { InstanceBootstrap } from "@/project/bootstrap"
import { testEffect } from "../lib/effect"

const it = testEffect(
  AppNodeBuilder.build(LayerNode.group([SessionShare.node, Session.node, SessionLifecycle.node, SessionProjector.node]), [
    [InstanceBootstrap.node, Layer.succeed(InstanceBootstrap.Service, InstanceBootstrap.Service.of({ run: Effect.void }))],
  ]),
)

it.instance("retired sharing rejects publication and unshare only clears the persisted local link", () =>
  Effect.gen(function* () {
    const shares = yield* SessionShare.Service
    const sessions = yield* Session.Service
    const lifecycle = yield* SessionLifecycle.Service
    const session = yield* shares.create({ title: "retired sharing" })

    expect((yield* sessions.get(session.id)).share).toBeUndefined()
    const publication = yield* shares.share(session.id).pipe(Effect.result)
    expect(Result.isFailure(publication)).toBe(true)
    if (Result.isFailure(publication))
      expect(publication.failure).toEqual(new Error("Session sharing has been discontinued"))

    yield* sessions.setShare({ sessionID: session.id, share: { url: "https://share.example.test/legacy" } })
    yield* shares.unshare(session.id)
    expect((yield* sessions.get(session.id)).share).toBeUndefined()

    yield* lifecycle.remove(session.id)
    const unshare = yield* shares.unshare(session.id).pipe(Effect.exit)
    expect(Exit.isFailure(unshare)).toBe(true)
    const child = yield* shares.create({ parentID: session.id }).pipe(Effect.exit)
    expect(Exit.isFailure(child)).toBe(true)
  }),
)
