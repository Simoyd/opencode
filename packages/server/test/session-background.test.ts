import { expect } from "bun:test"
import { Bus } from "@opencode/core/bus"
import { Form } from "@opencode/core/form"
import { Instance } from "@opencode/core/instance"
import { Permission } from "@opencode/core/permission"
import { PermissionSaved } from "@opencode/core/permission/saved"
import { Project } from "@opencode/core/project"
import { Session } from "@opencode/core/session"
import { SessionEvent } from "@opencode/core/session/event"
import { SessionMessage } from "@opencode/core/session/message"
import { AbsolutePath } from "@opencode/schema/schema"
import { Agent } from "@opencode/schema/agent"
import { Model } from "@opencode/schema/model"
import { Provider } from "@opencode/schema/provider"
import { SessionBackground } from "@opencode/schema/session-background"
import { Global } from "@opencode/util/global"
import { Context, Effect, Fiber, Layer, Schema, Stream } from "effect"
import { HttpEffect, HttpRouter, HttpServer } from "effect/http"
import { tempGlobalLayer } from "../../core/test/fixture/global"
import { invocation } from "../../core/test/fixture/subagent"
import { tmpdirScoped } from "../../core/test/fixture/tmpdir"
import { isolatedAncestry } from "../../core/test/fixture/ancestry"
import { it } from "../../core/test/lib/effect"
import { createEmbeddedRoutes } from "../src/routes"

const setup = Effect.gen(function* () {
  const directory = yield* tmpdirScoped()
  const context = yield* Layer.build(
    createEmbeddedRoutes(
      {
        database: { path: ":memory:" },
        config: { project: false },
        models: { fetch: false },
        fs: { filewatcher: false },
      },
      [Global.node.replace(tempGlobalLayer), isolatedAncestry],
    ).pipe(Layer.provide(HttpServer.layerServices)),
  )
  const sessions = Context.get(context, Session.Service)
  const bus = Context.get(context, Bus.Service)
  const instances = Context.get(context, Instance.Service)
  const handler = Context.get(context, HttpRouter.HttpRouter).asHttpEffect().pipe(HttpEffect.toWebHandlerWith(context))
  const request = (route: string, body?: unknown) =>
    Effect.promise(() =>
      handler(
        new Request(`http://opencode.local${route}`, {
          method: body === undefined ? "GET" : "POST",
          headers: { "content-type": "application/json" },
          body: body === undefined ? undefined : JSON.stringify(body),
        }),
      ),
    )
  const parent = yield* sessions.create({ location: { directory: AbsolutePath.make(directory.path) } })
  const child = yield* sessions.create({
    parentID: parent.id,
    permissions: [{ action: "*", resource: "*", effect: "ask" }],
  })
  const bind = (options?: Parameters<typeof invocation>[2]) =>
    invocation(parent.id, child.id, options).pipe(Effect.provide(context))
  const origin = yield* bind()
  const source = { messageID: SessionMessage.ID.create(), id: "child-tool" }
  const owner = { sessionID: child.id, assistantMessageID: source.messageID }
  yield* bus.publish(SessionEvent.Step.Started, {
    ...owner,
    agent: Agent.ID.make("build"),
    model: { providerID: Provider.ID.make("test"), id: Model.ID.make("test") },
    started: 0,
  })
  yield* bus.publish(SessionEvent.Tool.Input.Started, { ...owner, id: source.id, name: "shell" })
  yield* bus.publish(SessionEvent.Tool.Called, { ...owner, id: source.id, input: {}, executed: false })
  const route = (value = origin, sessionID = parent.id) =>
    `/api/experimental/session/${sessionID}/subagent/${value.parentMessageID}/${value.toolCallID}/interaction`
  const snapshot = Effect.gen(function* () {
    const response = yield* request(`/api/experimental/session/${parent.id}/background`)
    expect(response.status).toBe(200)
    return Schema.decodeUnknownSync(Schema.Struct({ data: SessionBackground.View }))(
      yield* Effect.promise(() => response.json()),
    ).data
  })
  return { context, sessions, bus, instances, request, parent, child, origin, source, bind, route, snapshot }
})

for (const moved of [false, true]) {
it.live(`routes background approvals to the delivered owner while a follow-up waits; Always saves native project grants (moved=${moved})`, () =>
  Effect.gen(function* () {
    const f = yield* setup
    if (moved) {
      const destination = yield* tmpdirScoped()
      const project = yield* Context.get(f.context, Project.Service).resolve(AbsolutePath.make(destination.path))
      // Seed the canonical move event; the route must resolve the child's current
      // Location, not the parent's or the invocation's original placement.
      yield* f.bus.publish(SessionEvent.Moved, {
        sessionID: f.child.id,
        location: { directory: AbsolutePath.make(destination.path) },
        projectID: project.id,
      })
    }
    const child = yield* f.sessions.get(f.child.id)
    expect(child.projectID === f.parent.projectID).toBe(!moved)
    const requested = yield* f.bus
      .subscribe(Permission.Event.Asked)
      .pipe(Stream.runHead, Effect.forkScoped({ startImmediately: true }))
    const assertion = yield* Permission.Service.use((permissions) =>
      permissions.assert({
        sessionID: f.child.id,
        action: "shell",
        resources: ["echo allowed"],
        save: ["echo *"],
        source: { type: "tool", ...f.source },
      }),
    ).pipe(f.instances.provide(child), Effect.forkScoped({ startImmediately: true }))
    const event = (yield* Fiber.join(requested)).valueOrUndefined
    if (!event) return yield* Effect.die("permission request missing")
    const pending = event.data
    const next = yield* f.bind({ pending: true, resumed: true })
    const interaction = { kind: "permission", id: pending.id, request: pending, decision: "always" }
    expect((yield* f.request(f.route(next), { promptID: next.promptID, interaction })).status).toBe(409)
    expect((yield* f.request(f.route(), { promptID: next.promptID, interaction })).status).toBe(409)
    expect(
      (yield* f.request(f.route(), {
        promptID: f.origin.promptID,
        interaction: { ...interaction, request: { ...pending, resources: ["different facts"] } },
      })).status,
    ).toBe(409)
    expect((yield* f.request(f.route(f.origin, f.child.id), { promptID: f.origin.promptID, interaction })).status).toBe(
      409,
    )
    for (const changed of [{ save: ["invented *"] }, { message: "changed explanation" }])
      expect((yield* f.request(f.route(), {
        promptID: f.origin.promptID,
        interaction: { ...interaction, request: { ...pending, ...changed } },
      })).status).toBe(409)
    expect((yield* f.snapshot).subagents).toMatchObject([
      { origin: { promptID: f.origin.promptID }, current: true, routing: true },
      { origin: { promptID: next.promptID }, status: "pending", routing: false },
    ])
    expect((yield* f.request(f.route(), { promptID: f.origin.promptID, interaction })).status).toBe(204)
    yield* Fiber.join(assertion)
    expect((yield* f.sessions.get(f.child.id)).permissions).toEqual(f.child.permissions)
    expect((yield* f.sessions.get(f.parent.id)).permissions ?? []).toEqual([])
    const grandchild = yield* f.sessions.create({ parentID: f.child.id })
    expect(grandchild.permissions).toEqual(f.child.permissions)
    expect(yield* Context.get(f.context, PermissionSaved.Service).list({ projectID: child.projectID })).toMatchObject([
      { action: "shell", resource: "echo *", projectID: child.projectID },
    ])
    if (moved)
      expect(yield* Context.get(f.context, PermissionSaved.Service).list({ projectID: f.parent.projectID })).toEqual([])
    expect((yield* f.request(f.route(), { promptID: f.origin.promptID, interaction })).status).toBe(409)
  }),
)
}

it.live(
  "routes exact background forms and rejects wrong source, hidden owner, hidden prompt and delivered supersession",
  () =>
    Effect.gen(function* () {
      const f = yield* setup
      const form = yield* Form.Service.use((forms) =>
        forms.create({
          sessionID: f.child.id,
          title: "Child choice",
          fields: [{ key: "choice", type: "string" }],
          metadata: { tool: f.source },
        }),
      ).pipe(f.instances.provide(f.child))
      const interaction = { kind: "form", id: form.id, request: form, answer: { choice: "yes" } }
      const reply = () => f.request(f.route(), { promptID: f.origin.promptID, interaction })
      expect(
        (yield* f.request(f.route(), {
          promptID: f.origin.promptID,
          interaction: { ...interaction, request: { ...form, title: "stale" } },
        })).status,
      ).toBe(409)
      const wrong = yield* Form.Service.use((forms) =>
        forms.create({
          sessionID: f.child.id,
          title: "Wrong source",
          fields: [{ key: "choice", type: "string" }],
          metadata: { tool: { ...f.source, id: "other-tool" } },
        }),
      ).pipe(f.instances.provide(f.child))
      expect(
        (yield* f.request(f.route(), {
          promptID: f.origin.promptID,
          interaction: { ...interaction, id: wrong.id, request: wrong },
        })).status,
      ).toBe(409)
      for (const [sessionID, messageID] of [
        [f.parent.id, f.origin.parentMessageID],
        [f.child.id, f.origin.promptID],
      ] as const) {
        yield* f.bus.publish(SessionEvent.RevertEvent.Staged, { sessionID, revert: { messageID } })
        expect((yield* reply()).status).toBe(409)
        expect((yield* f.snapshot).subagents).toEqual([])
        yield* f.bus.publish(SessionEvent.RevertEvent.Cleared, { sessionID })
      }
      const next = yield* f.bind({ resumed: true })
      expect((yield* reply()).status).toBe(409)
      // Staged revert hides the newer prompt: discovery must return the old visible invocation.
      yield* f.bus.publish(SessionEvent.RevertEvent.Staged, {
        sessionID: f.child.id,
        revert: { messageID: next.promptID },
      })
      expect((yield* f.snapshot).subagents).toMatchObject([
        { origin: { promptID: f.origin.promptID }, current: true, routing: true },
      ])
      expect((yield* reply()).status).toBe(204)
      expect(yield* Form.Service.use((forms) => forms.state(form.id)).pipe(f.instances.provide(f.child))).toMatchObject(
        { status: "answered", answer: { choice: "yes" } },
      )
    }),
)
