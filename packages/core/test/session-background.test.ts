import { describe, expect } from "bun:test"
import { Bus } from "@opencode/core/bus"
import { Database } from "@opencode/core/database/database"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { Job } from "@opencode/core/job"
import { Session } from "@opencode/core/session"
import { SessionContinuation } from "@opencode/core/session/continuation"
import { SessionEvent } from "@opencode/core/session/event"
import { SessionHistory } from "@opencode/core/session/history"
import { SessionMessage } from "@opencode/core/session/message"
import { SessionStore } from "@opencode/core/session/store"
import { SubagentCompletion } from "@opencode/core/session/subagent-completion"
import { AbsolutePath } from "@opencode/schema/schema"
import type { View } from "@opencode/schema/session-background"
import { SessionBackground } from "@opencode/core/session/background"
import { SessionSchema } from "@opencode/core/session/schema"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Global } from "@opencode/util/global"
import { Context, Deferred, Effect, Exit, Layer, Queue, Scope, Stream } from "effect"
import { tempGlobalLayer } from "./fixture/global"
import { offlineModels } from "./fixture/models"
import { invocation } from "./fixture/subagent"
import { tmpdirScoped } from "./fixture/tmpdir"
import { it, testEffect } from "./lib/effect"

const nodes = LayerNode.group([Session.node, SessionStore.node, Database.node, Bus.node, Job.node])
const background = testEffect(AppNodeBuilder.build(nodes, [Global.node.replace(tempGlobalLayer), offlineModels]))
const setup = Effect.gen(function* () {
  const directory = yield* tmpdirScoped()
  const sessions = yield* Session.Service
  const parent = yield* sessions.create({ location: { directory: AbsolutePath.make(directory.path) } })
  const child = yield* sessions.create({ parentID: parent.id })
  const bus = yield* Bus.Service
  const jobs = yield* Job.Service
  const db = (yield* Database.Service).db
  return { sessions, parent, child, bus, jobs, db, directory }
})

background.live("publishes committed admission, settlement and removal snapshots without bodies or ghost jobs", () =>
  Effect.gen(function* () {
    const f = yield* setup
    const changed = yield* Queue.unbounded<View>()
    yield* f.bus.subscribe(SessionEvent.BackgroundChanged).pipe(
      Stream.runForEach((event) =>
        SessionHistory.background(f.db, event.data.sessionID).pipe(
          Effect.flatMap((view) => Queue.offer(changed, view)),
        ),
      ),
      Effect.forkScoped({ startImmediately: true }),
    )
    const done = yield* Deferred.make<string>()
    const recovery: Job.Recovery = {
      kind: "shell",
      sessionID: f.parent.id,
      shellID: "shell-stack",
      command: "echo private",
      location: f.parent.location,
    }
    yield* f.jobs.start({ id: recovery.shellID, type: "shell", recovery, run: Deferred.await(done) })
    expect((yield* f.sessions.backgroundActivity(f.parent.id)).jobs).toEqual([])
    yield* f.jobs.background(recovery.shellID)
    const running = (yield* Queue.take(changed)).jobs[0]
    expect(running).toMatchObject({
      id: recovery.shellID,
      status: "running",
      shell: { id: recovery.shellID, location: { directory: f.directory.path } },
    })
    if (!running) return yield* Effect.die("missing job")
    yield* Deferred.succeed(done, "PRIVATE SHELL OUTPUT")
    yield* f.jobs.wait({ id: recovery.shellID })
    const settled = (yield* Queue.take(changed)).jobs[0]
    expect(settled).toMatchObject({
      notificationID: running.notificationID,
      completionID: running.completionID,
      status: "completed",
    })
    expect(JSON.stringify(settled)).not.toContain("PRIVATE SHELL OUTPUT")
    const moved = yield* tmpdirScoped()
    yield* f.bus.publish(SessionEvent.Moved, {
      sessionID: f.parent.id,
      projectID: f.parent.projectID,
      location: { directory: AbsolutePath.make(moved.path) },
    })
    expect((yield* f.sessions.backgroundActivity(f.parent.id)).jobs[0]?.shell?.location?.directory).toBe(
      f.parent.location.directory,
    )
    yield* f.sessions.synthetic({
      id: running.completionID,
      sessionID: f.parent.id,
      text: "PRIVATE SHELL OUTPUT",
      resume: false,
    })
    yield* f.jobs.completeBackground(running.notificationID)
    expect((yield* Queue.take(changed)).jobs).toEqual([])
    expect((yield* f.sessions.inbox(f.parent.id)).map((item) => item.id)).toEqual([running.completionID])
    yield* f.bus.publish(SessionEvent.InboxDelivered, { sessionID: f.parent.id, inboxID: running.completionID })
    expect(yield* f.sessions.inbox(f.parent.id)).toEqual([])
    yield* f.jobs.start({
      id: "image-stack",
      type: "image",
      recovery: { kind: "image", sessionID: f.parent.id, path: "/private/image.png", model: "test" },
      run: Effect.never,
    })
    yield* f.jobs.background("image-stack")
    expect((yield* Queue.take(changed)).jobs).toMatchObject([{ kind: "image", status: "running" }])
    yield* f.jobs.cancelSession(f.parent.id)
    // Session cancellation removes its rows once, without publishing an intermediate settlement.
    expect((yield* Queue.take(changed)).jobs).toEqual([])
    expect((yield* f.sessions.backgroundActivity(f.parent.id)).jobs).toEqual([])
    expect(yield* f.jobs.pendingBackground).toEqual([])
  }),
)

background.live(
  "older joined observers cannot delete successor recovery; completion identity survives observer restart and pause",
  () =>
    Effect.gen(function* () {
      const f = yield* setup
      const first = yield* invocation(f.parent.id, f.child.id)
      const recovery = {
        kind: "subagent" as const,
        parentSessionID: f.parent.id,
        childSessionID: f.child.id,
        agent: first.agent,
        description: first.description,
        experimental: { subagent: first },
      }
      const done = yield* Deferred.make<string>()
      yield* f.jobs.start({ id: f.child.id, type: "subagent", recovery, run: Deferred.await(done) })
      yield* f.jobs.background(f.child.id)
      const marker = (yield* f.jobs.pendingBackground)[0]
      const next = yield* invocation(f.parent.id, f.child.id, { pending: true, resumed: true })
      const successor = { ...recovery, experimental: { subagent: next } }
      yield* f.jobs.start({
        id: f.child.id,
        type: "subagent",
        recovery: successor,
        run: Effect.die("joined work must not restart"),
      })
      expect((yield* f.sessions.backgroundActivity(f.parent.id)).subagents).toMatchObject([
        { origin: { promptID: first.promptID }, current: true, routing: true },
        { origin: { promptID: next.promptID }, status: "pending", routing: false },
      ])
      yield* f.bus.publish(SessionEvent.Execution.Succeeded, { sessionID: f.child.id })
      yield* Deferred.succeed(done, "PRIVATE JOINED OUTPUT")
      yield* f.jobs.wait({ id: f.child.id })
      yield* f.bus.publish(SessionEvent.Compaction.Started, { sessionID: f.parent.id, reason: "manual" })
      yield* f.bus.publish(SessionEvent.Compaction.Ended, {
        sessionID: f.parent.id,
        reason: "manual",
        text: "PRIVATE SUMMARY",
        pause: true,
      })
      const completion = {
        status: "completed" as const,
        notificationID: marker.notificationID,
        recovery,
        resume: false,
      }
      yield* SubagentCompletion.deliver(f.sessions, f.jobs, completion)
      expect((yield* f.jobs.pendingBackground)[0]?.recovery).toEqual(successor)
      const restarted = yield* Job.make
      yield* SubagentCompletion.deliver(f.sessions, restarted, completion)
      const notices = yield* f.sessions.inbox(f.parent.id)
      expect(notices.map((item) => item.id)).toEqual([SessionMessage.ID.make(`${first.promptID}_completion`)])
      expect(yield* SessionContinuation.paused(f.db, f.parent.id)).toBe(true)
      expect((yield* f.sessions.backgroundActivity(f.parent.id)).jobs).toMatchObject([
        { completionID: `${next.promptID}_completion`, origin: { promptID: next.promptID } },
      ])
      yield* f.bus.publish(SessionEvent.InboxDelivered, { sessionID: f.child.id, inboxID: next.promptID })
      yield* f.bus.publish(SessionEvent.Execution.Succeeded, { sessionID: f.child.id })
      yield* SubagentCompletion.deliver(f.sessions, restarted, { ...completion, recovery: successor })
      expect(yield* restarted.pendingBackground).toEqual([])
      expect((yield* f.sessions.backgroundActivity(f.parent.id)).jobs).toEqual([])
      expect((yield* f.sessions.inbox(f.parent.id)).map((item) => item.id)).toEqual([
        SessionMessage.ID.make(`${first.promptID}_completion`),
        SessionMessage.ID.make(`${next.promptID}_completion`),
      ])
    }),
)

it.live("cold SQLite attach retains the body-free active stack across parent compaction", () =>
  Effect.gen(function* () {
    const directory = yield* tmpdirScoped()
    const make = () =>
      AppNodeBuilder.build(nodes, [
        Global.node.replace(tempGlobalLayer),
        offlineModels,
        Database.node.replace(Database.configured({ path: `${directory.path}/background.sqlite` })),
      ])
    const scope = yield* Scope.make()
    yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
    const context = yield* Layer.build(make()).pipe(Scope.provide(scope))
    const sessions = Context.get(context, Session.Service)
    const bus = Context.get(context, Bus.Service)
    const jobs = Context.get(context, Job.Service)
    const parent = yield* sessions.create({ location: { directory: AbsolutePath.make(directory.path) } })
    const child = yield* sessions.create({ parentID: parent.id })
    const origin = yield* invocation(parent.id, child.id).pipe(Effect.provide(context))
    const next = yield* invocation(parent.id, child.id, { pending: true, resumed: true }).pipe(Effect.provide(context))
    yield* jobs.start({
      id: child.id,
      type: "subagent",
      recovery: {
        kind: "subagent",
        parentSessionID: parent.id,
        childSessionID: child.id,
        agent: next.agent,
        description: next.description,
        experimental: { subagent: next },
      },
      run: Effect.never,
    })
    yield* jobs.background(child.id)
    for (const recovery of [
      {
        kind: "shell",
        sessionID: parent.id,
        shellID: "cold-shell",
        command: "private-command",
        location: parent.location,
      },
      { kind: "image", sessionID: parent.id, path: "/private/image.png", model: "test" },
    ] satisfies Job.Recovery[]) {
      yield* jobs.start({ id: recovery.kind, type: recovery.kind, recovery, run: Effect.never })
      yield* jobs.background(recovery.kind)
    }
    yield* bus.publish(SessionEvent.Compaction.Started, { sessionID: parent.id, reason: "manual" })
    yield* bus.publish(SessionEvent.Compaction.Ended, {
      sessionID: parent.id,
      reason: "manual",
      text: "PRIVATE PARENT SUMMARY",
      pause: true,
    })
    const completionID = SessionMessage.ID.create()
    yield* sessions.synthetic({
      id: completionID,
      sessionID: parent.id,
      text: "PRIVATE COMPLETION BODY",
      resume: false,
      description: "Completed task",
      metadata: { source: "shell", shellID: "previous-shell", state: "completed" },
    })
    const before = yield* sessions.backgroundActivity(parent.id)
    expect(before.jobs.map((job) => job.kind).sort()).toEqual(["image", "shell", "subagent"])
    expect(before.subagents.map((receipt) => receipt.origin.promptID)).toEqual([origin.promptID, next.promptID])
    expect(JSON.stringify(before)).not.toContain("PRIVATE")
    expect(before.jobs.every((job) => !("output" in job) && !("error" in job))).toBe(true)
    yield* Scope.close(scope, Exit.void)
    const cold = yield* Layer.build(make())
    expect(yield* Context.get(cold, SessionStore.Service).background(parent.id)).toEqual(before)
    expect(yield* Context.get(cold, Job.Service).get(child.id)).toBeUndefined()
    const attached = Context.get(cold, Session.Service)
    expect((yield* attached.inbox(parent.id)).map((item) => item.id)).toEqual([completionID])
    yield* Context.get(cold, Bus.Service).publish(SessionEvent.InboxDelivered, {
      sessionID: parent.id,
      inboxID: completionID,
    })
    expect(yield* attached.inbox(parent.id)).toEqual([])
  }),
)

background.live("does not discover invocations with mismatched producer facts or parent ownership", () =>
  Effect.gen(function* () {
    const f = yield* setup
    const origin = yield* invocation(f.parent.id, f.child.id, { background: false })
    yield* f.jobs.start({
      id: f.child.id,
      type: "subagent",
      recovery: {
        kind: "subagent",
        parentSessionID: f.parent.id,
        childSessionID: f.child.id,
        agent: origin.agent,
        description: origin.description,
        experimental: { subagent: origin },
      },
      run: Effect.never,
    })
    yield* f.jobs.background(f.child.id)
    for (const changed of [
      { ...origin, promptID: SessionMessage.ID.create() },
      { ...origin, agent: "wrong-agent" },
      { ...origin, description: "wrong-description" },
      { ...origin, resumed: !origin.resumed },
      { ...origin, childSessionID: f.parent.id },
    ]) {
      yield* f.sessions.bindSubagent(changed)
      expect(yield* f.sessions.subagent(f.parent.id, origin.parentMessageID, origin.toolCallID)).toBeUndefined()
      expect((yield* f.sessions.backgroundActivity(f.parent.id)).subagents).toEqual([])
      expect((yield* f.sessions.backgroundActivity(f.parent.id)).jobs).toEqual([])
    }
    yield* f.sessions.bindSubagent(origin)
    expect((yield* f.sessions.backgroundActivity(f.parent.id)).subagents).toHaveLength(1)
    expect(yield* f.sessions.subagent(f.child.id, origin.parentMessageID, origin.toolCallID)).toBeUndefined()
    expect(yield* f.sessions.subagent(f.parent.id, origin.parentMessageID, "wrong-tool")).toBeUndefined()
  }),
)
const root = SessionSchema.ID.make("ses_root")
const child = SessionSchema.ID.make("ses_child")
const grandchild = SessionSchema.ID.make("ses_grandchild")
const other = SessionSchema.ID.make("ses_other")

const sessions = new Map<
  SessionSchema.ID,
  { readonly parentID?: SessionSchema.ID; readonly agent?: string; readonly title?: string }
>([
  [root, { agent: "build", title: "Root" }],
  [child, { parentID: root, agent: "explore", title: "Child work" }],
  [grandchild, { parentID: child }],
  [other, { agent: "build", title: "Unrelated" }],
])

const store: SessionBackground.Lookup = {
  get: (sessionID) => Effect.succeed(sessions.get(sessionID)),
}

const noJobs = { runningBackground: Effect.succeed([]) }

describe("SessionBackground.outstanding", () => {
  it.effect("includes active descendants with their agent and title", () =>
    Effect.gen(function* () {
      const items = yield* SessionBackground.outstanding(noJobs, store, root, new Set([root, child, grandchild, other]))

      expect(items).toEqual([
        { kind: "subagent", sessionID: root, childSessionID: child, agent: "explore", description: "Child work" },
        { kind: "subagent", sessionID: child, childSessionID: grandchild, agent: "subagent", description: "Subagent" },
      ])
    }),
  )

  it.effect("does not duplicate running background children or include itself and unrelated sessions", () =>
    Effect.gen(function* () {
      const items = yield* SessionBackground.outstanding(
        {
          runningBackground: Effect.succeed([
            {
              kind: "subagent" as const,
              parentSessionID: root,
              childSessionID: child,
              agent: "explore",
              description: "Already running",
            },
          ]),
        },
        store,
        root,
        new Set([root, child, other]),
      )

      expect(items).toEqual([
        {
          kind: "subagent",
          sessionID: root,
          childSessionID: child,
          agent: "explore",
          description: "Already running",
        },
      ])
      expect(yield* SessionBackground.outstanding(noJobs, store, root, new Set([root, other]))).toEqual([])
    }),
  )

  it.effect("skips cancelled descendants when job state is available", () =>
    Effect.gen(function* () {
      const jobs = {
        runningBackground: Effect.succeed([]),
        get: (sessionID: string) =>
          Effect.succeed(
            sessionID === child ? info(child, "cancelled") : info(grandchild, "running", SessionMessage.ID.create()),
          ),
      }

      expect(yield* SessionBackground.outstanding(jobs, store, root, new Set([child, grandchild]))).toEqual([
        { kind: "subagent", sessionID: child, childSessionID: grandchild, agent: "subagent", description: "Subagent" },
      ])
    }),
  )
})

const info = (id: SessionSchema.ID, status: Job.Status, notificationID?: SessionMessage.ID): Job.Info => ({
  id,
  type: "subagent",
  status,
  started_at: 0,
  ...(notificationID ? { notificationID } : {}),
})
