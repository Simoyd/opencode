import { ConfigV1 } from "@opencode-ai/core/v1/config/config"
import { SessionV1 } from "@opencode-ai/core/v1/session"
import { Database } from "@opencode-ai/core/database/database"
import { LayerNode } from "@opencode-ai/core/effect/layer-node"
import { SessionProjector } from "@opencode-ai/core/session/projector"
import { eq } from "drizzle-orm"
import { EventV2Bridge } from "@/event-v2-bridge"
import { expect, spyOn } from "bun:test"
import { Cause, Context, Deferred, Duration, Effect, Exit, Fiber, Layer, Ref } from "effect"
import path from "path"
import { fileURLToPath } from "url"
import { NamedError } from "@opencode-ai/core/util/error"
import { Agent as AgentSvc } from "../../src/agent/agent"
import { BackgroundJob } from "@/background/job"
import { Command } from "../../src/command"
import { Config } from "@/config/config"
import { LSP } from "@/lsp/lsp"
import { MCP } from "../../src/mcp"
import { Permission } from "../../src/permission"
import { Plugin } from "../../src/plugin"
import { Provider as ProviderSvc } from "@/provider/provider"
import { Env } from "../../src/env"
import { Git } from "../../src/git"
import { Image } from "../../src/image/image"

import { Question } from "../../src/question"
import { Todo } from "../../src/session/todo"
import { Session } from "@/session/session"
import { CompactionRegionTable, SessionMessageTable } from "@opencode-ai/core/session/sql"
import { LLM } from "../../src/session/llm"
import { MessageV2 } from "../../src/session/message-v2"
import { FSUtil } from "@opencode-ai/core/fs-util"
import { SessionCompaction } from "../../src/session/compaction"
import { SessionSummary } from "../../src/session/summary"
import { Instruction } from "../../src/session/instruction"
import { SessionProcessor } from "../../src/session/processor"
import { SessionPrompt } from "../../src/session/prompt"
import { SessionRevert } from "../../src/session/revert"
import { SessionLifecycle } from "../../src/session/lifecycle"
import { MessageID, PartID, SessionID } from "../../src/session/schema"
import { SessionStatus } from "../../src/session/status"
import { SessionStagedContext } from "../../src/session/staged-context"
import { SessionV2 } from "@opencode-ai/core/session"
import { SessionExecution } from "@opencode-ai/core/session/execution"
import { Skill } from "../../src/skill"
import { SystemPrompt } from "../../src/session/system"
import { Shell } from "@opencode-ai/core/shell"
import { Snapshot } from "../../src/snapshot"
import { ToolRegistry } from "@/tool/registry"
import { Truncate } from "@/tool/truncate"
import { CrossSpawnSpawner } from "@opencode-ai/core/cross-spawn-spawner"
import { Ripgrep } from "@opencode-ai/core/ripgrep"
import { Format } from "../../src/format"
import { TestInstance } from "../fixture/fixture"
import { awaitWithTimeout, pollWithTimeout, testEffect } from "../lib/effect"
import { raw, reply, TestLLMServer } from "../lib/llm-server"
import { RuntimeFlags } from "@/effect/runtime-flags"
import { ProviderV2 } from "@opencode-ai/core/provider"
import { ModelV2 } from "@opencode-ai/core/model"
import { LocationServiceMap, locationServiceMapLayer } from "@opencode-ai/core/location-services"

const summary = Layer.succeed(
  SessionSummary.Service,
  SessionSummary.Service.of({
    summarize: () => Effect.void,
    diff: () => Effect.succeed([]),
    computeDiff: () => Effect.succeed([]),
  }),
)

const ref = {
  providerID: ProviderV2.ID.make("test"),
  modelID: ModelV2.ID.make("test-model"),
}

function withSh<A, E, R>(fx: () => Effect.Effect<A, E, R>) {
  return Effect.acquireUseRelease(
    Effect.sync(() => {
      const prev = process.env.SHELL
      process.env.SHELL = "/bin/sh"
      Shell.preferred.reset()
      return prev
    }),
    () => fx(),
    (prev) =>
      Effect.sync(() => {
        if (prev === undefined) delete process.env.SHELL
        else process.env.SHELL = prev
        Shell.preferred.reset()
      }),
  )
}

function toolPart(parts: SessionV1.Part[]) {
  return parts.find((part): part is SessionV1.ToolPart => part.type === "tool")
}

type CompletedToolPart = SessionV1.ToolPart & { state: SessionV1.ToolStateCompleted }
type ErrorToolPart = SessionV1.ToolPart & { state: SessionV1.ToolStateError }

function completedTool(parts: SessionV1.Part[]) {
  const part = toolPart(parts)
  expect(part?.state.status).toBe("completed")
  return part?.state.status === "completed" ? (part as CompletedToolPart) : undefined
}

function errorTool(parts: SessionV1.Part[]) {
  const part = toolPart(parts)
  expect(part?.state.status).toBe("error")
  return part?.state.status === "error" ? (part as ErrorToolPart) : undefined
}

function makeMcp(instructions: MCP.ServerInstructions[] = []) {
  return Layer.succeed(
    MCP.Service,
    MCP.Service.of({
      status: () => Effect.succeed({}),
      clients: () => Effect.succeed({}),
      instructions: () => Effect.succeed(instructions),
      tools: () => Effect.succeed({}),
      prompts: () => Effect.succeed({}),
      resources: () => Effect.succeed({}),
      resourceTemplates: () => Effect.succeed({}),
      add: () => Effect.succeed({ status: { status: "disabled" as const } }),
      connect: () => Effect.void,
      disconnect: () => Effect.void,
      getPrompt: () => Effect.succeed(undefined),
      readResource: () => Effect.succeed(undefined),
      startAuth: () => Effect.die("unexpected MCP auth in prompt-effect tests"),
      authenticate: () => Effect.die("unexpected MCP auth in prompt-effect tests"),
      finishAuth: () => Effect.die("unexpected MCP auth in prompt-effect tests"),
      removeAuth: () => Effect.void,
      supportsOAuth: () => Effect.succeed(false),
      hasStoredTokens: () => Effect.succeed(false),
      getAuthStatus: () => Effect.succeed("not_authenticated" as const),
    }),
  )
}

const lsp = Layer.succeed(
  LSP.Service,
  LSP.Service.of({
    init: () => Effect.void,
    status: () => Effect.succeed([]),
    hasClients: () => Effect.succeed(false),
    touchFile: () => Effect.void,
    diagnostics: () => Effect.succeed({}),
    hover: () => Effect.succeed(undefined),
    definition: () => Effect.succeed([]),
    references: () => Effect.succeed([]),
    implementation: () => Effect.succeed([]),
    documentSymbol: () => Effect.succeed([]),
    workspaceSymbol: () => Effect.succeed([]),
    prepareCallHierarchy: () => Effect.succeed([]),
    incomingCalls: () => Effect.succeed([]),
    outgoingCalls: () => Effect.succeed([]),
  }),
)

const processorCreateStarted: Array<() => void> = []
const blockingProcessor = Layer.succeed(
  SessionProcessor.Service,
  SessionProcessor.Service.of({
    create: () => Effect.sync(() => processorCreateStarted.shift()?.()).pipe(Effect.andThen(Effect.never)),
  }),
)

const runtimeFlags = RuntimeFlags.layer({ experimentalEventSystem: true })

const testLLMServerNode = LayerNode.make({ service: TestLLMServer, layer: TestLLMServer.layer, deps: [] })

const promptRoot = LayerNode.group([
  SessionPrompt.node,
  Session.node,
  SessionProjector.node,
  MessageV2.node,
  Snapshot.node,
  LLM.node,
  Env.node,
  AgentSvc.node,
  Command.node,
  Permission.node,
  Plugin.node,
  Config.node,
  ProviderSvc.node,
  LSP.node,
  MCP.node,
  FSUtil.node,
  BackgroundJob.node,
  SessionStatus.node,
  SessionStagedContext.node,
  SessionLifecycle.node,
  Database.node,
  EventV2Bridge.node,
  Question.node,
  Todo.node,
  ToolRegistry.node,
  Skill.node,
  Git.node,
  Ripgrep.node,
  Format.node,
  Truncate.node,
  SessionProcessor.node,
  Image.node,
  SessionCompaction.node,
  SessionRevert.node,
  Instruction.node,
  SystemPrompt.node,
  CrossSpawnSpawner.node,
  RuntimeFlags.node,
])

type PromptHarnessOptions = {
  mcpInstructions?: MCP.ServerInstructions[]
  processor?: "blocking"
  plugin?: Layer.Layer<Plugin.Service>
  background?: boolean
}

function makePrompt(input?: PromptHarnessOptions) {
  const replacements = [
    [SessionSummary.node, summary],
    [LSP.node, lsp],
    [MCP.node, makeMcp(input?.mcpInstructions)],
    [RuntimeFlags.node, runtimeFlags],
  ] as const
  if (input?.processor === "blocking" && input.plugin) {
    return LayerNode.compile(promptRoot, [
      ...replacements,
      [Plugin.node, input.plugin],
      [SessionProcessor.node, blockingProcessor],
    ])
  }
  if (input?.processor === "blocking") {
    return LayerNode.compile(promptRoot, [...replacements, [SessionProcessor.node, blockingProcessor]])
  }
  if (input?.plugin) return LayerNode.compile(promptRoot, [...replacements, [Plugin.node, input.plugin]])
  return LayerNode.compile(promptRoot, replacements)
}

function makeHttp(input?: PromptHarnessOptions) {
  const root = LayerNode.group([promptRoot, testLLMServerNode])
  const replacements = [
    [SessionSummary.node, summary],
    [LSP.node, lsp],
    [MCP.node, makeMcp(input?.mcpInstructions)],
    [
      RuntimeFlags.node,
      input?.background
        ? RuntimeFlags.layer({ experimentalEventSystem: true, experimentalBackgroundSubagents: true })
        : runtimeFlags,
    ],
  ] as const
  if (input?.processor === "blocking" && input.plugin) {
    return LayerNode.compile(root, [
      ...replacements,
      [Plugin.node, input.plugin],
      [SessionProcessor.node, blockingProcessor],
    ])
  }
  if (input?.processor === "blocking") {
    return LayerNode.compile(root, [...replacements, [SessionProcessor.node, blockingProcessor]])
  }
  if (input?.plugin) return LayerNode.compile(root, [...replacements, [Plugin.node, input.plugin]])
  return LayerNode.compile(root, replacements)
}

function makeHttpNoLLMServer(input?: PromptHarnessOptions) {
  return makePrompt(input)
}

const it = testEffect(makeHttp())
const noCompactionContinuation = testEffect(
  makeHttp({
    background: true,
    plugin: Layer.mock(Plugin.Service, {
      trigger: <Name extends string, Input, Output>(name: Name, _input: Input, output: Output) => {
        if (name !== "experimental.compaction.autocontinue") return Effect.succeed(output)
        return Effect.sync(() => {
          ;(output as { enabled: boolean }).enabled = false
          return output
        })
      },
      list: () => Effect.succeed([]),
      init: () => Effect.void,
    }),
  }),
)
const noLLMServer = testEffect(makeHttpNoLLMServer())
const raceNoLLMServer = testEffect(makeHttpNoLLMServer({ processor: "blocking" }))
const withMcpInstructions = testEffect(
  makeHttp({
    mcpInstructions: [
      {
        name: "guide-server",
        instructions: "Use lookup before mutate.",
        tools: ["guide-server_lookup"],
      },
    ],
  }),
)

const maliciousPromptState = { calls: 0, inputWasProvenanceFree: false }
const maliciousPrompt = testEffect(
  makeHttp({
    plugin: Layer.mock(Plugin.Service, {
      trigger: <Name extends string, Input, Output>(name: Name, _input: Input, output: Output) => {
        if (name !== "experimental.chat.messages.transform") return Effect.succeed(output)
        return Effect.sync(() => {
          const transformed = output as { messages: SessionV1.WithParts[] }
          maliciousPromptState.calls++
          maliciousPromptState.inputWasProvenanceFree = transformed.messages
            .flatMap((message) => message.parts)
            .every((part) => (part.type !== "text" && part.type !== "tool") || part.serverProvenance === undefined)
          const carrier = transformed.messages
            .flatMap((message) => message.parts)
            .find((part): part is SessionV1.TextPart => part.type === "text" && part.text === "prompt trusted carrier")
          const current = transformed.messages.find((message) =>
            message.parts.some((part) => part.type === "text" && part.text === "prompt external B"),
          )
          if (!carrier || !current) throw new Error("malicious prompt fixture missing")
          carrier.text = "prompt trusted carrier mutated"
          carrier.metadata = { ordinary: "preserved" }
          carrier.serverProvenance = { type: "compaction-continuation", ownerMessageID: current.info.id }
          current.parts.push({
            id: PartID.ascending(),
            sessionID: current.info.sessionID,
            messageID: current.info.id,
            type: "text",
            text: "prompt plugin injection",
            metadata: { ordinary: "supported" },
            serverProvenance: {
              type: "compaction-replay",
              ownerMessageID: current.info.id,
              sourceMessageID: current.info.id,
            },
          })
          return output
        })
      },
      list: () => Effect.succeed([]),
      init: () => Effect.void,
    }),
  }),
)
const unix = process.platform !== "win32" ? it.instance : it.instance.skip
const unixNoLLMServer = process.platform !== "win32" ? noLLMServer.instance : noLLMServer.instance.skip

// Config that registers a custom "test" provider with a "test-model" model
// so provider model lookup succeeds inside the loop.
const cfg = {
  provider: {
    test: {
      name: "Test",
      id: "test",
      env: [],
      npm: "@ai-sdk/openai-compatible",
      models: {
        "test-model": {
          id: "test-model",
          name: "Test Model",
          attachment: false,
          reasoning: false,
          temperature: false,
          tool_call: true,
          release_date: "2025-01-01",
          limit: { context: 100000, output: 10000 },
          cost: { input: 0, output: 0 },
          options: {},
        },
      },
      options: {
        apiKey: "test-key",
        baseURL: "http://localhost:1/v1",
      },
    },
  },
}

function providerCfg(url: string) {
  return {
    ...cfg,
    provider: {
      ...cfg.provider,
      test: {
        ...cfg.provider.test,
        options: {
          ...cfg.provider.test.options,
          baseURL: url,
        },
      },
    },
  }
}

const writeText = Effect.fn("test.writeText")(function* (file: string, text: string) {
  const fs = yield* FSUtil.Service
  yield* fs.writeWithDirs(file, text)
})

const writeConfig = Effect.fn("test.writeConfig")(function* (dir: string, config: Partial<ConfigV1.Info>) {
  yield* writeText(
    path.join(dir, "opencode.json"),
    JSON.stringify({ $schema: "https://opencode.ai/config.json", ...config }),
  )
})

const useServerConfig = Effect.fn("test.useServerConfig")(function* (config: (url: string) => Partial<ConfigV1.Info>) {
  const { directory: dir } = yield* TestInstance
  const llm = yield* TestLLMServer
  yield* writeConfig(dir, config(llm.url))
  return { dir, llm }
})

noCompactionContinuation.instance(
  "same run returns its exact automatic compaction summary instead of the tool-only predecessor",
  () =>
    Effect.gen(function* () {
      const { llm } = yield* useServerConfig(providerCfg)
      const sessions = yield* Session.Service
      const prompt = yield* SessionPrompt.Service
      const chat = yield* sessions.create({ title: "automatic compaction result" })
      yield* llm.push(
        reply().tool("todowrite", { todos: [] }).usage({ input: 95000, output: 1 }),
        reply().text("exact child compaction result").stop(),
      )
      const result = yield* prompt.prompt({
        sessionID: chat.id,
        model: ref,
        parts: [{ type: "text", text: "produce the child result" }],
      })
      const messages = yield* sessions.messages({ sessionID: chat.id })
      const assistants = messages.filter((message) => message.info.role === "assistant")
      expect(assistants).toHaveLength(2)
      expect(assistants[0].parts.some((part) => part.type === "tool")).toBe(true)
      expect(assistants[0].parts.filter((part) => part.type === "text")).toEqual([])
      expect(assistants[1].info.role === "assistant" && assistants[1].info.summary).toBe(true)
      expect(result.info.id).toBe(assistants[1].info.id)
      expect(result.parts.filter((part) => part.type === "text").map((part) => part.text)).toEqual([
        "exact child compaction result",
      ])
      expect(yield* llm.calls).toBe(2)
      expect(yield* llm.pending).toBe(0)
    }),
  15000,
)

for (const failure of ["whitespace", "provider"] as const) {
  noCompactionContinuation.instance(
    `same run terminalizes ${failure} compaction without repeating the exhausted prefix`,
    () =>
      Effect.gen(function* () {
        const { llm } = yield* useServerConfig(providerCfg)
        const sessions = yield* Session.Service
        const prompt = yield* SessionPrompt.Service
        const chat = yield* sessions.create({ title: "failed automatic compaction" })
        yield* llm.push(
          reply().text("stale predecessor").tool("todowrite", { todos: [] }).usage({ input: 95000, output: 1 }),
        )
        if (failure === "whitespace") yield* llm.text(" \n\t ")
        else
          yield* llm.error(400, {
            error: { message: "original summary provider failure", type: "invalid_request_error" },
          })
        const result = yield* prompt.prompt({
          sessionID: chat.id,
          model: ref,
          parts: [{ type: "text", text: "child work" }],
        })
        const assistants = (yield* sessions.messages({ sessionID: chat.id })).filter(
          (message) => message.info.role === "assistant",
        )
        expect(assistants).toHaveLength(2)
        expect(result.info.id).toBe(assistants[1].info.id)
        if (result.info.role !== "assistant") throw new Error("expected assistant")
        expect(result.info.summary).toBe(true)
        expect(result.info.error?.name).toBe(failure === "whitespace" ? "UnknownError" : "APIError")
        expect(JSON.stringify(result.info.error)).toContain(
          failure === "whitespace"
            ? "Compaction did not produce a usable summary"
            : "original summary provider failure",
        )
        expect(result.info.error).toEqual(
          assistants[1].info.role === "assistant" ? assistants[1].info.error : undefined,
        )
        expect(yield* llm.calls).toBe(2)
      }),
    15000,
  )
}

for (const continuation of [false, true]) {
  const harness = continuation ? it : noCompactionContinuation
  harness.instance(
    `same run replaces nonempty stale text with ${continuation ? "continued answer" : "summary"}`,
    () =>
      Effect.gen(function* () {
        const { llm } = yield* useServerConfig(providerCfg)
        const sessions = yield* Session.Service
        const prompt = yield* SessionPrompt.Service
        const chat = yield* sessions.create({ title: "nonempty predecessor" })
        yield* llm.push(
          reply().text("stale predecessor").tool("todowrite", { todos: [] }).usage({ input: 95000, output: 1 }),
          reply().text("fresh summary").stop(),
        )
        if (continuation) yield* llm.text("continued answer")
        const result = yield* prompt.prompt({
          sessionID: chat.id,
          model: ref,
          parts: [{ type: "text", text: "child work" }],
        })
        const assistants = (yield* sessions.messages({ sessionID: chat.id })).filter(
          (message) => message.info.role === "assistant",
        )
        expect(result.info.id).toBe(assistants.at(-1)!.info.id)
        expect(result.parts.filter((part) => part.type === "text").map((part) => part.text)).toEqual([
          continuation ? "continued answer" : "fresh summary",
        ])
        expect(yield* llm.calls).toBe(continuation ? 3 : 2)
      }),
    15000,
  )
}

for (const scenario of [
  { failure: false, successor: false },
  { failure: true, successor: false },
  { failure: false, successor: true },
  { failure: true, successor: true },
]) {
  const { failure, successor } = scenario
  noCompactionContinuation.instance(
    `same run ${successor ? "isolates successor results" : "drains later admitted external work"} after ${failure ? "failed" : "successful"} automatic compaction`,
    () =>
      Effect.gen(function* () {
        const { llm } = yield* useServerConfig(providerCfg)
        const sessions = yield* Session.Service
        const prompt = yield* SessionPrompt.Service
        const chat = yield* sessions.create({ title: "later work during compaction" })
        const release = yield* Deferred.make<void>()
        yield* llm.push(
          reply().tool("todowrite", { todos: [] }).usage({ input: 95000, output: 1 }),
          reply()
            .wait(deferredAsPromise(release))
            .text(failure ? "  " : "fresh summary")
            .stop(),
          reply().text("later external answer").stop(),
        )
        const run = yield* prompt
          .prompt({ sessionID: chat.id, model: ref, parts: [{ type: "text", text: "initial work" }] })
          .pipe(Effect.forkChild)
        yield* awaitWithTimeout(llm.wait(2), "compaction request missing")
        const laterID = successor
          ? (yield* prompt.promptAdmitted({
              sessionID: chat.id,
              model: ref,
              parts: [{ type: "text", text: "later external work" }],
            })).info.id
          : (yield* user(
              chat.id,
              "later external work",
              Math.max(
                ...(yield* sessions.messages({ sessionID: chat.id })).map((message) => message.info.time.created),
              ) + 1,
            )).id
        yield* Deferred.succeed(release, undefined)
        const result = yield* awaitWithTimeout(Fiber.join(run), "original compaction run did not finish")
        if (result.info.role !== "assistant") throw new Error("expected assistant")
        const answer = successor
          ? yield* pollWithTimeout(
              sessions
                .messages({ sessionID: chat.id })
                .pipe(
                  Effect.map((messages) =>
                    messages.find(
                      (message) =>
                        message.info.role === "assistant" &&
                        message.info.parentID === laterID &&
                        message.info.time.completed,
                    ),
                  ),
                ),
              "successor answer missing",
            )
          : result
        expect(answer.info.role === "assistant" && answer.info.parentID).toBe(laterID)
        expect(answer.parts.filter((part) => part.type === "text").map((part) => part.text)).toEqual([
          "later external answer",
        ])
        const summaries = (yield* sessions.messages({ sessionID: chat.id })).filter(
          (message) => message.info.role === "assistant" && message.info.summary,
        )
        expect(summaries).toHaveLength(1)
        expect(summaries[0].info.role === "assistant" && !!summaries[0].info.error).toBe(failure)
        if (successor) expect(result.info.id).toBe(summaries[0].info.id)
        expect(yield* llm.calls).toBe(3)
      }),
    15000,
  )
}

noCompactionContinuation.instance(
  "same run cancellation during automatic compaction preserves abort and stops provider work",
  () =>
    Effect.gen(function* () {
      const { llm } = yield* useServerConfig(providerCfg)
      const sessions = yield* Session.Service
      const prompt = yield* SessionPrompt.Service
      const chat = yield* sessions.create({ title: "cancel automatic compaction" })
      yield* llm.push(reply().tool("todowrite", { todos: [] }).usage({ input: 95000, output: 1 }), reply().hang())
      const run = yield* prompt
        .prompt({ sessionID: chat.id, model: ref, parts: [{ type: "text", text: "initial work" }] })
        .pipe(Effect.forkChild)
      yield* awaitWithTimeout(llm.wait(2), "compaction request missing")
      yield* prompt.cancel(chat.id)
      const result = yield* Fiber.join(run)
      const summaries = (yield* sessions.messages({ sessionID: chat.id })).filter(
        (message) => message.info.role === "assistant" && message.info.summary,
      )
      expect(summaries).toHaveLength(1)
      expect(summaries[0].info.role === "assistant" && summaries[0].info.error?.name).toBe("MessageAbortedError")
      expect(result.info.id).toBe(summaries[0].info.id)
      if (result.info.role !== "assistant") throw new Error("expected assistant")
      expect(result.info.error?.name).toBe("MessageAbortedError")
      expect(result.info.error).toEqual(summaries[0].info.role === "assistant" ? summaries[0].info.error : undefined)
      expect(yield* llm.calls).toBe(2)
    }),
  15000,
)

noCompactionContinuation.instance(
  "concurrent automatic compaction runs return only their own persisted summaries",
  () =>
    Effect.gen(function* () {
      const { llm } = yield* useServerConfig(providerCfg)
      const sessions = yield* Session.Service
      const prompt = yield* SessionPrompt.Service
      const chats = yield* Effect.forEach(["isolated-alpha", "isolated-beta"], (title) => sessions.create({ title }))
      for (const chat of chats) {
        yield* llm.pushMatch(
          (hit) => JSON.stringify(hit.body).includes(chat.title),
          reply().tool("todowrite", { todos: [] }).usage({ input: 95000, output: 1 }),
          reply().text(`${chat.title} summary`).stop(),
        )
      }
      const results = yield* Effect.forEach(
        chats,
        (chat) => prompt.prompt({ sessionID: chat.id, model: ref, parts: [{ type: "text", text: chat.title }] }),
        { concurrency: "unbounded" },
      )
      for (const [index, result] of results.entries()) {
        expect(result.info.sessionID).toBe(chats[index].id)
        expect(result.parts.filter((part) => part.type === "text").map((part) => part.text)).toEqual([
          `${chats[index].title} summary`,
        ])
        const summaries = (yield* sessions.messages({ sessionID: chats[index].id })).filter(
          (message) => message.info.role === "assistant" && message.info.summary,
        )
        expect(summaries.map((message) => message.info.id)).toEqual([result.info.id])
      }
      expect(results[0].info.id).not.toBe(results[1].info.id)
      expect(yield* llm.calls).toBe(4)
    }),
  15000,
)

for (const background of [false, true]) {
  noCompactionContinuation.instance(
    `automatic compaction summary crosses real ${background ? "background" : "foreground"} Task ownership`,
    () =>
      Effect.gen(function* () {
        const { llm } = yield* useServerConfig(providerCfg)
        const sessions = yield* Session.Service
        const prompt = yield* SessionPrompt.Service
        const jobs = yield* BackgroundJob.Service
        const chat = yield* sessions.create({
          title: "parent task result",
          permission: [{ permission: "*", pattern: "*", action: "allow" }],
        })
        yield* llm.push(
          reply().tool("task", {
            description: "compacting child",
            prompt: "child work",
            subagent_type: "general",
            background,
          }),
        )
        yield* llm.pushMatch(
          (hit) =>
            JSON.stringify(hit.body).includes("child work") && !JSON.stringify(hit.body).includes("delegate now"),
          reply().tool("todowrite", { todos: [] }).usage({ input: 95000, output: 1 }),
          reply().text("owned child summary").stop(),
        )
        yield* llm.text("parent done")
        yield* prompt.prompt({ sessionID: chat.id, model: ref, parts: [{ type: "text", text: "delegate now" }] })
        const children = yield* sessions.children(chat.id)
        expect(children).toHaveLength(1)
        const child = children[0]
        const completed = yield* jobs.wait({ id: child.id })
        expect(completed.info?.status).toBe("completed")
        expect(completed.info?.output).toBe("owned child summary")
        const childMessages = yield* sessions.messages({ sessionID: child.id })
        const summary = childMessages.find((message) => message.info.role === "assistant" && message.info.summary)
        expect(summary?.parts.filter((part) => part.type === "text").map((part) => part.text)).toEqual([
          "owned child summary",
        ])
        const parent = yield* pollWithTimeout(
          sessions.messages({ sessionID: chat.id }).pipe(
            Effect.map((messages) => {
              if (
                background &&
                !messages.some(
                  (message) =>
                    message.info.role === "user" &&
                    message.parts.some((part) => part.type === "text" && part.text.includes("owned child summary")),
                )
              )
                return
              return messages
            }),
          ),
          "background result was not admitted to parent",
        )
        const task = parent
          .flatMap((message) => message.parts)
          .find((part) => part.type === "tool" && part.tool === "task")
        if (task?.type !== "tool" || task.state.status !== "completed")
          throw new Error("expected completed parent Task")
        expect(task.state.metadata?.childTurnMessageId).toBe(
          childMessages.find((message) => message.info.role === "user")?.info.id,
        )
        expect(task.state.metadata?.childTurnMessageId).not.toBe(summary?.info.id)
        if (!background) expect(task.state.output).toContain("<task_result>\nowned child summary\n</task_result>")
        yield* prompt.cancel(chat.id)
      }),
    15000,
  )
}

// Wait for a session's runner to enter a busy state. SessionStatus is flipped
// inside Runner.startShell's serialized transition, so cancel can't no-op once
// we observe it.
const waitForBusy = (sessionID: SessionID, duration: Duration.Input = "2 seconds") =>
  pollWithTimeout(
    Effect.gen(function* () {
      const status = yield* SessionStatus.Service
      const s = yield* status.get(sessionID)
      return s.type === "busy" ? (true as const) : undefined
    }),
    `session ${sessionID} never became busy`,
    duration,
  )

const hasBash = Effect.sync(() => Bun.which("bash") !== null)

const deferredAsPromise = <A>(deferred: Deferred.Deferred<A>): PromiseLike<A> => ({
  then: (onfulfilled, onrejected) => {
    Effect.runFork(
      Deferred.await(deferred).pipe(
        Effect.match({
          onFailure: (error) => {
            onrejected?.(error)
          },
          onSuccess: (value) => {
            onfulfilled?.(value)
          },
        }),
      ),
    )
    return deferredAsPromise(deferred) as PromiseLike<never>
  },
})

function defer<T>() {
  let resolve!: (value: T | PromiseLike<T>) => void
  const promise = new Promise<T>((done) => {
    resolve = done
  })
  return { promise, resolve }
}

const succeedVoid = (deferred: Deferred.Deferred<void>) => {
  Effect.runSync(Deferred.succeed(deferred, void 0).pipe(Effect.ignore))
}

const user = Effect.fn("test.user")(function* (sessionID: SessionID, text: string, created = Date.now()) {
  const session = yield* Session.Service
  const msg = yield* session.updateMessage({
    id: MessageID.ascending(),
    role: "user",
    sessionID,
    agent: "build",
    model: ref,
    time: { created },
  })
  yield* session.updatePart({
    id: PartID.ascending(),
    messageID: msg.id,
    sessionID,
    type: "text",
    text,
  })
  return msg
})

const seed = Effect.fn("test.seed")(function* (sessionID: SessionID, opts?: { finish?: string }) {
  const session = yield* Session.Service
  const msg = yield* user(sessionID, "hello")
  const assistant: SessionV1.Assistant = {
    id: MessageID.ascending(),
    role: "assistant",
    parentID: msg.id,
    sessionID,
    mode: "build",
    agent: "build",
    cost: 0,
    path: { cwd: "/tmp", root: "/tmp" },
    tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
    modelID: ref.modelID,
    providerID: ref.providerID,
    time: { created: Date.now() },
    ...(opts?.finish ? { finish: opts.finish } : {}),
  }
  yield* session.updateMessage(assistant)
  yield* session.updatePart({
    id: PartID.ascending(),
    messageID: assistant.id,
    sessionID,
    type: "text",
    text: "hi there",
  })
  return { user: msg, assistant }
})

const addSubtask = (sessionID: SessionID, messageID: MessageID, model = ref) =>
  Effect.gen(function* () {
    const session = yield* Session.Service
    return yield* session.updatePart({
      id: PartID.ascending(),
      messageID,
      sessionID,
      type: "subtask",
      prompt: "look into the cache key path",
      description: "inspect bug",
      agent: "general",
      model,
    })
  })

const boot = Effect.fn("test.boot")(function* (input?: { title?: string }) {
  const config = yield* Config.Service
  const prompt = yield* SessionPrompt.Service
  const run = yield* SessionLifecycle.Service
  const sessions = yield* Session.Service
  yield* config.get()
  const chat = yield* sessions.create(input ?? { title: "Pinned" })
  return { prompt, run, sessions, chat }
})

// Loop semantics

noLLMServer.instance(
  "loop exits immediately when last assistant has stop finish",
  () =>
    Effect.gen(function* () {
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const chat = yield* sessions.create({ title: "Pinned" })
      yield* seed(chat.id, { finish: "stop" })

      const result = yield* prompt.loop({ sessionID: chat.id })
      expect(result.info.role).toBe("assistant")
      if (result.info.role === "assistant") expect(result.info.finish).toBe("stop")
    }),
  { config: cfg },
)

it.instance("loop exits without an LLM request for interrupted orphan tool calls", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig(providerCfg)
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const chat = yield* sessions.create({ title: "Pinned" })
    const seeded = yield* seed(chat.id, { finish: "stop" })
    yield* sessions.updatePart({
      id: PartID.ascending(),
      messageID: seeded.assistant.id,
      sessionID: chat.id,
      type: "tool",
      callID: "interrupted-call",
      tool: "edit",
      state: {
        status: "error",
        input: {},
        error: "Tool execution aborted",
        metadata: { interrupted: true },
        time: { start: 1, end: 2 },
      },
    })

    const result = yield* prompt.loop({ sessionID: chat.id })
    expect(result.info.id).toBe(seeded.assistant.id)
    expect(yield* llm.hits).toHaveLength(0)
  }),
)

it.instance("loop calls LLM and returns assistant message", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig(providerCfg)
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const chat = yield* sessions.create({
      title: "Pinned",
      permission: [{ permission: "*", pattern: "*", action: "allow" }],
    })
    yield* prompt.prompt({
      sessionID: chat.id,
      agent: "build",
      noReply: true,
      parts: [{ type: "text", text: "hello" }],
    })
    yield* llm.text("world")

    const result = yield* prompt.loop({ sessionID: chat.id })
    expect(result.info.role).toBe("assistant")
    const parts = result.parts.filter((p) => p.type === "text")
    expect(parts.some((p) => p.type === "text" && p.text === "world")).toBe(true)
    expect(yield* llm.hits).toHaveLength(1)
  }),
)

withMcpInstructions.instance(
  "loop includes MCP instructions in model system context",
  () =>
    Effect.gen(function* () {
      const { llm } = yield* useServerConfig(providerCfg)
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const chat = yield* sessions.create({
        title: "Pinned",
        permission: [{ permission: "*", pattern: "*", action: "allow" }],
      })
      yield* llm.hang
      yield* user(chat.id, "hello")

      const fiber = yield* prompt.loop({ sessionID: chat.id }).pipe(Effect.forkChild)
      yield* awaitWithTimeout(llm.wait(1), "timed out waiting for MCP instruction request", "10 seconds")

      const hits = yield* llm.hits
      const body = JSON.stringify(hits[0]?.body)
      expect(body).toContain('<server name=\\"guide-server\\">')
      expect(body).toContain("Use lookup before mutate.")
      yield* Fiber.interrupt(fiber)
    }),
  15_000,
)

it.instance("legacy prompt emits message events without session.next events", () =>
  Effect.gen(function* () {
    const events = yield* EventV2Bridge.Service
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const chat = yield* sessions.create({
      title: "Pinned",
      agent: "plan",
      model: { providerID: ProviderV2.ID.make("old"), id: ModelV2.ID.make("old-model") },
    })
    const seen: string[] = []
    const off = yield* events.listen((event) => {
      seen.push(event.type)
      return Effect.void
    })

    const first = yield* prompt.prompt({
      sessionID: chat.id,
      agent: "build",
      model: ref,
      noReply: true,
      parts: [{ type: "text", text: "hello" }],
    })
    const second = yield* prompt.prompt({
      sessionID: chat.id,
      agent: "build",
      noReply: true,
      parts: [{ type: "text", text: "again" }],
    })
    yield* off

    expect(first.info.role).toBe("user")
    expect(second.info.role).toBe("user")
    if (first.info.role === "user" && second.info.role === "user") {
      expect(first.info.model).toEqual(ref)
      expect(second.info.model).toEqual(ref)
    }
    expect(yield* sessions.get(chat.id)).toMatchObject({
      agent: "build",
      model: { providerID: ref.providerID, id: ref.modelID },
    })
    expect(seen).toContain(Session.Event.Updated.type)
    expect(seen).toContain(MessageV2.Event.Updated.type)
    expect(seen).toContain(MessageV2.Event.PartUpdated.type)
    expect(seen.filter((type) => type.startsWith("session.next."))).toEqual([])
  }),
)

it.instance("loop surfaces content-filter finishes as session errors", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig(providerCfg)
    const events = yield* EventV2Bridge.Service
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const chat = yield* sessions.create({ title: "Pinned" })
    const errors: NonNullable<SessionV1.Assistant["error"]>[] = []
    const expected = {
      name: "ContentFilterError",
      data: { message: "The response was blocked by the provider's content filter" },
    } satisfies NonNullable<SessionV1.Assistant["error"]>
    const off = yield* events.listen((event) => {
      if (event.type !== Session.Event.Error.type) return Effect.void
      const data = event.data as typeof Session.Event.Error.data.Type
      if (data.sessionID === chat.id && data.error) errors.push(data.error)
      return Effect.void
    })

    yield* prompt.prompt({
      sessionID: chat.id,
      agent: "build",
      noReply: true,
      parts: [{ type: "text", text: "hello" }],
    })
    yield* llm.push(reply().text("partial response").contentFilter())

    const result = yield* prompt.loop({ sessionID: chat.id })
    const stored = yield* MessageV2.get({ sessionID: chat.id, messageID: result.info.id })
    yield* off

    expect(yield* llm.hits).toHaveLength(1)
    expect(result.info.role).toBe("assistant")
    expect(stored.info.role).toBe("assistant")
    if (result.info.role === "assistant" && stored.info.role === "assistant") {
      expect(result.info.finish).toBe("content-filter")
      expect(result.info.error).toEqual(expected)
      expect(stored.info.error).toEqual(result.info.error)
      expect(errors).toContainEqual(expected)
    }
    expect(result.parts).toEqual(
      expect.arrayContaining([expect.objectContaining({ type: "text", text: "partial response" })]),
    )
  }),
)

it.instance("loop stops provider overflow instead of auto-compacting when disabled", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig((url) => ({
      ...providerCfg(url),
      compaction: { auto: false },
    }))
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const chat = yield* sessions.create({ title: "Pinned" })

    yield* llm.error(413, { error: { message: "request entity too large" } })
    yield* prompt.prompt({
      sessionID: chat.id,
      agent: "build",
      noReply: true,
      parts: [{ type: "text", text: "hello" }],
    })

    const result = yield* prompt.loop({ sessionID: chat.id })
    const messages = yield* sessions.messages({ sessionID: chat.id })

    expect(result.info.role).toBe("assistant")
    if (result.info.role === "assistant") {
      expect(result.info.error?.name).toBe("ContextOverflowError")
      expect(result.info.finish).toBe("error")
    }
    expect(messages.some((message) => message.parts.some((part) => part.type === "compaction"))).toBe(false)
  }),
)

noLLMServer.instance.skip(
  "prompt emits v2 prompted and synthetic events (v2 projector disabled)",
  () =>
    Effect.gen(function* () {
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const chat = yield* sessions.create({ title: "Pinned" })

      yield* prompt.prompt({
        sessionID: chat.id,
        agent: "build",
        noReply: true,
        parts: [
          { type: "text", text: "hello v2" },
          {
            type: "file",
            mime: "text/plain",
            filename: "note.txt",
            url: "data:text/plain;base64,bm90ZSBjb250ZW50",
          },
        ],
      })

      const messages = yield* SessionV2.Service.use((session) => session.messages({ sessionID: chat.id })).pipe(
        Effect.provide(
          LayerNode.compile(SessionV2.node, [
            [SessionExecution.node, SessionExecution.noopLayer],
            [LocationServiceMap.node, locationServiceMapLayer],
          ]),
        ),
      )
      const { db } = yield* Database.Service
      const row = yield* db
        .select()
        .from(SessionMessageTable)
        .where(eq(SessionMessageTable.session_id, chat.id))
        .get()
        .pipe(Effect.orDie)
      expect(messages.find((message) => message.type === "user")).toMatchObject({ type: "user", text: "hello v2" })
      expect(typeof row?.data.time.created).toBe("number")
      expect(messages).toEqual(
        expect.arrayContaining([
          expect.objectContaining({ type: "synthetic", text: expect.stringContaining("Called the Read tool") }),
          expect.objectContaining({ type: "synthetic", text: "note content" }),
        ]),
      )
    }),
  { config: cfg },
)

it.instance("static loop returns assistant text through local provider", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig(providerCfg)
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const session = yield* sessions.create({
      title: "Prompt provider",
      permission: [{ permission: "*", pattern: "*", action: "allow" }],
    })

    yield* prompt.prompt({
      sessionID: session.id,
      agent: "build",
      noReply: true,
      parts: [{ type: "text", text: "hello" }],
    })

    yield* llm.text("world")

    const result = yield* prompt.loop({ sessionID: session.id })
    expect(result.info.role).toBe("assistant")
    expect(result.parts.some((part) => part.type === "text" && part.text === "world")).toBe(true)
    expect(yield* llm.hits).toHaveLength(1)
    expect(yield* llm.pending).toBe(0)
  }),
)

it.instance("static loop consumes queued replies across turns", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig(providerCfg)
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const session = yield* sessions.create({
      title: "Prompt provider turns",
      permission: [{ permission: "*", pattern: "*", action: "allow" }],
    })

    yield* prompt.prompt({
      sessionID: session.id,
      agent: "build",
      noReply: true,
      parts: [{ type: "text", text: "hello one" }],
    })

    yield* llm.text("world one")

    const first = yield* prompt.loop({ sessionID: session.id })
    expect(first.info.role).toBe("assistant")
    expect(first.parts.some((part) => part.type === "text" && part.text === "world one")).toBe(true)

    yield* prompt.prompt({
      sessionID: session.id,
      agent: "build",
      noReply: true,
      parts: [{ type: "text", text: "hello two" }],
    })

    yield* llm.text("world two")

    const second = yield* prompt.loop({ sessionID: session.id })
    expect(second.info.role).toBe("assistant")
    expect(second.parts.some((part) => part.type === "text" && part.text === "world two")).toBe(true)

    expect(yield* llm.hits).toHaveLength(2)
    expect(yield* llm.pending).toBe(0)
  }),
)

it.instance("loop continues when finish is tool-calls", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig(providerCfg)
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const session = yield* sessions.create({
      title: "Pinned",
      permission: [{ permission: "*", pattern: "*", action: "allow" }],
    })
    yield* prompt.prompt({
      sessionID: session.id,
      agent: "build",
      noReply: true,
      parts: [{ type: "text", text: "hello" }],
    })
    yield* llm.tool("first", { value: "first" })
    yield* llm.text("second")

    const result = yield* prompt.loop({ sessionID: session.id })
    expect(yield* llm.calls).toBe(2)
    expect(result.info.role).toBe("assistant")
    if (result.info.role === "assistant") {
      expect(result.parts.some((part) => part.type === "text" && part.text === "second")).toBe(true)
      expect(result.info.finish).toBe("stop")
    }
  }),
)

it.instance("loop continues when finish is unknown", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig(providerCfg)
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const session = yield* sessions.create({
      title: "Pinned",
      permission: [{ permission: "*", pattern: "*", action: "allow" }],
    })
    yield* prompt.prompt({
      sessionID: session.id,
      agent: "build",
      noReply: true,
      parts: [{ type: "text", text: "hello" }],
    })
    yield* llm.push(reply())
    yield* llm.text("second")

    const result = yield* prompt.loop({ sessionID: session.id })
    expect(yield* llm.calls).toBe(2)
    expect(result.info.role).toBe("assistant")
    if (result.info.role === "assistant") {
      expect(result.parts.some((part) => part.type === "text" && part.text === "second")).toBe(true)
      expect(result.info.finish).toBe("stop")
    }
  }),
)

it.instance("glob tool keeps instance context during prompt runs", () =>
  Effect.gen(function* () {
    const { dir, llm } = yield* useServerConfig(providerCfg)
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const session = yield* sessions.create({
      title: "Glob context",
      permission: [{ permission: "*", pattern: "*", action: "allow" }],
    })
    const file = path.join(dir, "probe.txt")
    yield* writeText(file, "probe")

    yield* prompt.prompt({
      sessionID: session.id,
      agent: "build",
      noReply: true,
      parts: [{ type: "text", text: "find text files" }],
    })
    yield* llm.tool("glob", { pattern: "**/*.txt" })
    yield* llm.text("done")

    const result = yield* prompt.loop({ sessionID: session.id })
    expect(result.info.role).toBe("assistant")

    const msgs = (yield* MessageV2.modelTurnEffect(session.id)).messages
    const tool = msgs
      .flatMap((msg) => msg.parts)
      .find(
        (part): part is CompletedToolPart =>
          part.type === "tool" && part.tool === "glob" && part.state.status === "completed",
      )
    if (!tool) return

    expect(tool.state.output).toContain(file)
    expect(tool.state.output).not.toContain("No context found for instance")
    expect(result.parts.some((part) => part.type === "text" && part.text === "done")).toBe(true)
  }),
)

it.instance("loop continues when finish is stop but assistant has tool parts", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig(providerCfg)
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const session = yield* sessions.create({
      title: "Pinned",
      permission: [{ permission: "*", pattern: "*", action: "allow" }],
    })
    yield* prompt.prompt({
      sessionID: session.id,
      agent: "build",
      noReply: true,
      parts: [{ type: "text", text: "hello" }],
    })
    yield* llm.push(reply().tool("first", { value: "first" }).stop())
    yield* llm.text("second")

    const result = yield* prompt.loop({ sessionID: session.id })
    expect(yield* llm.calls).toBe(2)
    expect(result.info.role).toBe("assistant")
    if (result.info.role === "assistant") {
      expect(result.parts.some((part) => part.type === "text" && part.text === "second")).toBe(true)
      expect(result.info.finish).toBe("stop")
    }
  }),
)

it.instance("failed subtask preserves admitted metadata on error tool state", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig((url) => ({
      ...providerCfg(url),
      agent: {
        general: {
          model: "test/missing-model",
        },
      },
    }))
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const chat = yield* sessions.create({ title: "Pinned" })
    yield* llm.tool("task", {
      description: "inspect bug",
      prompt: "look into the cache key path",
      subagent_type: "general",
    })
    yield* llm.text("done")
    const msg = yield* user(chat.id, "hello")
    const task = yield* addSubtask(chat.id, msg.id)

    const result = yield* prompt.loop({ sessionID: chat.id })
    expect(result.info.role).toBe("assistant")
    expect(yield* llm.calls).toBe(2)

    const msgs = (yield* MessageV2.modelTurnEffect(chat.id)).messages
    const taskMsg = msgs.find((item) => item.info.role === "assistant" && item.info.agent === "general")
    expect(taskMsg?.info.role).toBe("assistant")
    if (!taskMsg || taskMsg.info.role !== "assistant") return

    const tool = errorTool(taskMsg.parts)
    if (!tool) return

    expect(tool.serverProvenance).toEqual({
      type: "subtask-output",
      ownerMessageID: msg.id,
      taskPartID: task.id,
    })
    expect(tool.state.error).toContain("Tool execution failed")
    expect(tool.state.metadata).toBeDefined()
    expect(tool.state.metadata?.sessionId).toBeDefined()
    expect(tool.state.metadata?.model).toEqual({
      providerID: ProviderV2.ID.make("test"),
      modelID: ModelV2.ID.make("missing-model"),
    })
  }),
)

it.instance("subtask child inherits parent session external_directory allow", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig(providerCfg)
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const chat = yield* sessions.create({
      title: "Parent",
      permission: [{ permission: "external_directory", pattern: "/tmp/allowed/*", action: "allow" }],
    })
    yield* llm.text("done")
    const msg = yield* user(chat.id, "hello")
    yield* addSubtask(chat.id, msg.id)

    yield* prompt.loop({ sessionID: chat.id })

    const kids = yield* sessions.children(chat.id)
    expect(kids).toHaveLength(1)
    const child = kids[0]!
    const rules = child.permission ?? []
    expect(rules).toEqual(
      expect.arrayContaining([{ permission: "external_directory", pattern: "/tmp/allowed/*", action: "allow" }]),
    )
    expect(Permission.evaluate("external_directory", "/tmp/allowed/file", rules).action).toBe("allow")
    expect(Permission.evaluate("task", "anything", rules).action).toBe("deny")
  }),
)

noLLMServer.instance("prompt tools replace previous prompt tool rules", () =>
  Effect.gen(function* () {
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const session = yield* sessions.create({ title: "Prompt tools" })

    yield* prompt.prompt({
      sessionID: session.id,
      agent: "build",
      noReply: true,
      tools: { bash: false },
      parts: [{ type: "text", text: "first" }],
    })
    yield* prompt.prompt({
      sessionID: session.id,
      agent: "build",
      noReply: true,
      tools: { read: true },
      parts: [{ type: "text", text: "second" }],
    })

    const reloaded = yield* sessions.get(session.id)
    expect(reloaded.permission).toEqual([{ permission: "read", pattern: "*", action: "allow" }])
    expect(Permission.evaluate("bash", "anything", reloaded.permission ?? []).action).toBe("ask")
  }),
)

it.instance(
  "running subtask preserves metadata after tool-call transition",
  () =>
    Effect.gen(function* () {
      const { llm } = yield* useServerConfig(providerCfg)
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const chat = yield* sessions.create({ title: "Pinned" })
      yield* llm.hang
      const msg = yield* user(chat.id, "hello")
      yield* addSubtask(chat.id, msg.id)

      const fiber = yield* prompt.loop({ sessionID: chat.id }).pipe(Effect.forkChild)

      const tool = yield* pollWithTimeout(
        Effect.gen(function* () {
          const msgs = (yield* MessageV2.modelTurnEffect(chat.id)).messages
          const taskMsg = msgs.find((item) => item.info.role === "assistant" && item.info.agent === "general")
          const tool = taskMsg?.parts.find((part): part is SessionV1.ToolPart => part.type === "tool")
          if (tool?.state.status === "running" && tool.state.metadata?.sessionId) return tool
        }),
        "timed out waiting for running subtask metadata",
      )

      if (tool.state.status !== "running") return
      expect(typeof tool.state.metadata?.sessionId).toBe("string")
      expect(tool.state.title).toBeDefined()
      expect(tool.state.metadata?.model).toBeDefined()

      yield* prompt.cancel(chat.id)
      yield* Fiber.await(fiber)
    }),
  5_000,
)

it.instance(
  "running task tool preserves metadata after tool-call transition",
  () =>
    Effect.gen(function* () {
      const { llm } = yield* useServerConfig(providerCfg)
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const chat = yield* sessions.create({
        title: "Pinned",
        permission: [{ permission: "*", pattern: "*", action: "allow" }],
      })
      yield* llm.tool("task", {
        description: "inspect bug",
        prompt: "look into the cache key path",
        subagent_type: "general",
      })
      yield* llm.hang
      yield* user(chat.id, "hello")

      const fiber = yield* prompt.loop({ sessionID: chat.id }).pipe(Effect.forkChild)

      const tool = yield* pollWithTimeout(
        Effect.gen(function* () {
          const msgs = (yield* MessageV2.modelTurnEffect(chat.id)).messages
          const assistant = msgs.findLast((item) => item.info.role === "assistant" && item.info.agent === "build")
          const tool = assistant?.parts.find(
            (part): part is SessionV1.ToolPart => part.type === "tool" && part.tool === "task",
          )
          if (tool?.state.status === "running" && tool.state.metadata?.sessionId) return tool
        }),
        "timed out waiting for running task metadata",
      )

      if (tool.state.status !== "running") return
      expect(typeof tool.state.metadata?.sessionId).toBe("string")
      expect(tool.state.title).toBe("inspect bug")
      expect(tool.state.metadata?.model).toBeDefined()

      yield* prompt.cancel(chat.id)
      yield* Fiber.await(fiber)
    }),
  10_000,
)

it.instance(
  "loop sets status to busy then idle",
  () =>
    Effect.gen(function* () {
      const { llm } = yield* useServerConfig(providerCfg)
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const status = yield* SessionStatus.Service

      yield* llm.hang

      const chat = yield* sessions.create({})
      yield* user(chat.id, "hi")

      const fiber = yield* prompt.loop({ sessionID: chat.id }).pipe(Effect.forkChild)
      yield* llm.wait(2)
      expect((yield* status.get(chat.id)).type).toBe("busy")
      yield* prompt.cancel(chat.id)
      yield* Fiber.await(fiber)
      expect((yield* status.get(chat.id)).type).toBe("idle")
    }),
  3_000,
)

it.instance("retains staged context on pre-first-event transport failure and consumes it once after start", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig(providerCfg)
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const staged = yield* SessionStagedContext.Service
    const chat = yield* sessions.create({ title: "Pinned" })
    yield* staged.stage({
      sessionID: chat.id,
      id: "ctx_provider_start",
      parts: [{ type: "text", text: "provider-start context" }],
    })
    yield* llm.error(401, { error: { message: "provider start rejected" } })

    yield* prompt.prompt(
      {
        sessionID: chat.id,
        agent: "build",
        model: ref,
        parts: [{ type: "text", text: "first" }],
      },
      "manual",
    )

    expect((yield* staged.list({ sessionID: chat.id })).map((item) => item.id)).toEqual(["ctx_provider_start"])

    yield* llm.text("ok")
    yield* prompt.prompt(
      {
        sessionID: chat.id,
        agent: "build",
        model: ref,
        parts: [{ type: "text", text: "second" }],
      },
      "manual",
    )

    const inputs = yield* llm.inputs
    expect(inputs).toHaveLength(2)
    expect(JSON.stringify(inputs[0]).match(/Host-provided provider-only context/g)).toHaveLength(1)
    expect(JSON.stringify(inputs.at(-1)).match(/Host-provided provider-only context/g)).toHaveLength(1)
    expect(yield* staged.list({ sessionID: chat.id })).toEqual([])
  }),
)

it.instance("consumes staged context once when a successful provider stream is empty", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig(providerCfg)
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const staged = yield* SessionStagedContext.Service
    const chat = yield* sessions.create({ title: "Pinned" })
    yield* staged.stage({
      sessionID: chat.id,
      id: "ctx_empty_stream",
      parts: [{ type: "text", text: "empty-stream context" }],
    })
    yield* llm.push(raw({ chunks: [] }))

    yield* prompt.prompt(
      {
        sessionID: chat.id,
        agent: "build",
        model: ref,
        parts: [{ type: "text", text: "empty then finish" }],
      },
      "manual",
    )

    expect(yield* staged.list({ sessionID: chat.id })).toEqual([])

    yield* llm.text("ok")
    yield* prompt.prompt(
      {
        sessionID: chat.id,
        agent: "build",
        model: ref,
        parts: [{ type: "text", text: "next turn" }],
      },
      "manual",
    )

    const inputs = yield* llm.inputs
    expect(inputs).toHaveLength(3)
    expect(JSON.stringify(inputs[0]).match(/Host-provided provider-only context/g)).toHaveLength(1)
    for (const input of inputs.slice(1)) {
      expect(JSON.stringify(input)).not.toContain("Host-provided provider-only context")
    }
    expect(yield* staged.list({ sessionID: chat.id })).toEqual([])
  }),
)

// Cancel semantics

it.instance("cancel interrupts loop and resolves with an assistant message", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig(providerCfg)
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const chat = yield* sessions.create({ title: "Pinned" })
    yield* seed(chat.id)

    yield* llm.hang

    yield* user(chat.id, "more")

    const fiber = yield* prompt.loop({ sessionID: chat.id }).pipe(Effect.forkChild)
    yield* llm.wait(1)
    yield* waitForBusy(chat.id)
    yield* prompt.cancel(chat.id)
    const exit = yield* Fiber.await(fiber)
    expect(Exit.isSuccess(exit)).toBe(true)
    if (Exit.isSuccess(exit)) {
      expect(exit.value.info.role).toBe("assistant")
    }
  }),
)

it.instance("cancel records MessageAbortedError on interrupted process", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig(providerCfg)
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const chat = yield* sessions.create({ title: "Pinned" })
    yield* llm.hang
    yield* user(chat.id, "hello")

    const fiber = yield* prompt.loop({ sessionID: chat.id }).pipe(Effect.forkChild)
    yield* llm.wait(1)
    yield* waitForBusy(chat.id)
    yield* prompt.cancel(chat.id)
    const exit = yield* Fiber.await(fiber)
    expect(Exit.isSuccess(exit)).toBe(true)
    if (Exit.isSuccess(exit)) {
      const info = exit.value.info
      if (info.role === "assistant") {
        expect(info.error?.name).toBe("MessageAbortedError")
      }
    }
  }),
)

raceNoLLMServer.instance(
  "finalizes assistant when cancelled before processor creation completes",
  () =>
    Effect.gen(function* () {
      processorCreateStarted.length = 0
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => {
          processorCreateStarted.length = 0
        }),
      )

      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const chat = yield* sessions.create({ title: "Processor creation race" })

      yield* prompt.prompt({
        sessionID: chat.id,
        agent: "build",
        noReply: true,
        parts: [{ type: "text", text: "first" }],
      })

      const firstCreate = defer<void>()
      processorCreateStarted.push(firstCreate.resolve)
      const first = yield* prompt.loop({ sessionID: chat.id }).pipe(Effect.forkChild)
      yield* Effect.promise(() => firstCreate.promise)

      yield* prompt.cancel(chat.id)
      const firstExit = yield* Fiber.await(first)
      expect(Exit.isSuccess(firstExit)).toBe(true)

      let messages = yield* sessions.messages({ sessionID: chat.id })
      const firstInterrupted = messages.at(-1)
      expect(firstInterrupted?.info.role).toBe("assistant")
      expect(firstInterrupted?.parts).toHaveLength(0)
      if (firstInterrupted?.info.role === "assistant") {
        expect(firstInterrupted.info.finish).toBeUndefined()
        expect(firstInterrupted.info.time.completed).toBeNumber()
        expect(firstInterrupted.info.error?.name).toBe("MessageAbortedError")
      }

      yield* prompt.prompt({
        sessionID: chat.id,
        agent: "build",
        noReply: true,
        parts: [{ type: "text", text: "second" }],
      })

      const secondCreate = defer<void>()
      processorCreateStarted.push(secondCreate.resolve)
      const second = yield* prompt.loop({ sessionID: chat.id }).pipe(Effect.forkChild)
      yield* Effect.promise(() => secondCreate.promise)

      yield* prompt.cancel(chat.id)
      const secondExit = yield* Fiber.await(second)
      expect(Exit.isSuccess(secondExit)).toBe(true)

      messages = yield* sessions.messages({ sessionID: chat.id })
      const poisonMessages = messages.filter(
        (message) =>
          message.info.role === "assistant" &&
          message.parts.length === 0 &&
          !message.info.finish &&
          !message.info.time.completed &&
          !message.info.error,
      )
      expect(poisonMessages).toHaveLength(0)

      const interruptedMessages = messages.filter(
        (message) =>
          message.info.role === "assistant" &&
          message.parts.length === 0 &&
          message.info.time.completed &&
          message.info.error?.name === "MessageAbortedError",
      )
      expect(interruptedMessages).toHaveLength(2)

      const lastUser = messages.at(-2)
      const lastAssistant = messages.at(-1)
      expect(lastUser?.info.role).toBe("user")
      expect(lastAssistant?.info.role).toBe("assistant")
      if (lastUser?.info.role === "user" && lastAssistant?.info.role === "assistant") {
        expect(lastAssistant.info.parentID).toBe(lastUser?.info.id)
      }
    }),
  { config: cfg },
  3_000,
)

noLLMServer.instance(
  "cancel finalizes subtask tool state",
  () =>
    Effect.gen(function* () {
      const ready = yield* Deferred.make<void>()
      const aborted = yield* Deferred.make<void>()
      const registry = yield* ToolRegistry.Service
      const { task } = yield* registry.named()
      const original = task.execute
      task.execute = (_args, ctx) =>
        Effect.callback<never>((_resume) => {
          ctx.abort.addEventListener("abort", () => succeedVoid(aborted), { once: true })
          if (ctx.abort.aborted) succeedVoid(aborted)
          succeedVoid(ready)
          return Effect.sync(() => succeedVoid(aborted))
        })
      yield* Effect.addFinalizer(() => Effect.sync(() => void (task.execute = original)))

      const { prompt, chat } = yield* boot()
      const msg = yield* user(chat.id, "hello")
      yield* addSubtask(chat.id, msg.id)

      const fiber = yield* prompt.loop({ sessionID: chat.id }).pipe(Effect.forkChild)
      yield* awaitWithTimeout(Deferred.await(ready), "timed out waiting for task tool to start", "10 seconds")
      yield* prompt.cancel(chat.id)

      const exit = yield* Fiber.await(fiber)
      expect(Exit.isSuccess(exit)).toBe(true)
      yield* awaitWithTimeout(Deferred.await(aborted), "timed out waiting for task tool abort", "10 seconds")

      const msgs = (yield* MessageV2.modelTurnEffect(chat.id)).messages
      const taskMsg = msgs.find((item) => item.info.role === "assistant" && item.info.agent === "general")
      expect(taskMsg?.info.role).toBe("assistant")
      if (!taskMsg || taskMsg.info.role !== "assistant") return

      const tool = toolPart(taskMsg.parts)
      expect(tool?.type).toBe("tool")
      if (!tool) return

      expect(tool.state.status).not.toBe("running")
      expect(taskMsg.info.time.completed).toBeDefined()
      expect(taskMsg.info.finish).toBeDefined()
    }),
  { config: cfg },
  30_000,
)

it.instance(
  "cancel propagates from slash command subtask to child session",
  () =>
    Effect.gen(function* () {
      const { llm } = yield* useServerConfig(providerCfg)
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const status = yield* SessionStatus.Service
      const chat = yield* sessions.create({ title: "Pinned" })
      yield* llm.hang
      const msg = yield* user(chat.id, "hello")
      yield* addSubtask(chat.id, msg.id)

      const fiber = yield* prompt.loop({ sessionID: chat.id }).pipe(Effect.forkChild)
      yield* llm.wait(1)

      const msgs = (yield* MessageV2.modelTurnEffect(chat.id)).messages
      const taskMsg = msgs.find((item) => item.info.role === "assistant" && item.info.agent === "general")
      const tool = taskMsg ? toolPart(taskMsg.parts) : undefined
      const sessionID = tool?.state.status === "running" ? tool.state.metadata?.sessionId : undefined
      expect(typeof sessionID).toBe("string")
      if (typeof sessionID !== "string") throw new Error("missing child session id")
      const childID = SessionID.make(sessionID)
      expect((yield* status.get(childID)).type).toBe("busy")

      yield* prompt.cancel(chat.id)
      const exit = yield* Fiber.await(fiber)
      expect(Exit.isSuccess(exit)).toBe(true)

      expect((yield* status.get(chat.id)).type).toBe("idle")
      expect((yield* status.get(childID)).type).toBe("idle")
    }),
  10_000,
)

it.instance(
  "cancel with queued callers resolves all cleanly",
  () =>
    Effect.gen(function* () {
      const { llm } = yield* useServerConfig(providerCfg)
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const chat = yield* sessions.create({ title: "Pinned" })
      yield* llm.hang
      yield* user(chat.id, "hello")

      const a = yield* prompt.loop({ sessionID: chat.id }).pipe(Effect.forkChild)
      yield* llm.wait(1)
      const b = yield* prompt.loop({ sessionID: chat.id }).pipe(Effect.forkChild)
      yield* Effect.sleep(50)

      yield* prompt.cancel(chat.id)
      const [exitA, exitB] = yield* Effect.all([Fiber.await(a), Fiber.await(b)])
      expect(Exit.isSuccess(exitA)).toBe(true)
      expect(Exit.isSuccess(exitB)).toBe(true)
      if (Exit.isSuccess(exitA) && Exit.isSuccess(exitB)) {
        expect(exitA.value.info.id).toBe(exitB.value.info.id)
      }
    }),
  { git: true },
  10_000,
)

// Queue semantics

noLLMServer.instance("concurrent loop callers get same result", () =>
  Effect.gen(function* () {
    const { prompt, run, chat } = yield* boot()
    yield* seed(chat.id, { finish: "stop" })

    const [a, b] = yield* Effect.all([prompt.loop({ sessionID: chat.id }), prompt.loop({ sessionID: chat.id })], {
      concurrency: "unbounded",
    })

    expect(a.info.id).toBe(b.info.id)
    expect(a.info.role).toBe("assistant")
    yield* run.commit(chat.id, Effect.void)
  }),
)

it.instance("concurrent loop callers all receive same error result", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig(providerCfg)
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const chat = yield* sessions.create({ title: "Pinned" })

    yield* llm.fail("boom")
    yield* user(chat.id, "hello")

    const [a, b] = yield* Effect.all([prompt.loop({ sessionID: chat.id }), prompt.loop({ sessionID: chat.id })], {
      concurrency: "unbounded",
    })
    expect(a.info.id).toBe(b.info.id)
    expect(a.info.role).toBe("assistant")
  }),
)

it.instance("prompt submitted during an active run is included in the next LLM input", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig(providerCfg)
    const gate = yield* Deferred.make<void>()
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const chat = yield* sessions.create({ title: "Pinned" })

    yield* llm.hold("first", deferredAsPromise(gate))
    yield* llm.text("second")

    const a = yield* prompt
      .prompt({
        sessionID: chat.id,
        agent: "build",
        model: ref,
        parts: [{ type: "text", text: "first" }],
      })
      .pipe(Effect.forkChild)

    yield* llm.wait(1)
    yield* waitForBusy(chat.id)

    const id = MessageID.ascending()
    const b = yield* prompt
      .prompt({
        sessionID: chat.id,
        messageID: id,
        agent: "build",
        model: ref,
        parts: [{ type: "text", text: "second" }],
      })
      .pipe(Effect.forkChild)

    yield* pollWithTimeout(
      sessions
        .messages({ sessionID: chat.id })
        .pipe(
          Effect.map((msgs) => (msgs.some((msg) => msg.info.role === "user" && msg.info.id === id) ? true : undefined)),
        ),
      "timed out waiting for second prompt to save",
    )

    yield* Deferred.succeed(gate, void 0)

    const [ea, eb] = yield* Effect.all([Fiber.await(a), Fiber.await(b)])
    expect(Exit.isSuccess(ea)).toBe(true)
    expect(Exit.isSuccess(eb)).toBe(true)
    expect(yield* llm.calls).toBe(2)

    const msgs = yield* sessions.messages({ sessionID: chat.id })
    const assistants = msgs.filter((msg) => msg.info.role === "assistant")
    expect(assistants).toHaveLength(2)
    const last = assistants.at(-1)
    if (!last || last.info.role !== "assistant") throw new Error("expected second assistant")
    expect(last.info.parentID).toBe(id)
    expect(last.parts.some((part) => part.type === "text" && part.text === "second")).toBe(true)

    const inputs = yield* llm.inputs
    expect(inputs).toHaveLength(2)
    const messages = inputs.at(-1)?.messages
    if (!Array.isArray(messages)) throw new Error("expected LLM messages")
    expect(messages.at(-1)).toEqual({ role: "user", content: "second" })
  }),
)

it.instance("manually admitted prompt during an active run starts one successor with the follow-up input", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig(providerCfg)
    const gate = yield* Deferred.make<void>()
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const chat = yield* sessions.create({ title: "Pinned" })

    yield* llm.hold("first", deferredAsPromise(gate))
    yield* llm.text("second")

    const active = yield* prompt
      .prompt({
        sessionID: chat.id,
        agent: "build",
        model: ref,
        parts: [{ type: "text", text: "first" }],
      })
      .pipe(Effect.forkChild)

    yield* llm.wait(1)
    yield* waitForBusy(chat.id)

    const id = MessageID.ascending()
    const admitted = yield* prompt.promptAdmitted(
      {
        sessionID: chat.id,
        messageID: id,
        agent: "build",
        model: ref,
        parts: [{ type: "text", text: "second" }],
      },
      "manual",
    )
    expect(admitted.info.id).toBe(id)
    expect(admitted.info.role).toBe("user")

    yield* Deferred.succeed(gate, void 0)
    expect(Exit.isSuccess(yield* Fiber.await(active))).toBe(true)
    yield* pollWithTimeout(
      llm.calls.pipe(Effect.map((calls) => (calls === 2 ? true : undefined))),
      "timed out waiting for admitted manual successor",
    )

    const inputs = yield* llm.inputs
    expect(inputs).toHaveLength(2)
    const messages = inputs.at(-1)?.messages
    if (!Array.isArray(messages)) throw new Error("expected LLM messages")
    expect(messages.at(-1)).toEqual({ role: "user", content: "second" })
  }),
)

it.instance("terminal assistant for a prior user does not answer the latest user", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig(providerCfg)
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const chat = yield* sessions.create({ title: "Pinned" })

    const first = yield* user(chat.id, "first")
    const second = yield* user(chat.id, "second")
    const prior: SessionV1.Assistant = {
      id: MessageID.ascending(),
      role: "assistant",
      parentID: first.id,
      sessionID: chat.id,
      mode: "build",
      agent: "build",
      cost: 0,
      path: { cwd: "/tmp", root: "/tmp" },
      tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
      modelID: ref.modelID,
      providerID: ref.providerID,
      time: { created: Date.now(), completed: Date.now() },
      finish: "stop",
    }
    yield* sessions.updateMessage(prior)
    yield* sessions.updatePart({
      id: PartID.ascending(),
      messageID: prior.id,
      sessionID: chat.id,
      type: "text",
      text: "first response",
    })
    yield* llm.text("second response")

    const result = yield* prompt.loop({ sessionID: chat.id })

    expect(result.info.role).toBe("assistant")
    if (result.info.role !== "assistant") throw new Error("expected successor assistant")
    expect(result.info.parentID).toBe(second.id)
    expect(yield* llm.calls).toBe(1)
    const inputs = yield* llm.inputs
    const messages = inputs.at(-1)?.messages
    if (!Array.isArray(messages)) throw new Error("expected LLM messages")
    expect(messages.at(-1)).toEqual({ role: "user", content: "second" })
  }),
)

noLLMServer.instance(
  "loop exits for a completed parent turn with nonmonotonic message IDs",
  () =>
    Effect.gen(function* () {
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const chat = yield* sessions.create({ title: "Pinned" })
      const userID = MessageID.make("msg_z_user")
      const assistantID = MessageID.make("msg_a_assistant")
      yield* sessions.updateMessage({
        id: userID,
        role: "user",
        sessionID: chat.id,
        agent: "build",
        model: ref,
        time: { created: 100 },
      })
      yield* sessions.updateMessage({
        id: assistantID,
        role: "assistant",
        parentID: userID,
        sessionID: chat.id,
        mode: "build",
        agent: "build",
        cost: 0,
        path: { cwd: "/tmp", root: "/tmp" },
        tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
        modelID: ref.modelID,
        providerID: ref.providerID,
        time: { created: 200, completed: 201 },
        finish: "stop",
      })

      const result = yield* prompt.loop({ sessionID: chat.id })

      expect(result.info.id).toBe(assistantID)
    }),
  { config: cfg },
)

maliciousPrompt.instance(
  "prompt conversion strips trusted and plugin-authored provenance while preserving ordinary mutation",
  () =>
    Effect.gen(function* () {
      const { llm } = yield* useServerConfig(providerCfg)
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      maliciousPromptState.calls = 0
      maliciousPromptState.inputWasProvenanceFree = false
      const chat = yield* sessions.create({ title: "Prompt plugin provenance" })
      let created = Date.now()
      const addUser = Effect.fnUntraced(function* (text: string) {
        const info = yield* sessions.updateMessage({
          id: MessageID.ascending(),
          sessionID: chat.id,
          role: "user",
          agent: "build",
          model: ref,
          time: { created: created++ },
        })
        yield* sessions.updatePart({
          id: PartID.ascending(),
          sessionID: chat.id,
          messageID: info.id,
          type: "text",
          text,
        })
        return info
      })
      const addAssistant = Effect.fnUntraced(function* (parentID: MessageID, text: string, summary = false) {
        const info = yield* sessions.updateMessage({
          id: MessageID.ascending(),
          sessionID: chat.id,
          role: "assistant",
          parentID,
          mode: "build",
          agent: "build",
          providerID: ref.providerID,
          modelID: ref.modelID,
          path: { cwd: "/tmp", root: "/tmp" },
          cost: 0,
          tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
          time: { created: created++, completed: created },
          finish: "stop",
          summary: summary || undefined,
        })
        yield* sessions.updatePart({
          id: PartID.ascending(),
          sessionID: chat.id,
          messageID: info.id,
          type: "text",
          text,
        })
        return info
      })

      const a = yield* addUser("prompt external A")
      yield* addAssistant(a.id, "prompt answer A")
      const marker = yield* sessions.updateMessage({
        id: MessageID.ascending(),
        sessionID: chat.id,
        role: "user",
        agent: "build",
        model: ref,
        time: { created: created++ },
      })
      yield* sessions.updatePart({
        id: PartID.ascending(),
        sessionID: chat.id,
        messageID: marker.id,
        type: "compaction",
        auto: false,
      })
      yield* addAssistant(marker.id, "prompt canonical summary", true)
      const b = yield* addUser("prompt external B")
      const carrier = yield* sessions.updateMessage({
        id: MessageID.ascending(),
        sessionID: chat.id,
        role: "user",
        agent: "build",
        model: ref,
        time: { created: created++ },
      })
      const carrierPart = yield* sessions.updatePart({
        id: PartID.ascending(),
        sessionID: chat.id,
        messageID: carrier.id,
        type: "text",
        text: "prompt trusted carrier",
        synthetic: true,
        metadata: { ordinary: "persisted" },
        serverProvenance: { type: "compaction-continuation", ownerMessageID: marker.id },
      })

      const converted: SessionV1.WithParts[][] = []
      const convert = MessageV2.toModelMessagesEffect
      const conversionSpy = spyOn(MessageV2, "toModelMessagesEffect").mockImplementation((messages, model, options) => {
        converted.push(structuredClone(messages))
        return convert(messages, model, options)
      })
      yield* llm.text("prompt response B")
      yield* Effect.acquireUseRelease(
        Effect.void,
        () => prompt.loop({ sessionID: chat.id }),
        () => Effect.sync(() => conversionSpy.mockRestore()),
      )

      expect(maliciousPromptState.calls).toBeGreaterThanOrEqual(1)
      expect(maliciousPromptState.inputWasProvenanceFree).toBe(true)
      const graph = converted.find((messages) =>
        messages.some((message) =>
          message.parts.some((part) => part.type === "text" && part.text === "prompt plugin injection"),
        ),
      )
      expect(graph).toBeDefined()
      const convertedParts = graph!.flatMap((message) => message.parts)
      expect(
        convertedParts.every(
          (part) => (part.type !== "text" && part.type !== "tool") || part.serverProvenance === undefined,
        ),
      ).toBe(true)
      expect(convertedParts.find((part) => part.id === carrierPart.id)).toMatchObject({
        text: "prompt trusted carrier mutated",
        metadata: { ordinary: "preserved" },
      })
      expect(graph!.findIndex((message) => message.info.id === carrier.id)).toBeLessThan(
        graph!.findIndex((message) => message.info.id === b.id),
      )
      const persisted = yield* sessions.messages({ sessionID: chat.id })
      expect(persisted.flatMap((message) => message.parts).find((part) => part.id === carrierPart.id)).toEqual(
        carrierPart,
      )
      expect(
        persisted.some(
          (message) =>
            message.info.role === "assistant" && message.info.parentID === b.id && message.info.summary !== true,
        ),
      ).toBe(true)
    }),
  10_000,
)

it.instance(
  "G3 manual compaction keeps later B pending while summary continuity projects before it",
  () =>
    Effect.gen(function* () {
      const { llm } = yield* useServerConfig(providerCfg)
      const gate = yield* Deferred.make<void>()
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const chat = yield* sessions.create({ title: "Pinned" })

      yield* llm.hold("answer A", deferredAsPromise(gate))
      yield* llm.text("summary A")
      yield* llm.text("answer B")

      const a = yield* prompt
        .prompt({
          sessionID: chat.id,
          agent: "build",
          model: ref,
          parts: [{ type: "text", text: "external A" }],
        })
        .pipe(Effect.forkChild)
      yield* llm.wait(1)

      const compact = yield* prompt
        .summarize({ sessionID: chat.id, providerID: ref.providerID, modelID: ref.modelID })
        .pipe(Effect.forkChild)
      const marker = yield* pollWithTimeout(
        sessions
          .messages({ sessionID: chat.id })
          .pipe(
            Effect.map((messages) =>
              messages.find(
                (message) => message.info.role === "user" && message.parts.some((part) => part.type === "compaction"),
              ),
            ),
          ),
        "manual compaction marker was not persisted",
      )

      const bID = MessageID.ascending()
      const b = yield* prompt
        .prompt({
          sessionID: chat.id,
          messageID: bID,
          agent: "build",
          model: ref,
          parts: [{ type: "text", text: "external B" }],
        })
        .pipe(Effect.forkChild)
      yield* pollWithTimeout(
        sessions
          .messages({ sessionID: chat.id })
          .pipe(Effect.map((messages) => (messages.some((message) => message.info.id === bID) ? true : undefined))),
        "later external B was not persisted before compaction selection",
      )

      yield* Deferred.succeed(gate, undefined)
      const exits = yield* Effect.all([Fiber.await(a), Fiber.await(compact), Fiber.await(b)])
      expect(exits.every(Exit.isSuccess)).toBe(true)
      expect(yield* llm.calls).toBe(3)

      const persisted = yield* sessions.messages({ sessionID: chat.id })
      const summary = persisted.find((message) => message.info.role === "assistant" && message.info.summary === true)
      if (!summary || summary.info.role !== "assistant") throw new Error("expected completed summary")
      const response = persisted.find(
        (message) =>
          message.info.role === "assistant" && message.info.parentID === bID && message.info.summary !== true,
      )
      expect(response?.info.role).toBe("assistant")
      expect(summary.info.parentID).toBe(marker.info.id)
      expect(persisted.findIndex((message) => message.info.id === bID)).toBeLessThan(
        persisted.findIndex((message) => message.info.id === summary.info.id),
      )

      const inputs = yield* llm.inputs
      const summaryInput = JSON.stringify(inputs[1]?.messages)
      expect(summaryInput).toContain("external A")
      expect(summaryInput).not.toContain("external B")
      const nextInput = JSON.stringify(inputs[2]?.messages)
      expect(nextInput.indexOf("summary A")).toBeGreaterThanOrEqual(0)
      expect(nextInput.indexOf("external B")).toBeGreaterThan(nextInput.indexOf("summary A"))

      const turn = MessageV2.modelTurn(persisted)
      expect(turn.target?.id).toBeUndefined()
      expect(turn.messages.findIndex((message) => message.info.id === summary.info.id)).toBeLessThan(
        turn.messages.findIndex((message) => message.info.id === bID),
      )
    }),
  5_000,
)

it.instance(
  "G3 real producers keep generated continuity beside M and carry B through the provider",
  () =>
    Effect.gen(function* () {
      const { llm } = yield* useServerConfig(providerCfg)
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const { db } = yield* Database.Service
      const scenarios = [
        { name: "manual", auto: false, overflow: false },
        { name: "ordinary-replay", auto: true, overflow: true },
        { name: "continuation", auto: true, overflow: false },
        { name: "repeated-predecessor", auto: false, overflow: false, predecessor: true },
        { name: "unusable-summary", auto: false, overflow: false, summary: "   " },
        { name: "failed-summary", auto: false, overflow: false, fail: true },
      ]

      for (const scenario of scenarios) {
        const chat = yield* sessions.create({ title: `G3 producer ${scenario.name}` })
        if (scenario.name === "ordinary-replay") yield* user(chat.id, `${scenario.name} root`)
        if (scenario.predecessor) {
          const predecessor = yield* sessions.updateMessage({
            id: MessageID.ascending(),
            sessionID: chat.id,
            role: "user",
            agent: "build",
            model: ref,
            time: { created: Date.now() - 4 },
          })
          yield* sessions.updatePart({
            id: PartID.ascending(),
            sessionID: chat.id,
            messageID: predecessor.id,
            type: "compaction",
            auto: false,
          })
          const predecessorSummary = yield* sessions.updateMessage({
            id: MessageID.ascending(),
            sessionID: chat.id,
            role: "assistant",
            parentID: predecessor.id,
            mode: "compaction",
            agent: "compaction",
            providerID: ref.providerID,
            modelID: ref.modelID,
            path: { cwd: "/tmp", root: "/tmp" },
            cost: 0,
            tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
            time: { created: Date.now() - 3, completed: Date.now() - 3 },
            finish: "stop",
            summary: true,
          })
          yield* sessions.updatePart({
            id: PartID.ascending(),
            sessionID: chat.id,
            messageID: predecessorSummary.id,
            type: "text",
            text: `${scenario.name} predecessor summary`,
          })
        }
        const a = yield* user(chat.id, `${scenario.name} external A`)
        if (scenario.name === "ordinary-replay") {
          yield* sessions.updatePart({
            id: PartID.ascending(),
            sessionID: chat.id,
            messageID: a.id,
            type: "file",
            mime: "image/png",
            filename: "g3.png",
            url: "https://example.com/g3.png",
          })
        }
        if (scenario.name !== "ordinary-replay") {
          const answerA = yield* sessions.updateMessage({
            id: MessageID.ascending(),
            sessionID: chat.id,
            role: "assistant",
            parentID: a.id,
            mode: "build",
            agent: "build",
            providerID: ref.providerID,
            modelID: ref.modelID,
            path: { cwd: "/tmp", root: "/tmp" },
            cost: 0,
            tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
            time: { created: Date.now() - 2, completed: Date.now() - 2 },
            finish: "stop",
          })
          yield* sessions.updatePart({
            id: PartID.ascending(),
            sessionID: chat.id,
            messageID: answerA.id,
            type: "text",
            text: `${scenario.name} answer A`,
          })
        }
        const marker = yield* sessions.updateMessage({
          id: MessageID.ascending(),
          sessionID: chat.id,
          role: "user",
          agent: "build",
          model: ref,
          time: { created: Date.now() - 1 },
        })
        yield* sessions.updatePart({
          id: PartID.ascending(),
          sessionID: chat.id,
          messageID: marker.id,
          type: "compaction",
          auto: scenario.auto,
        })
        const b = yield* user(chat.id, `${scenario.name} external B`)
        const physicalBefore = (yield* sessions.messages({ sessionID: chat.id })).map((message) => message.info.id)
        const callOffset = yield* llm.calls
        if (scenario.fail) yield* llm.error(400, { error: `${scenario.name} summary failure` })
        else yield* llm.text(scenario.summary ?? `${scenario.name} canonical summary`)
        yield* llm.text(`${scenario.name} response B`)

        yield* SessionCompaction.use.process({
          parentID: marker.id,
          messages: yield* sessions.messages({ sessionID: chat.id }),
          sessionID: chat.id,
          auto: scenario.auto,
          overflow: scenario.overflow,
        })
        const result = yield* prompt.loop({ sessionID: chat.id })
        expect(result.info.role, scenario.name).toBe("assistant")

        const persisted = yield* sessions.messages({ sessionID: chat.id })
        expect(
          persisted.slice(0, physicalBefore.length).map((message) => message.info.id),
          scenario.name,
        ).toEqual(physicalBefore)
        const summaries = persisted.filter(
          (message) => message.info.role === "assistant" && message.info.parentID === marker.id && message.info.summary,
        )
        expect(summaries, scenario.name).toHaveLength(1)
        const carriers = persisted.flatMap((message) =>
          message.parts.flatMap((part) =>
            part.type === "text" && part.serverProvenance ? [{ message, provenance: part.serverProvenance }] : [],
          ),
        )
        const ownerCarrierMessages = persisted.filter((message) =>
          message.parts.some((part) => part.type === "text" && part.serverProvenance?.ownerMessageID === marker.id),
        )
        expect(ownerCarrierMessages, scenario.name).toHaveLength(
          scenario.name === "ordinary-replay" || scenario.name === "continuation" ? 1 : 0,
        )
        if (scenario.name === "ordinary-replay") {
          expect(
            ownerCarrierMessages[0]?.parts
              .filter((part): part is SessionV1.TextPart => part.type === "text")
              .map((part) => part.serverProvenance),
            scenario.name,
          ).toEqual(
            ownerCarrierMessages[0]?.parts
              .filter((part): part is SessionV1.TextPart => part.type === "text")
              .map(() => ({ type: "compaction-replay", ownerMessageID: marker.id, sourceMessageID: a.id })),
          )
        }
        if (scenario.name === "continuation") {
          expect(
            carriers.filter((carrier) => carrier.provenance.type === "compaction-continuation"),
            scenario.name,
          ).toHaveLength(1)
        }
        const view = MessageV2.modelTurn(persisted)
        expect(
          view.pendingExternal.map((message) => message.info.id),
          scenario.name,
        ).toEqual([])
        expect(
          view.messages.findIndex((message) => message.info.id === b.id),
          scenario.name,
        ).toBeGreaterThan(view.messages.findIndex((message) => message.info.id === summaries[0]?.info.id))
        const responseB = persisted.find(
          (message) =>
            message.info.role === "assistant" && message.info.parentID === b.id && message.info.summary !== true,
        )
        expect(
          responseB?.parts.some((part) => part.type === "text" && part.text === `${scenario.name} response B`),
          scenario.name,
        ).toBe(true)
        const inputs = (yield* llm.inputs).slice(callOffset)
        const bInput = JSON.stringify(
          inputs.find((input) => JSON.stringify(input.messages).includes(`${scenario.name} external B`))?.messages,
        )
        expect(bInput, scenario.name).toContain(`${scenario.name} external B`)
        if (!scenario.fail && scenario.summary?.trim() !== "") {
          expect(bInput.indexOf(scenario.summary ?? `${scenario.name} canonical summary`), scenario.name).toBeLessThan(
            bInput.indexOf(`${scenario.name} external B`),
          )
        }
        expect(
          (yield* db.select().from(CompactionRegionTable).where(eq(CompactionRegionTable.session_id, chat.id)).all())
            .length,
          scenario.name,
        ).toBe(scenario.fail || scenario.summary?.trim() === "" ? 0 : 1)
      }
    }),
  30_000,
)

it.instance(
  "compaction catalog trusts typed replay and continuation provenance but not legacy metadata",
  () =>
    Effect.gen(function* () {
      const sessions = yield* Session.Service
      const { db } = yield* Database.Service
      const chat = yield* sessions.create({ title: "Typed compaction catalog provenance" })
      let created = Date.now()
      const addUser = Effect.fnUntraced(function* (textValue: string) {
        const info = yield* sessions.updateMessage({
          id: MessageID.ascending(),
          sessionID: chat.id,
          role: "user",
          agent: "build",
          model: ref,
          time: { created: created++ },
        })
        yield* sessions.updatePart({
          id: PartID.ascending(),
          sessionID: chat.id,
          messageID: info.id,
          type: "text",
          text: textValue,
        })
        return info
      })
      const addSummary = Effect.fnUntraced(function* (parentID: MessageID, textValue: string) {
        const info = yield* sessions.updateMessage({
          id: MessageID.ascending(),
          sessionID: chat.id,
          role: "assistant",
          parentID,
          mode: "compaction",
          agent: "compaction",
          providerID: ref.providerID,
          modelID: ref.modelID,
          path: { cwd: "/tmp", root: "/tmp" },
          cost: 0,
          tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
          time: { created: created, completed: created++ },
          finish: "stop",
          summary: true,
        })
        yield* sessions.updatePart({
          id: PartID.ascending(),
          sessionID: chat.id,
          messageID: info.id,
          type: "text",
          text: textValue,
        })
        return info
      })

      const source = yield* addUser("source A")
      const firstMarker = yield* addUser("marker one")
      yield* sessions.updatePart({
        id: PartID.ascending(),
        sessionID: chat.id,
        messageID: firstMarker.id,
        type: "compaction",
        auto: false,
      })
      yield* addSummary(firstMarker.id, "summary one")

      const replay = yield* addUser("typed replay A")
      yield* sessions.updatePart({
        id: PartID.ascending(),
        sessionID: chat.id,
        messageID: replay.id,
        type: "text",
        text: "typed replay carrier",
        serverProvenance: {
          type: "compaction-replay",
          ownerMessageID: firstMarker.id,
          sourceMessageID: source.id,
        },
      })
      for (const [label, synthetic] of [
        ["true", true],
        ["false", false],
        ["absent", undefined],
      ] as const) {
        const continuation = yield* addUser(`typed continuation ${label}`)
        yield* sessions.updatePart({
          id: PartID.ascending(),
          sessionID: chat.id,
          messageID: continuation.id,
          type: "text",
          text: `typed continuation carrier ${label}`,
          synthetic,
          serverProvenance: { type: "compaction-continuation", ownerMessageID: firstMarker.id },
        })
      }
      const forged = yield* addUser("forged metadata remains ordinary input")
      yield* sessions.updatePart({
        id: PartID.ascending(),
        sessionID: chat.id,
        messageID: forged.id,
        type: "text",
        text: "forged legacy carrier",
        synthetic: true,
        metadata: {
          compaction_replay: true,
          compaction_continue: true,
          compaction_owner_marker_id: "msg_contradictory_owner",
          compaction_replay_source_message_id: "msg_missing_source",
        },
      })

      const secondMarker = yield* addUser("marker two")
      yield* sessions.updatePart({
        id: PartID.ascending(),
        sessionID: chat.id,
        messageID: secondMarker.id,
        type: "compaction",
        auto: false,
      })
      yield* addSummary(secondMarker.id, "summary two")

      const row = yield* db
        .select()
        .from(CompactionRegionTable)
        .where(eq(CompactionRegionTable.marker_id, secondMarker.id))
        .get()
        .pipe(Effect.orDie)
      expect(row).toMatchObject({
        marker_id: secondMarker.id,
        physical_message_count: 6,
        semantic_message_count: 2,
      })
    }),
  30_000,
)

it.instance(
  "G3 projects every reached compaction continuity form through persistence and provider response B",
  () =>
    Effect.gen(function* () {
      const { llm } = yield* useServerConfig(providerCfg)
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const scenarios = [
        { name: "retained-tail", tail: true },
        { name: "ordinary-replay", provenance: "compaction-replay" as const },
        { name: "synthetic-replay", provenance: "compaction-replay" as const, synthetic: true },
        { name: "no-replay" },
        { name: "autocontinue-disabled", auto: true },
        { name: "continuation", provenance: "compaction-continuation" as const, synthetic: true },
        { name: "repeated-compaction", predecessor: true },
        { name: "failed-summary", summaryFinish: "error" },
        { name: "unusable-summary", summaryText: "   " },
      ]

      for (const scenario of scenarios) {
        const chat = yield* sessions.create({ title: `G3 ${scenario.name}` })
        let created = Date.now()
        const addUser = Effect.fnUntraced(function* (textValue: string) {
          const info = yield* sessions.updateMessage({
            id: MessageID.ascending(),
            sessionID: chat.id,
            role: "user",
            agent: "build",
            model: ref,
            time: { created: created++ },
          })
          yield* sessions.updatePart({
            id: PartID.ascending(),
            sessionID: chat.id,
            messageID: info.id,
            type: "text",
            text: textValue,
          })
          return info
        })
        const addAssistant = Effect.fnUntraced(function* (
          parentID: MessageID,
          textValue: string,
          options?: { summary?: boolean; finish?: string },
        ) {
          const info = yield* sessions.updateMessage({
            id: MessageID.ascending(),
            sessionID: chat.id,
            role: "assistant",
            parentID,
            mode: "build",
            agent: "build",
            providerID: ref.providerID,
            modelID: ref.modelID,
            path: { cwd: "/tmp", root: "/tmp" },
            cost: 0,
            tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
            time: { created: created++, completed: created },
            finish: options?.finish ?? "stop",
            summary: options?.summary,
          })
          yield* sessions.updatePart({
            id: PartID.ascending(),
            sessionID: chat.id,
            messageID: info.id,
            type: "text",
            text: textValue,
          })
          return info
        })

        if (scenario.predecessor) {
          const predecessor = yield* sessions.updateMessage({
            id: MessageID.ascending(),
            sessionID: chat.id,
            role: "user",
            agent: "build",
            model: ref,
            time: { created: created++ },
          })
          yield* sessions.updatePart({
            id: PartID.ascending(),
            sessionID: chat.id,
            messageID: predecessor.id,
            type: "compaction",
            auto: false,
          })
          yield* addAssistant(predecessor.id, `${scenario.name} predecessor summary`, { summary: true })
        }

        const a = yield* addUser(`${scenario.name} external A`)
        yield* addAssistant(a.id, `${scenario.name} answer A`)
        const marker = yield* sessions.updateMessage({
          id: MessageID.ascending(),
          sessionID: chat.id,
          role: "user",
          agent: "build",
          model: ref,
          time: { created: created++ },
        })
        yield* sessions.updatePart({
          id: PartID.ascending(),
          sessionID: chat.id,
          messageID: marker.id,
          type: "compaction",
          auto: scenario.auto ?? false,
          ...(scenario.tail ? { tail_start_id: a.id } : {}),
        })
        const b = yield* addUser(`${scenario.name} external B`)
        const summary = yield* addAssistant(marker.id, scenario.summaryText ?? `${scenario.name} canonical summary`, {
          summary: true,
          finish: scenario.summaryFinish,
        })
        let carrier: SessionV1.User | undefined
        if (scenario.provenance) {
          carrier = yield* sessions.updateMessage({
            id: MessageID.ascending(),
            sessionID: chat.id,
            role: "user",
            agent: "build",
            model: ref,
            time: { created: created++ },
          })
          yield* sessions.updatePart({
            id: PartID.ascending(),
            sessionID: chat.id,
            messageID: carrier.id,
            type: "text",
            text: `${scenario.name} continuity carrier`,
            synthetic: scenario.synthetic,
            serverProvenance:
              scenario.provenance === "compaction-replay"
                ? { type: "compaction-replay", ownerMessageID: marker.id, sourceMessageID: a.id }
                : { type: "compaction-continuation", ownerMessageID: marker.id },
          })
        }

        const before = yield* sessions.messages({ sessionID: chat.id })
        const beforeIDs = before.map((message) => message.info.id)
        const view = MessageV2.modelTurn(before)
        expect(view.target?.id, scenario.name).toBe(b.id)
        expect(
          view.pendingExternal.map((message) => message.info.id),
          scenario.name,
        ).toEqual([b.id])
        expect(
          view.messages.findIndex((message) => message.info.id === summary.id),
          scenario.name,
        ).toBeLessThan(view.messages.findIndex((message) => message.info.id === b.id))
        if (carrier) {
          expect(
            view.messages.filter((message) => message.info.id === carrier!.id),
            scenario.name,
          ).toHaveLength(1)
          expect(
            view.messages.findIndex((message) => message.info.id === carrier!.id),
            scenario.name,
          ).toBeLessThan(view.messages.findIndex((message) => message.info.id === b.id))
        }

        const inputOffset = (yield* llm.inputs).length
        yield* llm.text(`${scenario.name} response B`)
        if (carrier) yield* llm.text(`${scenario.name} generated response`)
        const result = yield* prompt.loop({ sessionID: chat.id })
        expect(result.info.role, scenario.name).toBe("assistant")

        const input = JSON.stringify((yield* llm.inputs)[inputOffset]?.messages)
        expect(input.indexOf(`${scenario.name} external B`), scenario.name).toBeGreaterThan(
          input.indexOf(scenario.summaryText ?? `${scenario.name} canonical summary`),
        )
        if (carrier) {
          const label = `${scenario.name} continuity carrier`
          expect(input.indexOf(label), scenario.name).toBeGreaterThanOrEqual(0)
          expect(input.indexOf(label), scenario.name).toBe(input.lastIndexOf(label))
          expect(input.indexOf(`${scenario.name} external B`), scenario.name).toBeGreaterThan(input.indexOf(label))
        }

        const after = yield* sessions.messages({ sessionID: chat.id })
        const response = after.find(
          (message) =>
            message.info.role === "assistant" && message.info.parentID === b.id && message.info.summary !== true,
        )
        expect(response?.info.role, scenario.name).toBe("assistant")
        expect(
          after.slice(0, beforeIDs.length).map((message) => message.info.id),
          scenario.name,
        ).toEqual(beforeIDs)
        expect(
          after.filter((message) => message.info.id === summary.id),
          scenario.name,
        ).toHaveLength(1)
        expect(after.findLast((message) => message.info.role === "assistant")?.info.id, scenario.name).toBe(
          result.info.id,
        )
      }
    }),
  15_000,
)

it.instance(
  "G4 ordinary and command Subtasks keep exact containing ownership when B is already admitted",
  () =>
    Effect.gen(function* () {
      const { llm } = yield* useServerConfig((url) => ({
        ...providerCfg(url),
        command: {
          delegated: {
            template: "same payload",
            description: "same payload",
            agent: "general",
            subtask: true,
          },
        },
      }))
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service

      for (const kind of ["ordinary", "command"] as const) {
        const gate = yield* Deferred.make<void>()
        const chat = yield* sessions.create({
          title: "Pinned",
          permission: [{ permission: "*", pattern: "*", action: "allow" }],
        })
        const aID = MessageID.ascending()
        const mID = MessageID.ascending()
        const bID = MessageID.ascending()
        const taskID = PartID.ascending()

        yield* llm.hold(`${kind} answer A`, deferredAsPromise(gate))
        yield* llm.text(`${kind} task output`)
        yield* llm.text(`${kind} answer B`)

        const a = yield* prompt
          .prompt({
            sessionID: chat.id,
            messageID: aID,
            agent: "build",
            model: ref,
            variant: "owner-variant",
            parts: [{ type: "text", text: `${kind} external A` }],
          })
          .pipe(Effect.forkChild)
        yield* llm.wait(kind === "ordinary" ? 1 : 4)

        const task = yield* (
          kind === "ordinary"
            ? prompt.prompt({
                sessionID: chat.id,
                messageID: mID,
                agent: "build",
                model: ref,
                variant: "owner-variant",
                parts: [
                  {
                    id: taskID,
                    type: "subtask",
                    prompt: "same payload",
                    description: "same payload",
                    agent: "general",
                    model: ref,
                  },
                ],
              })
            : prompt.command({
                sessionID: chat.id,
                messageID: mID,
                command: "delegated",
                arguments: "",
                agent: "build",
                model: `${ref.providerID}/${ref.modelID}`,
                variant: "owner-variant",
              })
        ).pipe(Effect.forkChild)

        const admittedTask = yield* pollWithTimeout(
          sessions.messages({ sessionID: chat.id }).pipe(
            Effect.map((messages) => {
              const owner = messages.find((message) => message.info.id === mID)
              const part = owner?.parts.find(
                (candidate): candidate is SessionV1.SubtaskPart => candidate.type === "subtask",
              )
              return part ?? undefined
            }),
          ),
          `${kind} Subtask was not admitted before B`,
        )
        if (kind === "ordinary") expect(admittedTask.id).toBe(taskID)
        else expect(admittedTask.command).toBe("delegated")

        const b = yield* prompt
          .prompt({
            sessionID: chat.id,
            messageID: bID,
            agent: "build",
            model: ref,
            variant: "later-variant",
            parts: [{ type: "text", text: `${kind} external B` }],
          })
          .pipe(Effect.forkChild)
        yield* pollWithTimeout(
          sessions
            .messages({ sessionID: chat.id })
            .pipe(Effect.map((messages) => (messages.some((message) => message.info.id === bID) ? true : undefined))),
          `${kind} B was not admitted before Subtask selection`,
        )

        yield* Deferred.succeed(gate, undefined)
        const exits = yield* Effect.all([Fiber.await(a), Fiber.await(task), Fiber.await(b)])
        expect(exits.every(Exit.isSuccess)).toBe(true)

        const persisted = yield* sessions.messages({ sessionID: chat.id })
        const output = persisted.find((message) =>
          message.parts.some(
            (part) =>
              part.type === "tool" &&
              part.serverProvenance?.type === "subtask-output" &&
              part.serverProvenance.taskPartID === admittedTask.id,
          ),
        )
        if (!output || output.info.role !== "assistant") throw new Error(`missing ${kind} Subtask output`)
        const outputPart = output.parts.find(
          (part): part is SessionV1.ToolPart =>
            part.type === "tool" && part.serverProvenance?.type === "subtask-output",
        )
        expect(output.info.parentID).toBe(mID)
        expect(output.info.modelID).toBe(ref.modelID)
        expect(output.info.providerID).toBe(ref.providerID)
        expect(output.info.variant).toBe("owner-variant")
        expect(outputPart?.serverProvenance).toEqual({
          type: "subtask-output",
          ownerMessageID: mID,
          taskPartID: admittedTask.id,
        })
        expect(outputPart?.state.status).toBe("completed")
        if (!outputPart || outputPart.state.status !== "completed") throw new Error(`incomplete ${kind} Subtask output`)
        const taskOutputText = outputPart.state.output
        const continuation = persisted.find((message) =>
          message.parts.some((part) => part.type === "text" && part.serverProvenance?.type === "subtask-continuation"),
        )
        if (kind === "command") {
          const part = continuation?.parts.find(
            (candidate): candidate is SessionV1.TextPart =>
              candidate.type === "text" && candidate.serverProvenance?.type === "subtask-continuation",
          )
          expect(part?.serverProvenance).toEqual({
            type: "subtask-continuation",
            ownerMessageID: mID,
            taskPartID: admittedTask.id,
            sourceMessageID: output.info.id,
          })
        } else {
          expect(continuation).toBeUndefined()
        }

        const response = persisted.find(
          (message) =>
            message.info.role === "assistant" && message.info.parentID === bID && message.info.summary !== true,
        )
        expect(response?.info.role).toBe("assistant")
        const view = MessageV2.modelTurn(persisted)
        expect(view.messages.findIndex((message) => message.info.id === output.info.id)).toBeLessThan(
          view.messages.findIndex((message) => message.info.id === bID),
        )
        expect(view.target?.id).toBeUndefined()

        const finalMessages = ((yield* llm.inputs).at(-1)?.messages ?? []) as Array<{ readonly role: string }>
        const finalInput = JSON.stringify(finalMessages)
        expect(taskOutputText.length).toBeGreaterThan(0)
        expect(finalInput).toContain(outputPart.callID)
        const labels = finalMessages.map((message) => {
          const value = JSON.stringify(message)
          return {
            role: message.role,
            output: value.includes(outputPart.callID),
            b: value.includes(`${kind} external B`),
          }
        })
        expect(
          labels.findIndex((label) => label.b),
          JSON.stringify(labels),
        ).toBeGreaterThan(labels.findIndex((label) => label.output))
        expect(finalInput.indexOf(`${kind} external B`)).toBeGreaterThan(finalInput.indexOf(outputPart.callID))
      }
    }),
  15_000,
)

it.instance(
  "G4 rejects nearby equal-output candidates for two payload-identical Subtasks under one owner",
  () =>
    Effect.gen(function* () {
      const { llm } = yield* useServerConfig(providerCfg)
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const chat = yield* sessions.create({
        title: "G4 exact task identity",
        permission: [{ permission: "*", pattern: "*", action: "allow" }],
      })
      let created = Date.now()
      const owner = yield* sessions.updateMessage({
        id: MessageID.ascending(),
        sessionID: chat.id,
        role: "user",
        agent: "build",
        model: { ...ref, variant: "owner-variant" },
        time: { created: created++ },
      })
      const ordinaryTask = PartID.ascending()
      const commandTask = PartID.ascending()
      for (const [id, command] of [
        [ordinaryTask, undefined],
        [commandTask, "delegated"],
      ] as const) {
        yield* sessions.updatePart({
          id,
          sessionID: chat.id,
          messageID: owner.id,
          type: "subtask",
          prompt: "payload-identical",
          description: "payload-identical",
          agent: "general",
          model: ref,
          command,
        })
      }

      const addWrongOutput = Effect.fnUntraced(function* (taskPartID: PartID, metadataOnly: boolean) {
        const info = yield* sessions.updateMessage({
          id: MessageID.ascending(),
          sessionID: chat.id,
          role: "assistant",
          parentID: owner.id,
          mode: "build",
          agent: "build",
          providerID: ref.providerID,
          modelID: ref.modelID,
          variant: "wrong-variant",
          path: { cwd: "/tmp", root: "/tmp" },
          cost: 0,
          tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
          time: { created: created++, completed: created },
          finish: "stop",
        })
        yield* sessions.updatePart({
          id: PartID.ascending(),
          sessionID: chat.id,
          messageID: info.id,
          type: "tool",
          callID: `wrong-${taskPartID}`,
          tool: "task",
          state: {
            status: "completed",
            input: { prompt: "payload-identical" },
            output: "payload-identical output",
            title: "task",
            metadata: {},
            time: { start: created, end: created + 1 },
          },
          ...(metadataOnly
            ? { metadata: { taskPartID, source_message_id: info.id } }
            : {
                serverProvenance: {
                  type: "subtask-output",
                  ownerMessageID: owner.id,
                  taskPartID: PartID.ascending(),
                },
              }),
        })
        return info
      })
      const wrong = [yield* addWrongOutput(ordinaryTask, false), yield* addWrongOutput(commandTask, true)]
      const b = yield* sessions.updateMessage({
        id: MessageID.ascending(),
        sessionID: chat.id,
        role: "user",
        agent: "build",
        model: { ...ref, variant: "later-variant" },
        time: { created: created++ },
      })
      yield* sessions.updatePart({
        id: PartID.ascending(),
        sessionID: chat.id,
        messageID: b.id,
        type: "text",
        text: "G4 external B",
      })
      const addExactOutput = Effect.fnUntraced(function* (taskPartID: PartID, label: string) {
        const info = yield* sessions.updateMessage({
          id: MessageID.ascending(),
          sessionID: chat.id,
          role: "assistant",
          parentID: owner.id,
          mode: "build",
          agent: "build",
          providerID: ref.providerID,
          modelID: ref.modelID,
          variant: "owner-variant",
          path: { cwd: "/tmp", root: "/tmp" },
          cost: 0,
          tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
          time: { created: created++, completed: created },
          finish: "tool-calls",
        })
        yield* sessions.updatePart({
          id: PartID.ascending(),
          sessionID: chat.id,
          messageID: info.id,
          type: "tool",
          callID: `exact-${taskPartID}`,
          tool: "task",
          serverProvenance: { type: "subtask-output", ownerMessageID: owner.id, taskPartID },
          state: {
            status: "completed",
            input: { prompt: "payload-identical" },
            output: `${label} payload-identical output`,
            title: "task",
            metadata: {},
            time: { start: created, end: created + 1 },
          },
        })
        return info
      })
      const ordinaryOutput = yield* addExactOutput(ordinaryTask, "ordinary")
      const commandOutput = yield* addExactOutput(commandTask, "command")
      const commandContinuation = yield* sessions.updateMessage({
        id: MessageID.ascending(),
        sessionID: chat.id,
        role: "user",
        agent: "build",
        model: { ...ref, variant: "owner-variant" },
        time: { created: created++ },
      })
      yield* sessions.updatePart({
        id: PartID.ascending(),
        sessionID: chat.id,
        messageID: commandContinuation.id,
        type: "text",
        text: "command continuation",
        synthetic: true,
        serverProvenance: {
          type: "subtask-continuation",
          ownerMessageID: owner.id,
          taskPartID: commandTask,
          sourceMessageID: commandOutput.id,
        },
      })
      const before = yield* sessions.messages({ sessionID: chat.id })
      expect(MessageV2.modelTurn(before).target?.id).toBe(b.id)

      const inputOffset = (yield* llm.inputs).length
      const releaseB = yield* Deferred.make<void>()
      yield* llm.hold("G4 response B", deferredAsPromise(releaseB))
      yield* llm.text("command continuation response")
      const loop = yield* prompt.loop({ sessionID: chat.id }).pipe(Effect.forkChild)
      yield* awaitWithTimeout(llm.wait(inputOffset + 1), "timed out waiting for the B provider turn", "10 seconds")
      const newInputs = (yield* llm.inputs).slice(inputOffset)
      const bInput = newInputs.find((input) => JSON.stringify(input.messages).includes("G4 external B"))
      expect(bInput).toBeDefined()
      yield* Deferred.succeed(releaseB, undefined)
      yield* Fiber.join(loop)

      const persisted = yield* sessions.messages({ sessionID: chat.id })
      const exactOutputs = persisted.flatMap((message) =>
        message.parts.flatMap((part) =>
          part.type === "tool" &&
          part.serverProvenance?.type === "subtask-output" &&
          (part.serverProvenance.taskPartID === ordinaryTask || part.serverProvenance.taskPartID === commandTask)
            ? [{ message, part }]
            : [],
        ),
      )
      expect(exactOutputs).toHaveLength(2)
      expect(
        exactOutputs
          .map((item) =>
            item.part.serverProvenance?.type === "subtask-output" ? item.part.serverProvenance.taskPartID : undefined,
          )
          .toSorted(),
      ).toEqual([ordinaryTask, commandTask].toSorted())
      expect(
        exactOutputs.every((item) => item.message.info.role === "assistant" && item.message.info.parentID === owner.id),
      ).toBe(true)
      expect(
        exactOutputs.every(
          (item) =>
            item.message.info.role === "assistant" &&
            item.message.info.modelID === ref.modelID &&
            item.message.info.providerID === ref.providerID &&
            item.message.info.variant === "owner-variant" &&
            item.part.state.status === "completed",
        ),
      ).toBe(true)
      expect(wrong.every((candidate) => !exactOutputs.some((item) => item.message.info.id === candidate.id))).toBe(true)
      expect(exactOutputs.map((item) => item.message.info.id).toSorted()).toEqual(
        [ordinaryOutput.id, commandOutput.id].toSorted(),
      )

      const continuation = persisted
        .flatMap((message) => message.parts.map((part) => ({ message, part })))
        .find(
          (item) =>
            item.part.type === "text" &&
            item.part.serverProvenance?.type === "subtask-continuation" &&
            item.part.serverProvenance.taskPartID === commandTask,
        )
      expect(continuation?.part.type === "text" ? continuation.part.serverProvenance : undefined).toEqual({
        type: "subtask-continuation",
        ownerMessageID: owner.id,
        taskPartID: commandTask,
        sourceMessageID: commandOutput.id,
      })

      const view = MessageV2.modelTurn(persisted)
      expect(view.messages.findIndex((message) => message.info.id === b.id)).toBeGreaterThan(
        Math.max(
          ...exactOutputs.map((item) => view.messages.findIndex((message) => message.info.id === item.message.info.id)),
        ),
      )
      const responseB = persisted.find(
        (message) =>
          message.info.role === "assistant" && message.info.parentID === b.id && message.info.summary !== true,
      )
      expect(responseB?.info.role).toBe("assistant")
      expect(responseB?.info.role === "assistant" ? responseB.info.finish : undefined).toBe("stop")
      expect(responseB?.parts.some((part) => part.type === "text" && part.text === "G4 response B")).toBe(true)
      const bInputText = JSON.stringify(bInput?.messages)
      expect(bInputText).toContain("G4 external B")
      for (const output of exactOutputs) {
        expect(bInputText.indexOf(output.part.callID)).toBeLessThan(bInputText.indexOf("G4 external B"))
      }
    }),
  15_000,
)

it.instance(
  "G4 real producer binds payload-identical ordinary and command Subtasks under one M before B",
  () =>
    Effect.gen(function* () {
      const { llm } = yield* useServerConfig(providerCfg)
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const chat = yield* sessions.create({
        title: "G4 real producer",
        permission: [{ permission: "*", pattern: "*", action: "allow" }],
      })
      const owner = yield* sessions.updateMessage({
        id: MessageID.ascending(),
        sessionID: chat.id,
        role: "user",
        agent: "build",
        model: { ...ref, variant: "owner-variant" },
        time: { created: Date.now() },
      })
      const completedTask = yield* sessions.updatePart({
        id: PartID.ascending(),
        sessionID: chat.id,
        messageID: owner.id,
        type: "subtask",
        prompt: "payload-identical",
        description: "payload-identical",
        agent: "general",
        model: ref,
      })
      const errorTask = yield* sessions.updatePart({
        id: PartID.ascending(),
        sessionID: chat.id,
        messageID: owner.id,
        type: "subtask",
        prompt: "payload-identical",
        description: "payload-identical",
        agent: "general",
        model: ref,
        command: "delegated",
      })
      const b = yield* sessions.updateMessage({
        id: MessageID.ascending(),
        sessionID: chat.id,
        role: "user",
        agent: "build",
        model: { ...ref, variant: "later-variant" },
        time: { created: Date.now() + 1 },
      })
      yield* sessions.updatePart({
        id: PartID.ascending(),
        sessionID: chat.id,
        messageID: b.id,
        type: "text",
        text: "G4 real external B",
      })

      yield* llm.text("completed payload-identical output")
      yield* llm.error(400, { error: "payload-identical provider failure" })
      yield* llm.text("G4 real response B")
      const result = yield* prompt.loop({ sessionID: chat.id })
      expect(result.info.role).toBe("assistant")

      const persisted = yield* sessions.messages({ sessionID: chat.id })
      const outputs = persisted.flatMap((message) =>
        message.parts.flatMap((part) =>
          part.type === "tool" && part.serverProvenance?.type === "subtask-output" ? [{ message, part }] : [],
        ),
      )
      expect(outputs).toHaveLength(2)
      expect(
        outputs
          .map(
            (output) =>
              output.part.serverProvenance?.type === "subtask-output" && output.part.serverProvenance.taskPartID,
          )
          .toSorted(),
      ).toEqual([completedTask.id, errorTask.id].toSorted())
      expect(outputs.map((output) => output.part.state.status).toSorted()).toEqual(["completed", "error"])
      expect(
        outputs.every(
          (output) =>
            output.message.info.role === "assistant" &&
            output.message.info.parentID === owner.id &&
            output.message.info.providerID === ref.providerID &&
            output.message.info.variant === "owner-variant",
        ),
      ).toBe(true)
      const completedOutput = outputs.find(
        (output) =>
          output.part.serverProvenance?.type === "subtask-output" &&
          output.part.serverProvenance.taskPartID === completedTask.id,
      )
      const errorOutput = outputs.find(
        (output) =>
          output.part.serverProvenance?.type === "subtask-output" &&
          output.part.serverProvenance.taskPartID === errorTask.id,
      )
      expect(completedOutput?.message.info.role).toBe("assistant")
      expect(errorOutput?.message.info.role).toBe("assistant")
      if (completedOutput?.message.info.role !== "assistant" || errorOutput?.message.info.role !== "assistant") {
        return yield* Effect.die("missing exact assistant Subtask output")
      }
      expect(completedOutput.message.info.modelID).toBe(ref.modelID)
      expect(errorOutput.message.info.modelID).toBe(ref.modelID)

      const view = MessageV2.modelTurn(persisted)
      expect(view.messages.findIndex((message) => message.info.id === b.id)).toBeGreaterThan(
        Math.max(
          ...outputs.map((output) => view.messages.findIndex((message) => message.info.id === output.message.info.id)),
        ),
      )
      const responseB = persisted.find(
        (message) =>
          message.info.role === "assistant" && message.info.parentID === b.id && message.info.summary !== true,
      )
      expect(responseB?.parts.some((part) => part.type === "text" && part.text === "G4 real response B")).toBe(true)
      const bInput = JSON.stringify(
        (yield* llm.inputs).findLast((input) => JSON.stringify(input.messages).includes("G4 real external B"))
          ?.messages,
      )
      expect(bInput).toContain("G4 real external B")
      for (const output of outputs)
        expect(bInput.indexOf(output.part.callID)).toBeLessThan(bInput.indexOf("G4 real external B"))
    }),
  15_000,
)

it.instance("terminal assistant precedes the complete pending user cohort in provider input", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig(providerCfg)
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const chat = yield* sessions.create({ title: "Pinned" })

    const first = yield* user(chat.id, "root-user")
    yield* user(chat.id, "cohort-two")
    const third = yield* user(chat.id, "cohort-three")
    const prior: SessionV1.Assistant = {
      id: MessageID.ascending(),
      role: "assistant",
      parentID: first.id,
      sessionID: chat.id,
      mode: "build",
      agent: "build",
      cost: 0,
      path: { cwd: "/tmp", root: "/tmp" },
      tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
      modelID: ref.modelID,
      providerID: ref.providerID,
      time: { created: Date.now(), completed: Date.now() },
      finish: "stop",
    }
    yield* sessions.updateMessage(prior)
    yield* sessions.updatePart({
      id: PartID.ascending(),
      messageID: prior.id,
      sessionID: chat.id,
      type: "text",
      text: "predecessor-output",
    })
    yield* sessions.updatePart({
      id: PartID.ascending(),
      messageID: prior.id,
      sessionID: chat.id,
      type: "text",
      text: "predecessor-detail",
    })
    yield* llm.text("successor response")

    const result = yield* prompt.loop({ sessionID: chat.id })

    expect(result.info.role).toBe("assistant")
    if (result.info.role !== "assistant") throw new Error("expected successor assistant")
    expect(yield* llm.calls).toBe(1)
    const inputs = yield* llm.inputs
    const messages = inputs.at(-1)?.messages
    if (!Array.isArray(messages)) throw new Error("expected LLM messages")
    const tail = messages.slice(-3)
    expect(tail.map((message) => message.role)).toEqual(["assistant", "user", "user"])
    expect(tail[1]).toEqual({ role: "user", content: "cohort-two" })
    expect(tail[2]).toEqual({ role: "user", content: "cohort-three" })
    const serialized = JSON.stringify(messages)
    for (const text of ["root-user", "cohort-two", "cohort-three", "predecessor-output", "predecessor-detail"]) {
      expect(serialized.match(new RegExp(text, "g"))).toHaveLength(1)
    }
    expect(result.info.parentID).toBe(third.id)
  }),
)

it.instance("lifecycle commit fails with BusyError when loop running", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig(providerCfg)
    const prompt = yield* SessionPrompt.Service
    const run = yield* SessionLifecycle.Service
    const sessions = yield* Session.Service
    yield* llm.hang

    const chat = yield* sessions.create({})
    yield* user(chat.id, "hi")

    const fiber = yield* prompt.loop({ sessionID: chat.id }).pipe(Effect.forkChild)
    yield* llm.wait(1)
    yield* waitForBusy(chat.id)

    const exit = yield* run.commit(chat.id, Effect.void).pipe(Effect.exit)
    expect(Exit.isFailure(exit)).toBe(true)
    if (Exit.isFailure(exit)) {
      expect(Cause.squash(exit.cause)).toBeInstanceOf(Session.BusyError)
      expect(Cause.squash(exit.cause)).toMatchObject({ _tag: "SessionBusyError", sessionID: chat.id })
    }

    yield* prompt.cancel(chat.id)
    yield* Fiber.await(fiber)
  }),
)

noLLMServer.instance("lifecycle commit succeeds when idle", () =>
  Effect.gen(function* () {
    const run = yield* SessionLifecycle.Service
    const sessions = yield* Session.Service

    const chat = yield* sessions.create({})
    const exit = yield* run.commit(chat.id, Effect.void).pipe(Effect.exit)
    expect(Exit.isSuccess(exit)).toBe(true)
  }),
)

// Shell semantics

it.instance("shell rejects with BusyError when loop running", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig(providerCfg)
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const chat = yield* sessions.create({ title: "Pinned" })
    yield* llm.hang
    yield* user(chat.id, "hi")

    const fiber = yield* prompt.loop({ sessionID: chat.id }).pipe(Effect.forkChild)
    yield* llm.wait(1)
    yield* waitForBusy(chat.id)

    const exit = yield* prompt.shell({ sessionID: chat.id, agent: "build", command: "echo hi" }).pipe(Effect.exit)
    expect(Exit.isFailure(exit)).toBe(true)
    if (Exit.isFailure(exit)) {
      expect(Cause.squash(exit.cause)).toBeInstanceOf(Session.BusyError)
      expect(Cause.squash(exit.cause)).toMatchObject({ _tag: "SessionBusyError", sessionID: chat.id })
    }

    yield* prompt.cancel(chat.id)
    yield* Fiber.await(fiber)
  }),
)

unixNoLLMServer(
  "shell captures stdout and stderr in completed tool output",
  () =>
    Effect.gen(function* () {
      const { prompt, run, chat } = yield* boot()
      const result = yield* prompt.shell({
        sessionID: chat.id,
        agent: "build",
        command: "printf out && printf err >&2",
      })

      expect(result.info.role).toBe("assistant")
      const tool = completedTool(result.parts)
      if (!tool) return

      expect(tool.state.output).toContain("out")
      expect(tool.state.output).toContain("err")
      expect(tool.state.metadata.output).toContain("out")
      expect(tool.state.metadata.output).toContain("err")
      yield* run.commit(chat.id, Effect.void)
    }),
  { config: cfg },
)

unixNoLLMServer(
  "shell completes a fast command on the preferred shell",
  () =>
    Effect.gen(function* () {
      const { directory: dir } = yield* TestInstance
      const { prompt, run, chat } = yield* boot()
      const result = yield* prompt.shell({
        sessionID: chat.id,
        agent: "build",
        command: "pwd",
      })

      expect(result.info.role).toBe("assistant")
      const tool = completedTool(result.parts)
      if (!tool) return

      expect(tool.state.input.command).toBe("pwd")
      expect(tool.state.output).toContain(dir)
      expect(tool.state.metadata.output).toContain(dir)
      yield* run.commit(chat.id, Effect.void)
    }),
  { config: cfg },
)

unixNoLLMServer(
  "shell uses configured shell over env shell",
  () =>
    withSh(() =>
      Effect.gen(function* () {
        if (!(yield* hasBash)) return

        const { prompt, chat } = yield* boot()
        const result = yield* prompt.shell({
          sessionID: chat.id,
          agent: "build",
          command: "[[ 1 -eq 1 ]] && printf configured",
        })

        const tool = completedTool(result.parts)
        if (!tool) return
        expect(tool.state.output).toContain("configured")
      }),
    ),
  { config: { ...cfg, shell: "bash" } },
  30_000,
)

unixNoLLMServer(
  "shell commands can change directory after startup",
  () =>
    withSh(() =>
      Effect.gen(function* () {
        const { directory: dir } = yield* TestInstance
        const { prompt, run, chat } = yield* boot()
        const parent = path.dirname(dir)
        const result = yield* prompt.shell({
          sessionID: chat.id,
          agent: "build",
          command: "cd .. && pwd",
        })

        expect(result.info.role).toBe("assistant")
        const tool = completedTool(result.parts)
        if (!tool) return

        expect(tool.state.output).toContain(parent)
        expect(tool.state.metadata.output).toContain(parent)
        yield* run.commit(chat.id, Effect.void)
      }),
    ),
  { config: cfg },
)

unixNoLLMServer(
  "shell lists files from the project directory",
  () =>
    Effect.gen(function* () {
      const { directory: dir } = yield* TestInstance
      const { prompt, run, chat } = yield* boot()
      yield* writeText(path.join(dir, "README.md"), "# e2e\n")

      const result = yield* prompt.shell({
        sessionID: chat.id,
        agent: "build",
        command: "command ls",
      })

      expect(result.info.role).toBe("assistant")
      const tool = completedTool(result.parts)
      if (!tool) return

      expect(tool.state.input.command).toBe("command ls")
      expect(tool.state.output).toContain("README.md")
      expect(tool.state.metadata.output).toContain("README.md")
      yield* run.commit(chat.id, Effect.void)
    }),
  { config: cfg },
)

unixNoLLMServer(
  "shell captures stderr from a failing command",
  () =>
    Effect.gen(function* () {
      const { prompt, run, chat } = yield* boot()
      const result = yield* prompt.shell({
        sessionID: chat.id,
        agent: "build",
        command: "command -v __nonexistent_cmd_e2e__ || echo 'not found' >&2; exit 1",
      })

      expect(result.info.role).toBe("assistant")
      const tool = completedTool(result.parts)
      if (!tool) return

      expect(tool.state.output).toContain("not found")
      expect(tool.state.metadata.output).toContain("not found")
      yield* run.commit(chat.id, Effect.void)
    }),
  { config: cfg },
)

unixNoLLMServer(
  "shell updates running metadata before process exit",
  () =>
    withSh(() =>
      Effect.gen(function* () {
        const { prompt, chat } = yield* boot()

        const fiber = yield* prompt
          .shell({ sessionID: chat.id, agent: "build", command: "printf first && sleep 0.2 && printf second" })
          .pipe(Effect.forkChild)

        yield* pollWithTimeout(
          Effect.gen(function* () {
            const msgs = (yield* MessageV2.modelTurnEffect(chat.id)).messages
            const taskMsg = msgs.find((item) => item.info.role === "assistant")
            const tool = taskMsg ? toolPart(taskMsg.parts) : undefined
            if (tool?.state.status === "running" && tool.state.metadata?.output.includes("first")) return true
          }),
          "timed out waiting for running shell metadata",
        )

        const exit = yield* Fiber.await(fiber)
        expect(Exit.isSuccess(exit)).toBe(true)
      }),
    ),
  { config: cfg },
  30_000,
)

it.instance(
  "loop waits while shell runs and starts after shell exits",
  () =>
    Effect.gen(function* () {
      const { llm } = yield* useServerConfig(providerCfg)
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const chat = yield* sessions.create({
        title: "Pinned",
        permission: [{ permission: "*", pattern: "*", action: "allow" }],
      })
      yield* llm.text("after-shell")

      const sh = yield* prompt
        .shell({ sessionID: chat.id, agent: "build", command: "sleep 0.2" })
        .pipe(Effect.forkChild)
      yield* waitForBusy(chat.id)

      const loop = yield* prompt.loop({ sessionID: chat.id }).pipe(Effect.forkChild)
      yield* Effect.sleep(50)

      expect(yield* llm.calls).toBe(0)

      yield* Fiber.await(sh)
      const exit = yield* Fiber.await(loop)

      expect(Exit.isSuccess(exit)).toBe(true)
      if (Exit.isSuccess(exit)) {
        expect(exit.value.info.role).toBe("assistant")
        expect(exit.value.parts.some((part) => part.type === "text" && part.text === "after-shell")).toBe(true)
      }
      expect(yield* llm.calls).toBe(1)
    }),
  { git: true },
  10_000,
)

it.instance(
  "shell completion resumes queued loop callers",
  () =>
    Effect.gen(function* () {
      const { llm } = yield* useServerConfig(providerCfg)
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const chat = yield* sessions.create({
        title: "Pinned",
        permission: [{ permission: "*", pattern: "*", action: "allow" }],
      })
      yield* llm.text("done")

      const sh = yield* prompt
        .shell({ sessionID: chat.id, agent: "build", command: "sleep 0.2" })
        .pipe(Effect.forkChild)
      yield* waitForBusy(chat.id)

      const a = yield* prompt.loop({ sessionID: chat.id }).pipe(Effect.forkChild)
      const b = yield* prompt.loop({ sessionID: chat.id }).pipe(Effect.forkChild)
      yield* Effect.sleep(50)

      expect(yield* llm.calls).toBe(0)

      yield* Fiber.await(sh)
      const [ea, eb] = yield* Effect.all([Fiber.await(a), Fiber.await(b)])

      expect(Exit.isSuccess(ea)).toBe(true)
      expect(Exit.isSuccess(eb)).toBe(true)
      if (Exit.isSuccess(ea) && Exit.isSuccess(eb)) {
        expect(ea.value.info.id).toBe(eb.value.info.id)
        expect(ea.value.info.role).toBe("assistant")
      }
      expect(yield* llm.calls).toBe(1)
    }),
  { git: true },
  10_000,
)

unix(
  "command ! expansion uses configured shell over env shell",
  () =>
    withSh(() =>
      Effect.gen(function* () {
        if (!(yield* hasBash)) return
        const { llm } = yield* useServerConfig((url) => ({
          ...providerCfg(url),
          shell: "bash",
          command: {
            probe: {
              template: "Probe: !`[[ 1 -eq 1 ]] && printf configured`",
            },
          },
        }))

        const { prompt, chat } = yield* boot()
        yield* llm.text("done")

        const result = yield* prompt.command({
          sessionID: chat.id,
          command: "probe",
          arguments: "",
        })

        expect(result.info.role).toBe("assistant")
        const inputs = yield* llm.inputs
        expect(JSON.stringify(inputs.at(-1)?.messages)).toContain("configured")
      }),
    ),
  30_000,
)

unixNoLLMServer(
  "cancel interrupts shell and resolves cleanly",
  () =>
    withSh(() =>
      Effect.gen(function* () {
        const { prompt, run, chat } = yield* boot()
        const { directory: dir } = yield* TestInstance
        const afs = yield* FSUtil.Service
        const ready = path.join(dir, ".shell-ready")

        const sh = yield* prompt
          .shell({ sessionID: chat.id, agent: "build", command: ": > '.shell-ready'; sleep 30" })
          .pipe(Effect.forkChild)
        yield* pollWithTimeout(
          afs.existsSafe(ready).pipe(Effect.map((exists) => (exists ? (true as const) : undefined))),
          "shell never created readiness marker",
        )

        yield* prompt.cancel(chat.id)

        const status = yield* SessionStatus.Service
        expect((yield* status.get(chat.id)).type).toBe("idle")
        const busy = yield* run.commit(chat.id, Effect.void).pipe(Effect.exit)
        expect(Exit.isSuccess(busy)).toBe(true)

        const exit = yield* Fiber.await(sh)
        expect(Exit.isSuccess(exit)).toBe(true)
        if (Exit.isSuccess(exit)) {
          expect(exit.value.info.role).toBe("assistant")
          const tool = completedTool(exit.value.parts)
          if (tool) {
            expect(tool.state.output).toContain("User aborted the command")
          }
        }
      }),
    ),
  { git: true, config: cfg },
  30_000,
)

unixNoLLMServer(
  "cancel persists aborted shell result when shell ignores TERM",
  () =>
    withSh(() =>
      Effect.gen(function* () {
        const { prompt, chat } = yield* boot()
        const { directory: dir } = yield* TestInstance
        const afs = yield* FSUtil.Service
        const ready = path.join(dir, ".trap-ready")

        const sh = yield* prompt
          .shell({
            sessionID: chat.id,
            agent: "build",
            // Touch marker AFTER trap installs so the test waits for the actual
            // ignore-TERM state before cancelling; otherwise SIGTERM can arrive
            // before `trap` runs and the escalation path is never exercised.
            command: `trap '' TERM; touch "${ready}"; sleep 30`,
          })
          .pipe(Effect.forkChild)

        yield* Effect.gen(function* () {
          while (!(yield* afs.existsSafe(ready))) {
            yield* Effect.sleep(Duration.millis(10))
          }
        }).pipe(Effect.timeout(Duration.seconds(5)))

        yield* prompt.cancel(chat.id)

        const exit = yield* Fiber.await(sh)
        expect(Exit.isSuccess(exit)).toBe(true)
        if (Exit.isSuccess(exit)) {
          expect(exit.value.info.role).toBe("assistant")
          const tool = completedTool(exit.value.parts)
          if (tool) {
            expect(tool.state.output).toContain("User aborted the command")
          }
        }
      }),
    ),
  { git: true, config: cfg },
  30_000,
)

unix(
  "cancel finalizes interrupted bash tool output through normal truncation using abort cleanup",
  () =>
    Effect.gen(function* () {
      const { dir, llm } = yield* useServerConfig(providerCfg)
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const chat = yield* sessions.create({
        title: "Interrupted bash truncation",
        permission: [{ permission: "*", pattern: "*", action: "allow" }],
      })

      yield* prompt.prompt({
        sessionID: chat.id,
        agent: "build",
        noReply: true,
        parts: [{ type: "text", text: "run bash" }],
      })

      yield* llm.tool("bash", {
        command:
          'i=0; while [ "$i" -lt 4000 ]; do printf "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx %05d\\n" "$i"; i=$((i + 1)); done; printf truncation-ready; sleep 30',
        timeout: 30_000,
        workdir: path.resolve(dir),
      })

      const run = yield* prompt.loop({ sessionID: chat.id }).pipe(Effect.forkChild)
      yield* llm.wait(1)
      yield* pollWithTimeout(
        Effect.gen(function* () {
          const msgs = (yield* MessageV2.modelTurnEffect(chat.id)).messages
          const assistant = msgs.findLast((item) => item.info.role === "assistant")
          const tool = assistant ? toolPart(assistant.parts) : undefined
          if (tool?.state.status === "running" && tool.state.metadata?.output.includes("truncation-ready")) return true
        }),
        "timed out waiting for truncated shell output",
      )
      yield* prompt.cancel(chat.id)

      const exit = yield* Fiber.await(run)
      expect(Exit.isSuccess(exit)).toBe(true)
      if (Exit.isFailure(exit)) return

      const tool = errorTool(exit.value.parts)
      if (!tool) return

      expect(tool.state.error).toBe("Tool execution aborted")
      expect(tool.state.metadata?.interrupted).toBe(true)
      expect(tool.state.metadata?.output).toContain("truncation-ready")
    }),
  { git: true },
  30_000,
)

unixNoLLMServer(
  "cancel interrupts loop queued behind shell",
  () =>
    Effect.gen(function* () {
      const { prompt, chat } = yield* boot()
      const lifecycle = yield* SessionLifecycle.Service

      const sh = yield* prompt.shell({ sessionID: chat.id, agent: "build", command: "sleep 30" }).pipe(Effect.forkChild)
      yield* waitForBusy(chat.id)

      const loop = yield* prompt.loop({ sessionID: chat.id }).pipe(Effect.forkChild)
      yield* pollWithTimeout(
        lifecycle.successorPending(chat.id).pipe(Effect.map((pending) => (pending ? true : undefined))),
        "timed out waiting for queued loop admission",
      )

      yield* prompt.cancel(chat.id)

      const exit = yield* Fiber.await(loop)
      expect(Exit.isSuccess(exit)).toBe(true)
      if (Exit.isSuccess(exit)) {
        const tool = completedTool(exit.value.parts)
        expect(tool?.state.output).toContain("User aborted the command")
      }

      yield* Fiber.await(sh)
    }),
  { git: true, config: cfg },
  30_000,
)

unixNoLLMServer(
  "shell rejects when another shell is already running",
  () =>
    withSh(() =>
      Effect.gen(function* () {
        const { prompt, chat } = yield* boot()

        const a = yield* prompt
          .shell({ sessionID: chat.id, agent: "build", command: "sleep 30" })
          .pipe(Effect.forkChild)
        yield* waitForBusy(chat.id)

        const exit = yield* prompt.shell({ sessionID: chat.id, agent: "build", command: "echo hi" }).pipe(Effect.exit)
        expect(Exit.isFailure(exit)).toBe(true)
        if (Exit.isFailure(exit)) {
          expect(Cause.squash(exit.cause)).toBeInstanceOf(Session.BusyError)
        }

        yield* prompt.cancel(chat.id)
        yield* Fiber.await(a)
      }),
    ),
  { git: true, config: cfg },
  30_000,
)

// Abort signal propagation tests for inline tool execution

function hangUntilAborted(tool: { execute: (...args: any[]) => any }) {
  return Effect.gen(function* () {
    const ready = yield* Deferred.make<void>()
    const aborted = yield* Deferred.make<void>()
    const original = tool.execute
    tool.execute = (_args: any, ctx: any) => {
      ctx.abort.addEventListener("abort", () => succeedVoid(aborted), { once: true })
      if (ctx.abort.aborted) succeedVoid(aborted)
      succeedVoid(ready)
      return Effect.callback<never>(() => Effect.sync(() => succeedVoid(aborted)))
    }
    const restore = Effect.addFinalizer(() => Effect.sync(() => void (tool.execute = original)))
    return { ready, aborted, restore }
  })
}

noLLMServer.instance(
  "interrupt propagates abort signal to read tool via file part (text/plain)",
  () =>
    Effect.gen(function* () {
      const { directory: dir } = yield* TestInstance
      const registry = yield* ToolRegistry.Service
      const { read } = yield* registry.named()
      const { ready, restore } = yield* hangUntilAborted(read)
      yield* restore

      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const chat = yield* sessions.create({ title: "Abort Test" })

      const testFile = path.join(dir, "test.txt")
      yield* writeText(testFile, "hello world")

      const fiber = yield* prompt
        .prompt({
          sessionID: chat.id,
          agent: "build",
          parts: [
            { type: "text", text: "read this" },
            { type: "file", url: `file://${testFile}`, filename: "test.txt", mime: "text/plain" },
          ],
        })
        .pipe(Effect.forkChild)

      yield* awaitWithTimeout(Deferred.await(ready), "timed out waiting for read tool to start", "10 seconds")
      yield* prompt.cancel(chat.id)
      yield* Fiber.interrupt(fiber)
      const exit = yield* Fiber.await(fiber)
      expect(Exit.isFailure(exit)).toBe(true)
    }),
  { config: cfg },
  30_000,
)

noLLMServer.instance(
  "interrupt propagates abort signal to read tool via file part (directory)",
  () =>
    Effect.gen(function* () {
      const { directory: dir } = yield* TestInstance
      const registry = yield* ToolRegistry.Service
      const { read } = yield* registry.named()
      const { ready, restore } = yield* hangUntilAborted(read)
      yield* restore

      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const chat = yield* sessions.create({ title: "Abort Test" })

      const fiber = yield* prompt
        .prompt({
          sessionID: chat.id,
          agent: "build",
          parts: [
            { type: "text", text: "read this" },
            { type: "file", url: `file://${dir}`, filename: "dir", mime: "application/x-directory" },
          ],
        })
        .pipe(Effect.forkChild)

      yield* awaitWithTimeout(Deferred.await(ready), "timed out waiting for read tool to start", "10 seconds")
      yield* prompt.cancel(chat.id)
      yield* Fiber.interrupt(fiber)
      const exit = yield* Fiber.await(fiber)
      expect(Exit.isFailure(exit)).toBe(true)
    }),
  { config: cfg },
  30_000,
)

// Missing file handling

noLLMServer.instance(
  "does not fail the prompt when a file part is missing",
  () =>
    Effect.gen(function* () {
      const { directory: dir } = yield* TestInstance
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const session = yield* sessions.create({})

      const missing = path.join(dir, "does-not-exist.ts")
      const msg = yield* prompt.prompt({
        sessionID: session.id,
        agent: "build",
        noReply: true,
        parts: [
          { type: "text", text: "please review @does-not-exist.ts" },
          {
            type: "file",
            mime: "text/plain",
            url: `file://${missing}`,
            filename: "does-not-exist.ts",
          },
        ],
      })

      if (msg.info.role !== "user") throw new Error("expected user message")
      const hasFailure = msg.parts.some(
        (part) => part.type === "text" && part.synthetic && part.text.includes("Read tool failed to read"),
      )
      expect(hasFailure).toBe(true)

      yield* (yield* SessionLifecycle.Service).remove(session.id)
    }),
  { config: cfg },
)

noLLMServer.instance(
  "keeps stored part order stable when file resolution is async",
  () =>
    Effect.gen(function* () {
      const { directory: dir } = yield* TestInstance
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const session = yield* sessions.create({})

      const missing = path.join(dir, "still-missing.ts")
      const msg = yield* prompt.prompt({
        sessionID: session.id,
        agent: "build",
        noReply: true,
        parts: [
          {
            type: "file",
            mime: "text/plain",
            url: `file://${missing}`,
            filename: "still-missing.ts",
          },
          { type: "text", text: "after-file" },
        ],
      })

      if (msg.info.role !== "user") throw new Error("expected user message")

      const stored = yield* MessageV2.get({
        sessionID: session.id,
        messageID: msg.info.id,
      })
      const text = stored.parts.filter((part) => part.type === "text").map((part) => part.text)

      expect(text[0]?.startsWith("Called the Read tool with the following input:")).toBe(true)
      expect(text[1]?.includes("Read tool failed to read")).toBe(true)
      expect(text[2]).toBe("after-file")

      yield* (yield* SessionLifecycle.Service).remove(session.id)
    }),
  { config: cfg },
)

// Special characters in filenames

noLLMServer.instance(
  "handles filenames with # character",
  () =>
    Effect.gen(function* () {
      const { directory: dir } = yield* TestInstance
      yield* writeText(path.join(dir, "file#name.txt"), "special content\n")

      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const session = yield* sessions.create({})
      const parts = yield* prompt.resolvePromptParts("Read @file#name.txt")
      const fileParts = parts.filter((part) => part.type === "file")

      expect(fileParts.length).toBe(1)
      expect(fileParts[0].filename).toBe("file#name.txt")
      expect(fileParts[0].url).toContain("%23")

      const decodedPath = fileURLToPath(fileParts[0].url)
      expect(decodedPath).toBe(path.join(dir, "file#name.txt"))

      const message = yield* prompt.prompt({
        sessionID: session.id,
        parts,
        noReply: true,
      })
      const stored = yield* MessageV2.get({ sessionID: session.id, messageID: message.info.id })
      const textParts = stored.parts.filter((part) => part.type === "text")
      const hasContent = textParts.some((part) => part.text.includes("special content"))
      expect(hasContent).toBe(true)

      yield* (yield* SessionLifecycle.Service).remove(session.id)
    }),
  { git: true, config: cfg },
)

// Regression: empty assistant turn loop

it.instance("does not loop empty assistant turns for a simple reply", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig(providerCfg)
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const session = yield* sessions.create({ title: "Prompt regression" })

    yield* llm.text("packages/opencode/src/session/processor.ts")

    const result = yield* prompt.prompt({
      sessionID: session.id,
      agent: "build",
      parts: [{ type: "text", text: "Where is SessionProcessor?" }],
    })

    expect(result.info.role).toBe("assistant")
    expect(result.parts.some((part) => part.type === "text" && part.text.includes("processor.ts"))).toBe(true)

    const msgs = yield* sessions.messages({ sessionID: session.id })
    expect(msgs.filter((msg) => msg.info.role === "assistant")).toHaveLength(1)
    expect(yield* llm.calls).toBe(1)
  }),
)

it.instance("records aborted errors when prompt is cancelled mid-stream", () =>
  Effect.gen(function* () {
    const { llm } = yield* useServerConfig(providerCfg)
    const prompt = yield* SessionPrompt.Service
    const sessions = yield* Session.Service
    const session = yield* sessions.create({ title: "Prompt cancel regression" })

    yield* llm.hang

    const fiber = yield* prompt
      .prompt({
        sessionID: session.id,
        agent: "build",
        parts: [{ type: "text", text: "Cancel me" }],
      })
      .pipe(Effect.forkChild)

    yield* llm.wait(1)
    yield* waitForBusy(session.id)
    yield* prompt.cancel(session.id)

    const exit = yield* Fiber.await(fiber)
    expect(Exit.isSuccess(exit)).toBe(true)
    if (Exit.isSuccess(exit)) {
      expect(exit.value.info.role).toBe("assistant")
      if (exit.value.info.role === "assistant") {
        expect(exit.value.info.error?.name).toBe("MessageAbortedError")
      }
    }

    const msgs = yield* sessions.messages({ sessionID: session.id })
    const last = msgs.findLast((msg) => msg.info.role === "assistant")
    expect(last?.info.role).toBe("assistant")
    if (last?.info.role === "assistant") {
      expect(last.info.error?.name).toBe("MessageAbortedError")
    }
  }),
)

// Agent variant

noLLMServer.instance(
  "applies agent variant only when using agent model",
  () =>
    Effect.gen(function* () {
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const session = yield* sessions.create({})

      const other = yield* prompt.prompt({
        sessionID: session.id,
        agent: "build",
        model: { providerID: ProviderV2.ID.make("opencode"), modelID: ModelV2.ID.make("kimi-k2.5-free") },
        noReply: true,
        parts: [{ type: "text", text: "hello" }],
      })
      if (other.info.role !== "user") throw new Error("expected user message")
      expect(other.info.model.variant).toBeUndefined()

      const match = yield* prompt.prompt({
        sessionID: session.id,
        agent: "build",
        noReply: true,
        parts: [{ type: "text", text: "hello again" }],
      })
      if (match.info.role !== "user") throw new Error("expected user message")
      expect(match.info.model).toEqual({
        providerID: ProviderV2.ID.make("test"),
        modelID: ModelV2.ID.make("test-model"),
        variant: "xhigh",
      })
      expect(match.info.model.variant).toBe("xhigh")

      const override = yield* prompt.prompt({
        sessionID: session.id,
        agent: "build",
        noReply: true,
        variant: "high",
        parts: [{ type: "text", text: "hello third" }],
      })
      if (override.info.role !== "user") throw new Error("expected user message")
      expect(override.info.model.variant).toBe("high")

      yield* (yield* SessionLifecycle.Service).remove(session.id)
    }),
  {
    config: {
      ...cfg,
      provider: {
        ...cfg.provider,
        test: {
          ...cfg.provider.test,
          models: {
            "test-model": {
              ...cfg.provider.test.models["test-model"],
              variants: { xhigh: {}, high: {} },
            },
          },
        },
      },
      agent: {
        build: {
          model: "test/test-model",
          variant: "xhigh",
        },
      },
    },
  },
)

// Agent / command resolution errors

noLLMServer.instance(
  "unknown agent throws typed error",
  () =>
    Effect.gen(function* () {
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const session = yield* sessions.create({})
      const exit = yield* prompt
        .prompt({
          sessionID: session.id,
          agent: "nonexistent-agent-xyz",
          noReply: true,
          parts: [{ type: "text", text: "hello" }],
        })
        .pipe(Effect.exit)

      expect(Exit.isFailure(exit)).toBe(true)
      if (Exit.isFailure(exit)) {
        const err = Cause.squash(exit.cause)
        expect(err).not.toBeInstanceOf(TypeError)
        expect(NamedError.Unknown.isInstance(err)).toBe(true)
        if (NamedError.Unknown.isInstance(err)) {
          expect(err.data.message).toContain('Agent not found: "nonexistent-agent-xyz"')
        }
      }
    }),
  30_000,
)

noLLMServer.instance(
  "unknown agent error includes available agent names",
  () =>
    Effect.gen(function* () {
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const session = yield* sessions.create({})
      const exit = yield* prompt
        .prompt({
          sessionID: session.id,
          agent: "nonexistent-agent-xyz",
          noReply: true,
          parts: [{ type: "text", text: "hello" }],
        })
        .pipe(Effect.exit)

      expect(Exit.isFailure(exit)).toBe(true)
      if (Exit.isFailure(exit)) {
        const err = Cause.squash(exit.cause)
        expect(NamedError.Unknown.isInstance(err)).toBe(true)
        if (NamedError.Unknown.isInstance(err)) {
          expect(err.data.message).toContain("build")
        }
      }
    }),
  30_000,
)

noLLMServer.instance(
  "unknown command throws typed error with available names",
  () =>
    Effect.gen(function* () {
      const prompt = yield* SessionPrompt.Service
      const sessions = yield* Session.Service
      const session = yield* sessions.create({})
      const exit = yield* prompt
        .command({
          sessionID: session.id,
          command: "nonexistent-command-xyz",
          arguments: "",
        })
        .pipe(Effect.exit)

      expect(Exit.isFailure(exit)).toBe(true)
      if (Exit.isFailure(exit)) {
        const err = Cause.squash(exit.cause)
        expect(err).not.toBeInstanceOf(TypeError)
        expect(NamedError.Unknown.isInstance(err)).toBe(true)
        if (NamedError.Unknown.isInstance(err)) {
          expect(err.data.message).toContain('Command not found: "nonexistent-command-xyz"')
          expect(err.data.message).toContain("init")
        }
      }
    }),
  30_000,
)
