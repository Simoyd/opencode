import { expect } from "bun:test"
import { Effect } from "effect"
import { ChildProcess } from "effect/process"
import { AppProcess } from "@opencode/util/process"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { SidecarEnvironment } from "@opencode/util/sidecar-environment"
import { ClaudeIO } from "../src/plugin/provider/claude-agent/claude/io"
import { withEnv } from "./fixture/env"
import { testEffect } from "./lib/effect"

const it = testEffect(LayerNode.compile(AppProcess.node))
const owned = {
  OPENCODE_AVALONIA_ENVIRONMENT_ROOT: "/synthetic/private",
  OPENCODE_PASSWORD: "synthetic-owned-password",
  OPENCODE_SERVER_PASSWORD: "synthetic-legacy-password",
  OPENCODE_SERVER_USERNAME: "opencode",
  OPENCODE_CONFIG_CONTENT: "{}",
  OPENCODE_DB: "/synthetic/db",
  OPENCODE_PURE: "1",
  OPENCODE_EXPERIMENTAL_FIXTURE: "1",
}

it.live("private child, tool, PTY and Claude environment boundary removes controls, not user environment", () =>
  withEnv(owned, () => Effect.gen(function* () {
    const ordinary = { HOME: process.env.HOME!, XDG_CONFIG_HOME: process.env.XDG_CONFIG_HOME!,
      OPENAI_API_KEY: "synthetic-provider-value", USER_TOOL_SETTING: "preserved" }
    const filtered = SidecarEnvironment.userToolEnv(owned, ordinary)
    expect(filtered).toEqual(ordinary)
    const claude = ClaudeIO.real.env()
    for (const key of Object.keys(owned)) expect(claude[key]).toBeUndefined()
    expect(claude.HOME).toBe(process.env.HOME)
    expect(claude.XDG_CONFIG_HOME).toBe(process.env.XDG_CONFIG_HOME)
    const processService = yield* AppProcess.Service
    const result = yield* processService.run(ChildProcess.make(process.execPath, ["-e",
      `const owned=${JSON.stringify(Object.keys(owned))}; console.log(JSON.stringify({clean:owned.every(k=>process.env[k]===undefined), ordinary:Object.fromEntries(${JSON.stringify(Object.keys(ordinary))}.map(k=>[k,process.env[k]]))}))`,
    ], { env: ordinary, extendEnv: true }))
    expect(result.exitCode).toBe(0)
    expect(JSON.parse(result.stdout.toString())).toEqual({ clean: true, ordinary })
  })),
)
