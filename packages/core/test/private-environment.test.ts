import { expect, test } from "bun:test"
import path from "path"
import { tmpdir } from "./fixture/tmpdir"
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

test("private and ordinary homes keep filesystem expansion and tool environment separate from implicit defaults", async () => {
  await using tmp = await tmpdir()
  const home = path.join(tmp.path, "os-home")
  const profile = path.join(tmp.path, "private")
  for (const privateMode of [false, true]) {
    const env = {
      ...process.env,
      OPENCODE_TEST_HOME: home,
      OPENCODE_AVALONIA_ENVIRONMENT_ROOT: privateMode ? profile : undefined,
      OPENCODE_CONFIG_DIR: undefined, OPENCODE_DB: undefined, OPENCODE_PLUGIN_META_FILE: undefined,
      OPENCODE_CONFIG: undefined, OPENCODE_CONFIG_CONTENT: undefined, OPENCODE_AUTH_CONTENT: undefined,
    }
    const child = Bun.spawn({
      cmd: [process.execPath, "-e", `
        import { Global } from "@opencode/util/global"
        import { FileAccess } from "@opencode/core/file-access"
        console.log(JSON.stringify({ filesystem: Global.Path.filesystemHome, discovery: Global.Path.home,
          config: Global.Path.config, file: FileAccess.resolvePath("/workspace", "~/docs/file.txt"),
          directory: FileAccess.resolvePath("/workspace", "~"),
          ordinary: [process.env.HOME, process.env.XDG_CONFIG_HOME] }))
      `],
      cwd: path.join(import.meta.dir, ".."), env, stdout: "pipe", stderr: "pipe",
    })
    const [stdout, stderr, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited])
    expect(code, stderr).toBe(0)
    const result = JSON.parse(stdout)
    expect(result).toMatchObject({
      filesystem: home, discovery: privateMode ? path.join(profile, "config") : home,
      file: path.join(home, "docs/file.txt"), directory: home,
      ordinary: [process.env.HOME, process.env.XDG_CONFIG_HOME],
    })
    if (privateMode) expect(result.config).toBe(path.join(profile, "config"))
  }
})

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
