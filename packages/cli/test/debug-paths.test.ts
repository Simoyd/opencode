import { describe, expect, test } from "bun:test"
import fs from "node:fs/promises"
import os from "node:os"
import path from "node:path"
import { renderHelp } from "./fixture/help"

describe("debug paths command", () => {
  test("private debug display shows filesystem home without exposing internal home fields", async () => {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), "opencode-private-paths-"))
    try {
      const home = path.join(root, "os-home")
      const profile = path.join(root, "private")
      const result = await cli(["debug", "paths"], {
        OPENCODE_TEST_HOME: home, OPENCODE_AVALONIA_ENVIRONMENT_ROOT: profile,
      })
      expect({ exitCode: result.exitCode, stderr: result.stderr }).toEqual({ exitCode: 0, stderr: "" })
      const paths = Object.fromEntries(result.stdout.trim().split("\n").map((line) => line.trim().split(/\s+/, 2)))
      expect(paths).toMatchObject({ home, config: path.join(profile, "config"), data: path.join(profile, "data") })
      expect(paths).not.toHaveProperty("filesystemHome")
      expect(await Bun.file(path.join(profile, "state", "service-local.json")).exists()).toBe(false)
    } finally {
      await fs.rm(root, { recursive: true, force: true })
    }
  })

  test("is included in troubleshooting help", async () => {
    const [debug, paths] = await Promise.all([renderHelp(["debug", "--help"]), renderHelp(["debug", "paths", "--help"])])

    expect(debug.exitCode).toBe(0)
    expect(debug.stdout).toContain("paths")
    expect(debug.stdout).toContain("Show global paths (data, config, cache, state)")
    expect(paths.exitCode).toBe(0)
    expect(paths.stdout).toContain("opencode debug paths [flags]")
  })

  test("prints resolved global paths without starting a server", async () => {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), "opencode-debug-paths-"))

    try {
      const result = await cli(["debug", "paths"], {
        XDG_DATA_HOME: path.join(root, "data"),
        XDG_CONFIG_HOME: path.join(root, "config"),
        XDG_CACHE_HOME: path.join(root, "cache"),
        XDG_STATE_HOME: path.join(root, "state"),
      })
      const paths = Object.fromEntries(
        result.stdout
          .trim()
          .split("\n")
          .map((line) => line.trim().split(/\s+/, 2)),
      )

      expect({ exitCode: result.exitCode, stderr: result.stderr }).toEqual({ exitCode: 0, stderr: "" })
      expect(paths).toMatchObject({
        home: process.env.OPENCODE_TEST_HOME ?? os.homedir(),
        data: path.join(root, "data", "opencode"),
        config: path.join(root, "config", "opencode"),
        cache: path.join(root, "cache", "opencode"),
        state: path.join(root, "state", "opencode"),
        bin: path.join(root, "cache", "opencode", "bin"),
        log: path.join(root, "data", "opencode", "log"),
        repos: path.join(root, "data", "opencode", "repos"),
      })
      expect(paths.tmp).toBeTruthy()
      expect(await Bun.file(path.join(root, "state", "opencode", "service-local.json")).exists()).toBe(false)
    } finally {
      await fs.rm(root, { recursive: true, force: true })
    }
  })
})

async function cli(args: string[], env?: Record<string, string | undefined>) {
  const child = Bun.spawn([process.execPath, "run", path.join(import.meta.dir, "../src/index.ts"), ...args], {
    cwd: path.join(import.meta.dir, ".."),
    env: { ...process.env, OPENCODE_LOG_LEVEL: "ERROR", OPENCODE_CONFIG_DIR: undefined, OPENCODE_DB: undefined,
      OPENCODE_PLUGIN_META_FILE: undefined, OPENCODE_CONFIG: undefined, OPENCODE_CONFIG_CONTENT: undefined,
      OPENCODE_AUTH_CONTENT: undefined, ...env },
    stdout: "pipe",
    stderr: "pipe",
  })
  const [stdout, stderr, exitCode] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ])
  return { stdout, stderr, exitCode }
}
