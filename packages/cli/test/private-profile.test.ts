import { expect, test } from "bun:test"
import { Effect, Exit } from "effect"
import { SidecarEnvironment } from "@opencode/util/sidecar-environment"
import { withEnv } from "../../core/test/fixture/env"
import { tmpdir } from "../../core/test/fixture/tmpdir"
import path from "node:path"
import { PrivateProfile } from "../src/services/private-profile"
import { databasePath } from "../src/database-path"
import { isolatedEnv } from "./fixture/environment"

test("private lifetime lock and database resolve from the same isolated profile, independent of channel", async () => {
  await using directory = await tmpdir()
  await Effect.runPromise(withEnv({
    OPENCODE_AVALONIA_ENVIRONMENT_ROOT: directory.path,
    OPENCODE_AVALONIA_NATIVE_API_MODE: undefined,
    OPENCODE_AVALONIA_NATIVE_SOURCE: "a".repeat(40),
    OPENCODE_AVALONIA_NATIVE_SHA256: "b".repeat(64),
    OPENCODE_AVALONIA_NATIVE_RID: "fixture-rid",
    OPENCODE_CONFIG_DIR: undefined, OPENCODE_DB: undefined, OPENCODE_PLUGIN_META_FILE: undefined,
    OPENCODE_CONFIG: undefined, OPENCODE_CONFIG_CONTENT: undefined, OPENCODE_AUTH_CONTENT: undefined,
  }, () => Effect.gen(function* () {
    const paths = SidecarEnvironment.isolatedPaths()!
    expect(databasePath(paths.data)).toBe(path.join(directory.path, "data", "opencode-v2.db"))
    yield* Effect.gen(function* () {
      expect(yield* PrivateProfile.acquire()).toMatchObject({ helper: false })
      expect(yield* Effect.promise(() => Bun.file(path.join(paths.state, "native-owner.sqlite")).exists())).toBe(true)
      expect(Exit.isFailure(yield* PrivateProfile.acquire().pipe(Effect.scoped, Effect.exit))).toBe(true)
    }).pipe(Effect.scoped)
    expect(yield* PrivateProfile.acquire()).toMatchObject({ helper: false })
  }).pipe(Effect.scoped)))
  // Global captures its paths at module load, as it does in the real CLI process.
  const child = Bun.spawn([process.execPath, "--eval", `
    import { Global } from "@opencode/util/global";
    import { databasePath } from "./src/database-path";
    console.log(JSON.stringify({ data: Global.Path.data, database: databasePath(Global.Path.data) }));
  `], {
    cwd: path.resolve(import.meta.dir, ".."), stdout: "pipe", stderr: "pipe",
    env: isolatedEnv(directory.path, {
      OPENCODE_AVALONIA_ENVIRONMENT_ROOT: directory.path,
      OPENCODE_CONFIG_DIR: undefined, OPENCODE_DB: undefined, OPENCODE_CONFIG_CONTENT: undefined,
      OPENCODE_CONFIG: undefined, OPENCODE_PLUGIN_META_FILE: undefined, OPENCODE_AUTH_CONTENT: undefined,
    }),
  })
  try {
    const [code, output, error] = await Promise.all([child.exited, new Response(child.stdout).text(), new Response(child.stderr).text()])
    expect(error).toBe("")
    expect(code).toBe(0)
    expect(JSON.parse(output)).toEqual({ data: path.join(directory.path, "data"), database: path.join(directory.path, "data", "opencode-v2.db") })
  } finally { child.kill(); await child.exited }
})

const cases = [
  { url: "http://127.0.0.1:80/", valid: true },
  { url: "http://localhost:80/", valid: true },
  { url: "http://[::1]:80/", valid: true },
  { url: "http://127.0.0.1:12345/", valid: true },
  { url: "http://127.0.0.1/", valid: false },
  { url: "http://localhost/", valid: false },
  { url: "http://[::1]/", valid: false },
  { url: "http://127.0.0.1:0/", valid: false },
  { url: "https://127.0.0.1:12345/", valid: false },
  { url: "http://example.invalid:12345/", valid: false },
  { url: "http://user:password@127.0.0.1:12345/", valid: false },
  { url: "http://127.0.0.1:12345/path", valid: false },
  { url: "http://127.0.0.1:12345/?query=true", valid: false },
  { url: "http://127.0.0.1:12345/#fragment", valid: false },
]

for (const entry of cases) {
  test(`private registration validates explicit loopback port: ${entry.url}`, async () => {
    await using directory = await tmpdir()
    await Bun.write(path.join(directory.path, "config/opencode.json"), JSON.stringify({
      experimental: { avalonia: { native_api_access: true } },
    }))
    await Effect.runPromise(withEnv({
      OPENCODE_AVALONIA_ENVIRONMENT_ROOT: directory.path,
      OPENCODE_AVALONIA_NATIVE_API_MODE: undefined,
      OPENCODE_AVALONIA_NATIVE_SOURCE: "a".repeat(40),
      OPENCODE_AVALONIA_NATIVE_SHA256: "b".repeat(64),
      OPENCODE_AVALONIA_NATIVE_RID: "fixture-rid",
    }, () => Effect.gen(function* () {
      const owner = yield* PrivateProfile.acquire()
      if (!owner || !("publish" in owner) || !owner.publish) throw new Error("Missing fixture ownership")
      const publish = owner.publish
      const input = { url: entry.url, id: "fixture", pid: process.pid, version: "fixture", password: "synthetic-only" }
      if (entry.valid) expect(publish(input).url).toBe(entry.url)
      else expect(() => publish(input)).toThrow()
    }).pipe(Effect.scoped)))
  })
}
