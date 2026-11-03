import { expect, test } from "bun:test"
import { Effect } from "effect"
import { withEnv } from "../../core/test/fixture/env"
import { tmpdir } from "../../core/test/fixture/tmpdir"
import path from "node:path"
import { PrivateProfile } from "../src/services/private-profile"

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
