import { expect, test } from "bun:test"
import { Effect } from "effect"
import { parse } from "jsonc-parser"
import path from "node:path"
import fs from "node:fs/promises"
import { tmpdir } from "../../core/test/fixture/tmpdir"
import { withEnv } from "../../core/test/fixture/env"
import { ConfigNormalize } from "../../core/src/config/normalize"
import { PrivateProfileConfig } from "../src/services/private-profile-config"
import { writePluginConfig } from "../src/commands/handlers/plugin/add"
import { removePluginConfig } from "../src/commands/handlers/plugin/remove"

const enabled = '{"experimental":{"avalonia":{"native_api_access":true}}}'
const disabled = '{"experimental":{"avalonia":{"native_api_access":false}}}'

for (const entry of [
  { name: "missing", expected: false },
  { name: "absent property", json: '{"experimental":{"todo":true}}', expected: false },
  { name: "enabled JSON", json: enabled, expected: true },
  { name: "disabled JSON", json: disabled, expected: false },
  { name: "enabled JSONC", jsonc: '// permission\n{"experimental":{"avalonia":{"native_api_access":true,},},}', expected: true },
  { name: "JSONC disables JSON", json: enabled, jsonc: disabled, expected: false },
  { name: "JSONC enables JSON", json: disabled, jsonc: enabled, expected: true },
  { name: "JSONC omission preserves JSON", json: enabled, jsonc: '{"experimental":{"todo":true}}', expected: true },
  { name: "unrelated private-looking values are not logged or rewritten", json: '{"providers":{"fixture":{"secret":"fixture-only"}},"experimental":{"avalonia":{"native_api_access":true}}}', expected: true },
] as const) {
  test(`private profile access: ${entry.name}`, async () => {
    await using directory = await tmpdir()
    const json = "json" in entry ? entry.json : undefined
    const jsonc = "jsonc" in entry ? entry.jsonc : undefined
    if (json !== undefined) await Bun.write(path.join(directory.path, "config/opencode.json"), json)
    if (jsonc !== undefined) await Bun.write(path.join(directory.path, "config/opencode.jsonc"), jsonc)
    expect(await Effect.runPromise(PrivateProfileConfig.read(directory.path))).toBe(entry.expected)
    if (json !== undefined) expect(await Bun.file(path.join(directory.path, "config/opencode.json")).text()).toBe(json)
    if (jsonc !== undefined) expect(await Bun.file(path.join(directory.path, "config/opencode.jsonc")).text()).toBe(jsonc)
  })
}

for (const value of ["true", 1, null, [], {}]) {
  test(`invalid permission cannot fall back to lower true: ${JSON.stringify(value)}`, async () => {
    await using directory = await tmpdir()
    await Bun.write(path.join(directory.path, "config/opencode.json"), enabled)
    await Bun.write(path.join(directory.path, "config/opencode.jsonc"), JSON.stringify({
      secret: "must-not-appear", experimental: { avalonia: { native_api_access: value } },
    }))
    await expect(Effect.runPromise(PrivateProfileConfig.read(directory.path)))
      .rejects.toThrow("Invalid private-profile opencode.jsonc: cannot determine native API access permission")
  })
}

for (const text of ['{"secret":"must-not-appear",', '[]', 'null', '{"experimental":null}', '{"experimental":{"avalonia":true}}']) {
  test(`invalid config structure is rejected without content: ${text.length}`, async () => {
    await using directory = await tmpdir()
    await Bun.write(path.join(directory.path, "config/opencode.json"), text)
    const error = await Effect.runPromise(PrivateProfileConfig.read(directory.path)).then(() => undefined, (error: Error) => error)
    expect(error).toBeDefined()
    expect(String(error)).not.toContain("must-not-appear")
    expect(String(error)).toContain("cannot determine native API access permission")
  })
}

test("only the explicit profile directory can grant access, not environment or project config", async () => {
  await using directory = await tmpdir()
  await Bun.write(path.join(directory.path, "opencode.json"), enabled)
  await Bun.write(path.join(directory.path, ".opencode/opencode.jsonc"), enabled)
  await Bun.write(path.join(directory.path, "unrelated-config/opencode.json"), enabled)
  await Effect.runPromise(withEnv({
    OPENCODE_AVALONIA_NATIVE_API_ACCESS: "1",
    OPENCODE_CONFIG_DIR: path.join(directory.path, "unrelated-config"),
    OPENCODE_CONFIG_CONTENT: enabled,
  }, () => Effect.gen(function* () {
    expect(yield* PrivateProfileConfig.read(directory.path)).toBe(false)
  })))
})

test("an unreadable higher-priority config does not fall back to an enabling value", async () => {
  await using directory = await tmpdir()
  await Bun.write(path.join(directory.path, "config/opencode.json"), enabled)
  // A directory at the file path gives a deterministic IO failure even as root.
  await fs.mkdir(path.join(directory.path, "config/opencode.jsonc"))
  await expect(Effect.runPromise(PrivateProfileConfig.read(directory.path)))
    .rejects.toThrow("cannot determine native API access permission")
})

test("native schema normalization and ordinary writers preserve the documented extension", async () => {
  await using directory = await tmpdir()
  const file = path.join(directory.path, "opencode.jsonc")
  const source = '// retained comment\n{"experimental":{"avalonia":{"native_api_access":true}},"model":"fixture/model"}\n'
  await Bun.write(file, source)
  const normalized = ConfigNormalize.normalize(JSON.parse(enabled))
  if (normalized.type !== "normalized") throw new Error("Fixture did not normalize")
  expect(normalized.encoded.experimental).toEqual({ avalonia: { native_api_access: true } })
  await writePluginConfig(file, "fixture-plugin")
  await removePluginConfig(file, "fixture-plugin")
  const result = await Bun.file(file).text()
  expect(result).toContain('// retained comment')
  expect(parse(result).experimental).toEqual({ avalonia: { native_api_access: true } })
  expect(parse(result).model).toBe("fixture/model")
})
