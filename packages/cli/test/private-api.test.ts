import { NodeServices } from "@effect/platform-node"
import { Global } from "@opencode/util/global"
import { expect, test } from "bun:test"
import { ConfigProvider, Effect, Exit, Option } from "effect"
import { Command } from "effect/cli"
import path from "node:path"
import { tmpdir } from "../../core/test/fixture/tmpdir"
import { Commands, Server } from "../src/commands/commands"
import api from "../src/commands/handlers/api"
import { OPENCODE_VERSION } from "../src/version"
import { isolatedEnv } from "./fixture/environment"

test("private API rejects parsed authority escapes and header aliases before sending requests", async () => {
  await using dir = await tmpdir()
  const escaped: string[] = []
  const requests: string[] = []
  const overridden: boolean[] = []
  const other = Bun.serve({
    hostname: "127.0.0.1", port: 0,
    fetch(request) {
      escaped.push(request.headers.has("authorization") ? "credentialed" : "anonymous")
      return new Response(null)
    },
  })
  const server = Bun.serve({
    hostname: "127.0.0.1", port: 0,
    fetch(request) {
      const url = new URL(request.url)
      if (url.pathname === "/api/info") return Response.json({ version: OPENCODE_VERSION, pid: process.pid, urls: [] })
      requests.push(url.pathname)
      overridden.push(request.headers.get("authorization") === "synthetic-override")
      if (url.pathname === "/redirect") return Response.redirect(other.url)
      return new Response(null)
    },
  })
  const command = Commands.commands.api.spec.pipe(Command.withHandler(api))
  try {
    await Effect.runPromise(Effect.gen(function* () {
      // These are real post-parse handler inputs, including the values a wizard
      // can generate without passing through a parent's raw-token validator.
      for (const target of [`//${other.url.host}/escape`, `/\\${other.url.host}/escape`, `/\t/${other.url.host}/escape`]) {
        const result = yield* Effect.exit(api({ request: ["GET", target], header: [], param: Option.none(), data: Option.none() }))
        expect(Exit.isFailure(result)).toBe(true)
      }
      for (const flags of [["--H=Authorization:synthetic-override"], ["--header=Host:synthetic.invalid"], ["-H", "Authorization:synthetic-override"]]) {
        const result = yield* Effect.exit(Command.runWith(command, { version: OPENCODE_VERSION, renderErrors: false })(["--server", server.url.toString(), "GET", "/probe", ...flags]))
        expect(Exit.isFailure(result)).toBe(true)
      }
      expect(requests).toEqual([])
      expect(escaped).toEqual([])
      yield* api({ request: ["GET", "/probe"], header: [], param: Option.none(), data: Option.none() })
      expect(requests).toEqual(["/probe"])
      const redirect = yield* Effect.exit(api({ request: ["GET", "/redirect"], header: [], param: Option.none(), data: Option.none() }))
      expect(Exit.isFailure(redirect)).toBe(true)
      expect(escaped).toEqual([])
    }).pipe(
      Effect.provideService(Server, Option.some(server.url.toString())),
      Effect.provide(ConfigProvider.layer(ConfigProvider.fromUnknown({
        OPENCODE_AVALONIA_ENVIRONMENT_ROOT: dir.path, OPENCODE_PASSWORD: "synthetic-private-api",
      }))),
      Effect.provide(Global.layerWith({ config: dir.path, state: dir.path })),
      Effect.provide(NodeServices.layer),
      Effect.scoped,
    ))
    // Nonprivate CLI keeps upstream header/URL/redirect behavior. These also
    // establish that the alias spellings reached the handler, not a parse error.
    await Effect.runPromise(Effect.gen(function* () {
      for (const flags of [["--H=Authorization:synthetic-override"], ["-H", "Authorization:synthetic-override"]]) {
        yield* Command.runWith(command, { version: OPENCODE_VERSION, renderErrors: false })(["--server", server.url.toString(), "GET", "/probe", ...flags])
      }
      expect(overridden.slice(-2)).toEqual([true, true])
      yield* api({ request: ["GET", `//${other.url.host}/escape`], header: [], param: Option.none(), data: Option.none() })
      expect(escaped).toEqual(["credentialed"])
      yield* api({ request: ["GET", "/redirect"], header: [], param: Option.none(), data: Option.none() })
      expect(escaped.length).toBe(2)
    }).pipe(
      Effect.provideService(Server, Option.some(server.url.toString())),
      Effect.provide(ConfigProvider.layer(ConfigProvider.fromUnknown({ OPENCODE_PASSWORD: "synthetic-private-api" }))),
      Effect.provide(Global.layerWith({ config: dir.path, state: dir.path })),
      Effect.provide(NodeServices.layer),
      Effect.scoped,
    ))
  } finally {
    await server.stop(true)
    await other.stop(true)
  }
})

test("private native CLI excludes wizard generation including the negated action spelling", async () => {
  await using dir = await tmpdir()
  for (const flag of ["--wizard", "--wizard=true", "--no-wizard"]) {
    const child = Bun.spawn([process.execPath, "run", "src/index.ts", "api", flag], {
      cwd: path.resolve(import.meta.dir, ".."),
      env: isolatedEnv(dir.path, {
        OPENCODE_AVALONIA_ENVIRONMENT_ROOT: dir.path, OPENCODE_CONFIG_PROJECT_DISABLE: "true",
        OPENCODE_CONFIG_DIR: undefined, OPENCODE_DB: undefined, OPENCODE_CONFIG_CONTENT: undefined,
      }),
      stdin: "ignore", stdout: "pipe", stderr: "pipe",
    })
    try {
      const [code, stdout, stderr] = await Promise.all([child.exited, new Response(child.stdout).text(), new Response(child.stderr).text()])
      expect(code).not.toBe(0)
      expect(stdout).not.toContain("Command wizard")
      expect(stderr).toContain(`Unrecognized flag: ${flag.split("=")[0]}`)
    } finally {
      child.kill()
      await child.exited
    }
  }
}, 30_000)
