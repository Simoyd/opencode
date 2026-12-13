import { expect } from "bun:test"
import fs from "node:fs/promises"
import path from "node:path"
import { Effect, Option } from "effect"
import { ServerAuth } from "../src/auth"
import { ServerFetch } from "../src/fetch"
import { tmpdir } from "../../core/test/fixture/tmpdir"
import { withEnv } from "../../core/test/fixture/env"
import { it } from "../../core/test/lib/effect"
import { serveRoutes } from "./fixture/routes"

const options = {
  database: { path: ":memory:" },
  config: { project: false },
  models: { fetch: false },
  fs: { filewatcher: false },
} as const

it.live("private native services accept only the owned Basic header, never alternate credentials", () =>
  Effect.gen(function* () {
    const root = yield* Effect.acquireDisposable(Effect.promise(() => tmpdir("private-auth-")))
    yield* withEnv({ OPENCODE_AVALONIA_ENVIRONMENT_ROOT: root.path, OPENCODE_CONFIG_CONTENT: undefined }, () =>
      Effect.gen(function* () {
        const password = "synthetic-private-auth"
        const token = ServerAuth.issueSession({ username: "opencode", password: Option.some(password) })!
        const header = `Basic ${btoa(`opencode:${password}`)}`
        const handler = yield* ServerFetch.make({ ...options, password })
        const request = (route: string, headers?: Record<string, string>, method = "GET") =>
          Effect.promise(() => handler(new Request(`http://localhost:12345${route}`, { headers, method })))
        const pair = yield* request("/api/pair", { authorization: header }, "POST")
        expect(pair.status).toBe(200)
        const code = (yield* Effect.promise(() => pair.json())) as { code: string }
        for (const [route, headers] of [
          ["/api/info", {}],
          [`/api/info?auth_token=${encodeURIComponent(btoa(`opencode:${password}`))}`, {}],
          ["/api/info", { cookie: `opencode_session_12345=${token}` }],
          ["/api/info", { authorization: `Basic ${btoa(`opencode:${token}`)}` }],
          ["/api/pty/pty_missing/connect?ticket=synthetic", {}],
          ["/api/experimental/persistent-pty/pty_missing/connect?ticket=synthetic", {}],
          ["/api/experimental/client-mcp?ticket=synthetic", {}],
          [`/auth/connect/${code.code}`, {}],
        ] as const) {
          expect((yield* request(route, headers)).status).toBe(401)
        }
        expect((yield* request("/api/info", { authorization: header })).status).toBe(200)
      }).pipe(Effect.scoped),
    )
  }),
)

it.live("pure native services exclude external plugin discovery and retain builtins", () =>
  Effect.gen(function* () {
    const root = yield* Effect.acquireDisposable(Effect.promise(() => tmpdir("pure-plugins-")))
    const plugins = path.join(root.path, "plugins")
    const marker = path.join(root.path, "discovered")
    yield* Effect.promise(async () => {
      await fs.mkdir(plugins)
      await fs.writeFile(path.join(plugins, "probe.ts"),
        `import fs from "node:fs"; fs.writeFileSync(${JSON.stringify(marker)}, "discovered"); export default {};`)
    })
    for (const externalPlugins of [false, true]) {
      yield* Effect.gen(function* () {
        const server = yield* serveRoutes({
          ...options, config: { directory: root.path, project: false }, experimental: { externalPlugins },
        })
        // Catalog endpoints are snapshots. Only the fixture waits for its Location's plugins.
        yield* server.pluginsLoaded(root.path)
        const agents = yield* Effect.promise(() => server.handler(new Request("http://localhost/api/agent", {
          headers: { "x-opencode-directory": root.path },
        })))
        expect(agents.status).toBe(200)
        const response = yield* Effect.promise(() => server.handler(new Request("http://localhost/api/plugin", {
          headers: { "x-opencode-directory": root.path },
        })))
        expect(response.status).toBe(200)
        const body = (yield* Effect.promise(() => response.json())) as { data: { source?: { type: string } }[] }
        expect(body.data.some((plugin) => plugin.source?.type === "builtin")).toBe(true)
        expect(yield* Effect.promise(() => Bun.file(marker).exists())).toBe(externalPlugins)
      }).pipe(Effect.scoped)
    }
  }),
)
