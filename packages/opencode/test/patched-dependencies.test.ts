import { describe, expect, test } from "bun:test"
import path from "path"
import { createOpenAI } from "@ai-sdk/openai"
import type { LanguageModelV3StreamPart } from "@ai-sdk/provider"

// Bun applies a patch only to the exact `name@version` named in
// `patchedDependencies`. Bumping the dependency without regenerating the patch
// does not fail `bun install`; the patch just stops applying and the runtime
// silently loses whatever the patch fixed. This pins the two together for the
// packages that ship in the CLI.
const root = path.resolve(import.meta.dir, "../../..")
const workspaces = ["packages/opencode", "packages/core"]
const patched = (await Bun.file(path.join(root, "package.json")).json()).patchedDependencies as Record<string, string>

describe("patched dependencies", () => {
  for (const key of Object.keys(patched)) {
    const at = key.lastIndexOf("@")
    const name = key.slice(0, at)
    const version = key.slice(at + 1)

    test(`${key} matches the installed version`, async () => {
      expect(await Bun.file(path.join(root, patched[key])).exists()).toBe(true)
      for (const workspace of workspaces) {
        const file = Bun.file(path.join(root, workspace, "node_modules", name, "package.json"))
        if (!(await file.exists())) continue
        const installed = (await file.json()).version as string
        expect(installed, `${workspace} resolves ${name}@${installed}; patch is for ${version}`).toBe(version)
      }
    })
  }
})

describe("OpenAI service-tier patch", () => {
  for (const api of ["chat", "responses"] as const) {
    test.each(["flex", "priority"])(
      `${api} preserves explicit %s for a model outside the SDK allowlist`,
      async (tier) => {
        const requests: unknown[] = []
        const provider = createOpenAI({
          apiKey: "test-only",
          fetch: Object.assign(
            async (_url: RequestInfo | URL, init?: RequestInit) => {
              requests.push(JSON.parse(String(init?.body)))
              return new Response("data: [DONE]\n\n", { headers: { "content-type": "text/event-stream" } })
            },
            { preconnect: () => undefined },
          ),
        })
        const result = await provider[api]("gpt-6").doStream({
          prompt: [{ role: "user", content: [{ type: "text", text: "test" }] }],
          providerOptions: { openai: { serviceTier: tier } },
        })
        const starts: unknown[] = []
        await result.stream.pipeTo(
          new WritableStream<LanguageModelV3StreamPart>({
            write(part) {
              if (part.type === "stream-start") starts.push(part)
            },
          }),
        )
        expect(requests).toEqual([expect.objectContaining({ model: "gpt-6", service_tier: tier })])
        expect(starts).toEqual([expect.objectContaining({ warnings: [] })])
      },
    )
  }
})
