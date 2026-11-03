export * as PrivateProfileConfig from "./private-profile-config"

import { ConfigExperimental } from "@opencode/schema/config/experimental"
import { Effect, Schema } from "effect"
import { parse, type ParseError } from "jsonc-parser"
import fs from "node:fs/promises"
import path from "node:path"

const Config = Schema.Struct({
  experimental: Schema.optional(Schema.Struct({ avalonia: ConfigExperimental.Info.fields.avalonia })),
})
const decode = Schema.decodeUnknownSync(Config)

// This is a process permission, not a location setting. Do not initialize the
// layered Config service or inspect a workspace, ancestor, system or remote source.
export const read = Effect.fn("PrivateProfileConfig.read")(function* (root: string) {
  const values = yield* Effect.forEach(["opencode.json", "opencode.jsonc"], (name) =>
    Effect.tryPromise({
      try: async () => {
        const text = await fs.readFile(path.join(root, "config", name), "utf8").catch((error: NodeJS.ErrnoException) => {
          if (error.code === "ENOENT") return undefined
          throw error
        })
        if (text === undefined) return undefined
        const errors: ParseError[] = []
        const input: unknown = parse(text, errors, { allowTrailingComma: true })
        if (errors.length) throw new Error()
        return decode(input).experimental?.avalonia?.native_api_access
      },
      // Parser/IO errors may contain profile contents. Preserve neither raw input
      // nor inner errors in the startup diagnostic.
      catch: () => new Error(`Invalid private-profile ${name}: cannot determine native API access permission`),
    }),
  )
  return values.findLast((value) => value !== undefined) ?? false
})
