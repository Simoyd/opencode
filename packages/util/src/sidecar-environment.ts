export * as SidecarEnvironment from "./sidecar-environment.js"

import path from "node:path"

const rootKey = "OPENCODE_AVALONIA_ENVIRONMENT_ROOT"
const conflicts = [
  "OPENCODE_CONFIG_DIR",
  "OPENCODE_DB",
  "OPENCODE_PLUGIN_META_FILE",
  "OPENCODE_CONFIG",
  "OPENCODE_CONFIG_CONTENT",
  "OPENCODE_AUTH_CONTENT",
] as const

const scrub = new Set([
  ...conflicts,
  "OPENCODE_AUTO_SHARE",
  "OPENCODE_CLIENT",
  "OPENCODE_DISABLE_CHANNEL_DB",
  "OPENCODE_EXPERIMENTAL",
  "OPENCODE_PERMISSION",
  "OPENCODE_PURE",
  "OPENCODE_PASSWORD",
  "OPENCODE_SERVER_PASSWORD",
  "OPENCODE_SERVER_USERNAME",
  "OPENCODE_TUI_CONFIG",
  "OPENCODE_WORKSPACE_ID",
  "OPENCODE_PTY_HANDOFF",
])

export function isolatedRoot(env: NodeJS.ProcessEnv = process.env) {
  return value(env, rootKey) || undefined
}

function value(env: NodeJS.ProcessEnv, key: string) {
  if (process.platform !== "win32") return env[key]
  const name = Object.keys(env).find((name) => name.toUpperCase() === key)
  return name === undefined ? undefined : env[name]
}

export function isolatedPaths() {
  const root = isolatedRoot()
  if (!root) return
  if (!path.isAbsolute(root)) throw new Error(`${rootKey} must be absolute`)
  const present = conflicts.filter((key) => value(process.env, key) !== undefined)
  if (present.length) throw new Error(`${rootKey} cannot be combined with ${present.join(", ")}`)
  return {
    data: path.join(root, "data"),
    cache: path.join(root, "cache"),
    config: path.join(root, "config"),
    state: path.join(root, "state"),
    locks: path.join(root, "locks"),
    tmp: path.join(root, "cache", "tmp"),
  }
}

// Preserve the user's HOME, XDG, provider and tool environment; remove only sidecar controls.
export function userToolEnv(...inputs: ReadonlyArray<NodeJS.ProcessEnv | undefined>): Record<string, string> {
  return Object.fromEntries(
    Object.entries(Object.assign({}, ...inputs) as NodeJS.ProcessEnv).filter((entry): entry is [string, string] => {
      const key = entry[0].toUpperCase()
      return (
        entry[1] !== undefined &&
        !scrub.has(key) &&
        !key.startsWith("OPENCODE_AVALONIA_") &&
        !key.startsWith("OPENCODE_EXPERIMENTAL_")
      )
    }),
  )
}
