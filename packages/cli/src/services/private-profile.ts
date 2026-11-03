export * as PrivateProfile from "./private-profile"

import { Service } from "@opencode/client/effect/service"
import { SidecarEnvironment } from "@opencode/util/sidecar-environment"
import { Effect, Schema } from "effect"
import fs from "node:fs"
import path from "node:path"
import { DatabaseSync } from "node:sqlite"
import { OPENCODE_VERSION } from "../version"
import { PrivateProfileConfig } from "./private-profile-config"

const Identity = Schema.Struct({
  source: Schema.String,
  sha256: Schema.String,
  rid: Schema.String,
})
const Registration = Schema.Struct({
  ...Service.Info.fields,
  id: Schema.String,
  version: Schema.String,
  password: Schema.String,
  identity: Identity,
})
type Registration = typeof Registration.Type
const decode = Schema.decodeUnknownSync(Schema.fromJsonString(Registration))

// This database is only an OS-released lifetime lock. Never unlink it, reclaim it
// by PID/age, or place application data in it.
export const acquire = Effect.fnUntraced(function* () {
  const root = SidecarEnvironment.isolatedRoot()
  if (!root) return
  const directory = path.join(root, "state")
  const file = path.join(directory, "native-api.json")
  const helper = process.env.OPENCODE_AVALONIA_NATIVE_API_MODE === "connect"
  if (helper && process.stdout.isTTY)
    return yield* Effect.fail(new Error("Private native API connection output must be redirected"))
  const identity = {
    source: process.env.OPENCODE_AVALONIA_NATIVE_SOURCE ?? "",
    sha256: process.env.OPENCODE_AVALONIA_NATIVE_SHA256 ?? "",
    rid: process.env.OPENCODE_AVALONIA_NATIVE_RID ?? "",
  }
  if (!/^[a-f0-9]{40}$/i.test(identity.source) || !/^[a-f0-9]{64}$/i.test(identity.sha256) || !identity.rid)
    return yield* Effect.fail(new Error("Private sidecars require verified artifact identity"))
  const database = yield* Effect.acquireRelease(
    Effect.try(() => {
      fs.mkdirSync(directory, { recursive: true, mode: 0o700 })
      fs.chmodSync(directory, 0o700)
      const lock = path.join(directory, "native-owner.sqlite")
      fs.closeSync(fs.openSync(lock, "a", 0o600))
      fs.chmodSync(lock, 0o600)
      return new DatabaseSync(lock)
    }),
    (db) => Effect.sync(() => db.close()),
  )
  const owned = yield* Effect.try(() => {
    try {
      database.exec("BEGIN EXCLUSIVE")
      return true
    } catch (error) {
      if (
        typeof error === "object" && error !== null &&
        (("errcode" in error && error.errcode === 5) ||
          ("errno" in error && error.errno === 5) ||
          ("code" in error && error.code === "SQLITE_BUSY"))
      ) return false
      throw error
    }
  })
  if (!owned) {
    if (!helper) {
      console.log("__OCA_NATIVE_PROFILE_BUSY__")
      return yield* Effect.fail(new Error("Private native profile is busy"))
    }
    const connection = yield* Effect.tryPromise({
      try: async () => {
        const stat = fs.statSync(file)
        if (process.platform !== "win32" && (stat.mode & 0o077) !== 0) throw new Error()
        const registration = fs.readFileSync(file, "utf8")
        const info = decode(registration)
        if (
          info.version !== OPENCODE_VERSION || info.identity.source !== identity.source ||
          info.identity.sha256 !== identity.sha256 || info.identity.rid !== identity.rid || !info.password || !info.id
        ) throw new Error()
        validateURL(info.url)
        process.kill(info.pid, 0)
        const url = new URL("/api/info", info.url).href
        const response = await fetch(url, {
          headers: Service.headers({ url: info.url, auth: { type: "basic", username: "opencode", password: info.password } }),
          redirect: "error",
          signal: AbortSignal.timeout(10_000),
        })
        if (!response.ok || response.url !== url) throw new Error()
        const health = (await response.json()) as { pid?: unknown; version?: unknown }
        if (health.pid !== info.pid || health.version !== info.version) throw new Error()
        // A replacement owner cannot be mistaken for the owner we authenticated.
        if (fs.readFileSync(file, "utf8") !== registration) throw new Error()
        return info
      },
      catch: () => {
        console.log("__OCA_NATIVE_PROFILE_BUSY__")
        return new Error("Private native profile is busy; attachment is disabled, incompatible, or not ready")
      },
    })
    return { helper, connection }
  }
  // Only the lock owner may remove a stale registration. Cleanup runs before the
  // lock is released, so a late finalizer cannot remove the next owner's grant.
  yield* Effect.try(() => fs.rmSync(file, { force: true }))
  yield* Effect.addFinalizer(() => Effect.sync(() => fs.rmSync(file, { force: true })))
  const configuredAccess = yield* PrivateProfileConfig.read(root)
  const enabled = helper || configuredAccess
  return {
    helper,
    publish: enabled ? (info: Omit<Registration, "identity">) => {
      validateURL(info.url)
      const registration = { ...info, identity }
      const temp = file + "." + info.id + ".tmp"
      try {
        fs.writeFileSync(temp, JSON.stringify(registration), { mode: 0o600, flag: "wx" })
        fs.renameSync(temp, file)
      } finally {
        fs.rmSync(temp, { force: true })
      }
      return registration
    } : undefined,
  }
})

function validateURL(value: string) {
  const url = new URL(value)
  // WHATWG URL removes the explicit default :80 port. Preserve that valid
  // configured port without accepting an omitted or zero published port.
  const port = /^http:\/\/[^/?#]+:(\d+)(?:\/|$)/i.exec(value)?.[1]
  if (
    url.protocol !== "http:" || !["127.0.0.1", "localhost", "[::1]"].includes(url.hostname) ||
    !port || Number(port) === 0 || url.username || url.password || url.pathname !== "/" || url.search || url.hash
  ) throw new Error("Private native API requires an authenticated loopback origin")
}
