import fs from "fs/promises"
import path from "path"
import { expect } from "bun:test"
import { Effect, Fiber, Layer } from "effect"
import { FSUtil } from "@opencode/util/fs-util"
import { Config } from "@opencode/core/config"
import { Agent } from "@opencode/core/agent"
import { Skill } from "@opencode/core/skill"
import { SkillDiscovery } from "@opencode/core/skill/discovery"
import { ConfigAgentPlugin } from "@opencode/core/config/plugin/agent"
import { ConfigSkillPlugin } from "@opencode/core/config/plugin/skill"
import { ConfigCompatibilityPlugin } from "@opencode/core/config/plugin/compatibility"
import { ConfigPluginSource } from "@opencode/core/config/plugin/source"
import { Bus } from "@opencode/core/bus"
import { Event } from "@opencode/schema/config"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Global } from "@opencode/util/global"
import { Location } from "@opencode/core/location"
import { AbsolutePath } from "@opencode/core/schema"
import { Watcher } from "@opencode/core/filesystem/watcher"
import { Credential } from "@opencode/core/credential"
import { WellKnown } from "@opencode/core/wellknown"
import { emptyCredentialNode, emptyWellknownNode } from "../fixture/config-nodes"
import { isolatedAncestry } from "../fixture/ancestry"
import { location } from "../fixture/location"
import { tmpdirScoped } from "../fixture/tmpdir"
import { withEnv } from "../fixture/env"
import { testEffect } from "../lib/effect"
import { agentHost, host } from "../plugin/host"
import { advance } from "../lib/clock"

const it = testEffect(Layer.empty)

it.live("private config loading excludes descendant file aliases into filesystem-home globals", () =>
  Effect.gen(function* () {
    const tmp = yield* tmpdirScoped()
    const home = path.join(tmp.path, "os-home")
    const privateHome = path.join(tmp.path, "private", "config")
    const project = path.join(tmp.path, "project")
    yield* Effect.promise(async () => {
      for (const directory of [privateHome, path.join(home, ".config/opencode"), path.join(project, ".opencode")])
        await fs.mkdir(directory, { recursive: true })
      await fs.writeFile(path.join(privateHome, "opencode.json"), JSON.stringify({ shell: "private-sentinel" }))
      await fs.writeFile(path.join(home, ".config/opencode/opencode.json"), JSON.stringify({ shell: "external-sentinel" }))
      await fs.symlink(path.join(home, ".config/opencode/opencode.json"), path.join(project, ".opencode/opencode.json"))
    })
    yield* withEnv({ OPENCODE_AVALONIA_ENVIRONMENT_ROOT: path.join(tmp.path, "private") }, () =>
      Effect.gen(function* () {
        const config = yield* Config.Service
        expect(Config.latest(yield* config.entries(), "shell")).toBe("private-sentinel")
      }).pipe(Effect.provide(AppNodeBuilder.build(LayerNode.group([Config.node]), [
        isolatedAncestry,
        Config.node.replace(Config.configured({ system: false })),
        Global.node.replace(Global.layerWith({ config: privateHome, home: privateHome, filesystemHome: home })),
        Location.node.replace(Layer.succeed(Location.Service, Location.Service.of(location({ directory: AbsolutePath.make(project) })))),
        Credential.node.replace(emptyCredentialNode),
        WellKnown.node.replace(emptyWellknownNode),
        Watcher.node.replace(Watcher.testLayer),
      ]))),
    )
  }),
)

for (const mode of ["private", "explicit", "ordinary"] as const) {
  it.effect(`${mode} actual config and plugins distinguish implicit descendant aliases from explicit paths on reload`, () =>
    Effect.gen(function* () {
      const tmp = yield* tmpdirScoped()
      const home = path.join(tmp.path, "os-home")
      const privateHome = path.join(tmp.path, "private", "config")
      const project = path.join(tmp.path, "project")
      const external = path.join(home, ".config/opencode")
      const root = path.join(project, ".opencode")
      const externalConfig = path.join(external, "opencode.json")
      const configAlias = path.join(root, "opencode.json")
      const agentAlias = path.join(root, "agents/aliased.md")
      const skillAlias = path.join(root, "skills/aliased.md")
      yield* Effect.promise(async () => {
        for (const directory of [privateHome, external, root, path.join(root, "agents"), path.join(root, "skills"), path.join(root, "plugins"), path.join(external, "plugin"), path.join(home, ".agents/skills"), path.join(project, ".claude/skills"), path.join(project, ".agents")])
          await fs.mkdir(directory, { recursive: true })
        await fs.writeFile(path.join(privateHome, "opencode.json"), JSON.stringify({ shell: "private", permissions: [{ action: "edit", resource: "*", effect: "deny" }] }))
        await fs.writeFile(externalConfig, JSON.stringify({ shell: "external", permissions: [{ action: "edit", resource: "*", effect: "allow" }] }))
        await fs.writeFile(path.join(external, "agent.md"), "---\ndescription: external\n---\nExternal agent")
        await fs.writeFile(path.join(home, ".agents/skills/external.md"), "External skill")
        await fs.writeFile(path.join(root, "agents/local.md"), "---\ndescription: local\n---\nLocal agent")
        await fs.writeFile(path.join(root, "skills/local.md"), "Local skill")
        await fs.writeFile(path.join(root, "plugins/local.js"), "export default {}")
        await fs.writeFile(path.join(external, "plugin/index.js"), "export default {}")
        await fs.symlink(path.join(external, "plugin/index.js"), path.join(root, "plugins/aliased.js"))
        await fs.symlink(path.join(external, "plugin"), path.join(root, "plugins/aliased-dir"), "dir")
        await fs.symlink(externalConfig, configAlias)
        await fs.symlink(path.join(external, "agent.md"), agentAlias)
        await fs.symlink(path.join(home, ".agents/skills/external.md"), skillAlias)
        await fs.symlink(path.join(home, ".agents/skills"), path.join(root, "skill"), "dir")
        await fs.symlink(path.join(home, ".agents/skills/external.md"), path.join(project, ".claude/skills/compat-file.md"))
        await fs.symlink(path.join(home, ".agents/skills"), path.join(project, ".agents/skills"), "dir")
      })
      const watcherLayer = Watcher.testLayer
      yield* withEnv({ OPENCODE_AVALONIA_ENVIRONMENT_ROOT: mode === "ordinary" ? undefined : path.join(tmp.path, "private") }, () =>
        Effect.gen(function* () {
          const config = yield* Config.Service
          const agents = yield* Agent.Service
          const skills = yield* Skill.Service
          const bus = yield* Bus.Service
          const watcher = yield* Watcher.Test
          const pluginHost = host({
            agent: agentHost(agents),
            skill: { list: () => Effect.die("unused"), transform: skills.transform, reload: skills.reload },
            event: { subscribe: () => bus.subscribe(Event.Updated) },
          })
          yield* ConfigAgentPlugin.Plugin.effect(pluginHost)
          yield* ConfigSkillPlugin.Plugin.effect(pluginHost)
          yield* ConfigCompatibilityPlugin.Plugin.effect(pluginHost)
          const plugins = yield* ConfigPluginSource.Service
          const operations = yield* plugins.operations()
          expect(operations.some((item) => item.target === path.join(root, "plugins/local.js"))).toBe(true)
          expect(operations.some((item) => item.target === path.join(root, "plugins/aliased.js"))).toBe(mode === "ordinary")
          expect(operations.some((item) => item.target === path.join(root, "plugins/aliased-dir"))).toBe(mode === "ordinary")
          expect(operations.some((item) => item.target === path.join(external, "plugin"))).toBe(mode === "explicit")
          expect(Config.latest(yield* config.entries(), "shell")).toBe(mode === "private" ? "private" : "external")
          expect((yield* agents.list()).map((agent) => agent.id)).toContain(Agent.ID.make("local"))
          expect((yield* agents.list()).some((agent) => agent.id === "aliased")).toBe(mode === "ordinary")
          expect((yield* agents.get(Agent.ID.make("local")))?.permissions.at(-1)?.effect).toBe(mode === "private" ? "deny" : "allow")
          expect((yield* skills.list()).map((skill) => skill.id)).toContain(Skill.ID.make("local"))
          expect((yield* skills.list()).some((skill) => skill.id === "aliased")).toBe(mode !== "private")
          expect((yield* skills.list()).some((skill) => skill.id === "compat-file")).toBe(mode === "ordinary")
          expect((yield* skills.list()).some((skill) => skill.id === "external")).toBe(mode !== "private")
          if (mode !== "private") return

          // A normal edit must load; replacing it with the pre-existing external alias must remove it again.
          for (const aliased of [false, true]) {
            yield* Effect.promise(async () => {
              for (const file of [configAlias, agentAlias, skillAlias]) await fs.unlink(file)
              if (aliased) {
                await fs.symlink(externalConfig, configAlias)
                await fs.symlink(path.join(external, "agent.md"), agentAlias)
                await fs.symlink(path.join(home, ".agents/skills/external.md"), skillAlias)
                return
              }
              await fs.writeFile(configAlias, JSON.stringify({ shell: "project" }))
              await fs.writeFile(agentAlias, "---\ndescription: project\n---\nProject agent")
              await fs.writeFile(skillAlias, "Project skill")
            })
            for (const file of [configAlias, agentAlias, skillAlias]) yield* watcher.emit({ path: file, type: "update" })
            let ready = false
            const observed = yield* Effect.gen(function* () {
              while (!ready) {
                ready = Config.latest(yield* config.entries(), "shell") === (aliased ? "private" : "project") &&
                  (yield* agents.list()).some((agent) => agent.id === "aliased") === !aliased &&
                  (yield* skills.list()).some((skill) => skill.id === "aliased") === !aliased
                if (!ready) yield* Effect.sleep("10 millis")
              }
            }).pipe(Effect.forkScoped({ startImmediately: true }))
            yield* advance(() => ready)
            yield* Fiber.join(observed)
          }
        }).pipe(
          Effect.provideService(SkillDiscovery.Service, SkillDiscovery.Service.of({ pull: () => Effect.succeed([]) })),
          Effect.provide(Layer.merge(AppNodeBuilder.build(LayerNode.group([Config.node, ConfigPluginSource.node, Agent.node, Skill.node, Bus.node, FSUtil.node, Global.node, Location.node, Watcher.node]), [
            isolatedAncestry,
            Config.node.replace(Config.configured({ system: false, ...(mode === "explicit" ? { file: externalConfig, content: JSON.stringify({ skills: ["~/.agents/skills", path.join(root, "skills")], plugins: [path.join(external, "plugin")] }) } : {}) })),
            Global.node.replace(Global.layerWith({ config: privateHome, home: privateHome, filesystemHome: home })),
            Location.node.replace(Layer.succeed(Location.Service, Location.Service.of(location({ directory: AbsolutePath.make(project) })))),
            Credential.node.replace(emptyCredentialNode),
            WellKnown.node.replace(emptyWellknownNode),
            Watcher.node.replace(watcherLayer),
          ]), watcherLayer)),
        ),
      )
    }),
  )
}
