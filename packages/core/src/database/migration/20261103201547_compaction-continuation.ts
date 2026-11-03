import { Effect } from "effect"
import type { DatabaseMigration } from "../migration.js"

const migration: DatabaseMigration.Migration = {
  id: "20261103201547_compaction-continuation",
  up(tx) {
    return Effect.gen(function* () {
      yield* tx.run(`ALTER TABLE \`job\` ADD \`task_status\` text;`)
      yield* tx.run(`ALTER TABLE \`session_v2\` ADD \`continuation\` text;`)
    })
  },
}

export default migration
