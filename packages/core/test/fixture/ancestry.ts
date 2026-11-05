import os from "os"
import { Effect, Layer } from "effect"
import { FSUtil } from "@opencode/util/fs-util"

// The runner owns TMPDIR. Keep real discovery within that synthetic tree even
// when the runner itself is nested beneath a checkout or user configuration.
export const isolatedAncestry = FSUtil.node.replace(
  FSUtil.node.mapLayer((layer) =>
    Layer.effect(
      FSUtil.Service,
      Effect.gen(function* () {
        const fs = yield* FSUtil.Service
        const root = yield* fs.resolve(os.tmpdir())
        return FSUtil.Service.of({
          ...fs,
          up: (options) =>
            fs.up({
              ...options,
              stop: options.stop ?? (FSUtil.contains(root, options.start) ? root : undefined),
            }),
        })
      }),
    ).pipe(Layer.provide(layer)),
  ),
)
