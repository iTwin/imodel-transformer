# Quick performance suite with a 1.x baseline

Runs the repository's quick performance A/B comparison (`packages/performance-tests/test/quick`) with
`@itwin/imodel-transformer` 1.2.0 on `@itwin/core-backend` 4.11.7 as the **baseline** arm and the 2.x
checkout as the **candidate**. Everything else matches a normal quick A/B run: scenarios, fixtures,
alternating isolated workers, the timed region, semantic-digest checks and the report. Results are
therefore directly comparable with `Quick performance A/B` runs.

## How it works

- `build.mjs` bundles the checkout's unmodified quick harness (`comparisonArmCli.ts` and everything it
  imports, including `packages/test-utils`) into `arms/v1/dist/quickArm.cjs`. `@itwin/*` packages stay
  external, so they resolve to core 4.11.7 and transformer 1.2.0 from `arms/v1/node_modules`.
- Three shims in `shims/` adapt the 2.x API the harness uses:
  - `core-backend.ts` adds a minimal `EditTxn`. Core 4 has no edit transactions, so `saveChanges` commits
    straight to the db.
  - `imodel-transformer.ts` accepts the 2.x `({ source, target }, options)` constructor, unwraps
    `EditTxn` targets, drops `sourceEditTxn` (1.x auto-detects reverse sync) and maps
    `enableProvenance: false` to `noProvenance: true`. It also adapts async importer aspect hooks to 1.x's
    synchronous calls.
  - `transformerProvenance.ts` reports the installed 1.2.0 package instead of a checkout build.
- `build.mjs` also generates a baseline root with a dispatcher at the worker path the A/B runner expects.
  - Fixture builds go to the 2.x checkout's own worker, so the 2.x build authors the shared fixture. The
    report's "Prepared target" line shows this.
  - Samples go to the 1.x bundle. Core 4.11.7 opens the fixture iModels and applies their changesets.

## Running

`aspect-heavy-process-changes` is left out: it passes explicit `changedInstanceIds`, which 1.2.0 does not
support (1.x derives changes only from changesets), so the 1.x arm would measure a no-op.

CI: `.github/workflows/quick-perf-1x.yml` runs every pair in `ci-matrix.json`, one job each.

Locally, after `pnpm install`, `pnpm --dir packages/transformer build:esm` and
`pnpm --dir packages/performance-tests build:quick-cli`:

```sh
cd tools/perf-1x-vs-2x
npm ci && npm ci --prefix arms/v1
node quick-v1/build.mjs --harness ../.. --fixture-author ../.. --root <tmp>/v1-root
```

Then run `comparisonCli.js` as usual with `QUICK_PERF_BASELINE_ROOT=<tmp>/v1-root` and
`QUICK_PERF_BASELINE_REVISION=v1.2.0`. On Windows, keep the output and `TEMP` paths short; deep
HubMock paths hit `MAX_PATH`.
