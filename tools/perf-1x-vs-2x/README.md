# Transformer 1.x vs 2.x benchmark

Compares `@itwin/imodel-transformer` 1.2.0 (core 4.11.7) with the 2.x transformer built from this checkout (core 5.16.1). It complements the quick performance suite, which can't run 1.x, and the ADO weekly suite, which mostly covers `processAll`.

The workflow `.github/workflows/perf-1x-vs-2x.yml` runs it on `ubuntu-latest`. Each matrix job freezes one synthetic dataset and benchmarks both arms on the same runner.

`ci-matrix.json` defines the jobs in named groups:
- `process-changes`: `processChanges` shapes.
- `process-all`: `processAll` with and without provenance, plus `initializeBranchProvenance`, on 20k and 100k bases, with 20% or 0% of elements missing federation GUIDs.

A push runs the groups listed in `run`. `workflow_dispatch` can select other groups and override the sample count.

## How it works

- **Arms.** `arms/v1` and `arms/v2` each have their own `node_modules`, so each transformer loads its own core.
  - `v1` is bundled as CommonJS and `v2` as ESM, because 2.x is ESM-only.
  - `@itwin/*` imports stay external.
  - CI installs the 2.x transformer as `arms/v2/imodel-transformer.tgz`, packed from `packages/transformer`.
- **Datasets.** `prepare` builds datasets with core 4 and HubMock, so both arms can open them. It writes a base briefcase, a head briefcase, the changesets, and a sha256 manifest.
  - The PRNG is seeded, so every job's dataset is deterministic.
  - Profiles:

    | Profile | Change pattern |
    | --- | --- |
    | `balanced` | 10% inserts, 10% updates, 5% deletes in 3 changesets |
    | `large-base` | 0.05% inserts plus 0.05% updates |
    | `deletion-heavy` | 90% of leaf elements deleted |
    | `update-heavy` | The same 15% of elements updated in 3 changesets |
- **Runner.** Each sample runs in a fresh process, and samples alternate between arms in ABBA order. Changes are served through an offline `BackendHubAccess`, so no network is involved.
  - Only transformer phases are timed: `processSchemas`, `process`, and the commit.
  - The runner reports paired ratios with bootstrap 95% confidence intervals, and checks that the arms produce matching output digests.
- **Equivalence.** `danglingReferencesBehavior` is pinned to `"ignore"` in both arms, because the defaults differ. Core host options use their defaults.

## Workloads

| Workload | What it times |
| --- | --- |
| `changes` | `processChanges` from base+1 to head, onto each arm's own provenance-tracked full transform of the base |
| `full` / `full-noprov` | `processSchemas` + `processAll` into an empty `StandaloneDb`, with or without provenance |
| `fork-init` | `initializeBranchProvenance` on a standalone copy of the base |

## Run locally

```sh
npm ci
npm pack @itwin/imodel-transformer@<2.x version>   # or pnpm pack packages/transformer; rename to arms/v2/imodel-transformer.tgz
npm run install:arms
npm run build
npm run dataset:synthetic -- --out data/balanced-2k --elements 2000 --profile balanced
npm run bench -- --dataset data/balanced-2k --arms v1,v2 --samples 5
```

Local machines are noisy. Use CI numbers for conclusions, and compare arms only within a single job.
