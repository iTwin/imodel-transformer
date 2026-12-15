# Performance Test Architecture

This package has two independent performance systems:

- The **quick suite** runs deterministic, credential-free transformer benchmarks
  intended for fast local and manual CI feedback.
- The **weekly regression suite** runs long-lived comparisons against configured
  Hub iModels and generated local iModels.

Both use Vitest, but they have separate entry points, setup, data lifecycles,
timeouts, and reports. Infrastructure tests validate those systems without
measuring transformer performance.

## Quick suite component model

The quick suite has one performance entry point:
`test/quick/QuickPerformance.test.ts`. Configuration selects a scenario and
fixture; adding another scenario does not normally add another Vitest file.

### Terminology

#### Scenario

A scenario is the performance test. It defines the transformer behavior being
measured and the fixture capabilities it requires.

A `BenchmarkScenarioDefinition` contains:

- A stable scenario ID.
- A default fixture ID.
- The required fixture topology and claims.
- A factory that creates one scenario execution from a prepared dataset.
- An optional end-to-end job budget.

The created `BenchmarkScenario` separates:

- `measure()`: the transformer operation included in benchmark wall time.
- `finish()`: untimed output-comparability and provenance validation.
- `getMetrics()`: optional per-sample values included in the structured report.
- `abort()`: cleanup when measurement or validation fails.

The current `incremental-synchronization` scenario measures
`IModelTransformer.process()` configured to process changes from a source
`BriefcaseDb` into an existing target `BriefcaseDb`.
The `reverse-synchronization` scenario measures `IModelTransformer.process()`
configured to process changes from the fixture target, treated as a branch, back
into the fixture source, treated as its master. Its fixture changes the target
instead of the source; see
[Reverse-synchronization run](#reverse-synchronization-run).
The `standalone-full-transformation` scenario measures a full
`IModelTransformer.process()` from a read-only `SnapshotDb` into a newly empty
`SnapshotDb`. Its schema processing and output-shape digest are untimed. The digest
summarizes target entity counts by class so A/B comparison proceeds only when both
arms produced the same structural workload. It does not assert source-to-target
correctness; detailed transformation correctness remains the responsibility of the
transformer test suite.

The `standalone-drive-relationship-processing` scenario prepares that same stock
full transformation outside the timed operation, retaining its transformer and
source-to-target element mappings. It then measures only
`processRelationships(ElementDrivesElement.classFullName)`. Finalization,
saving, and output-shape validation remain untimed.

The `aspect-heavy-noop` scenario builds a standalone source with one unique and two multi-aspects per element, performs an initial full transformation in untimed `prepare()`, and measures a second `process()` with no source changes. `aspect-heavy-process-changes` uses a live HubMock fixture and supplies every workload element and its model as updated through `ChangedInstanceIds`, without editing the source. Both report importer aspect insert/update/delete counts and whether target aspect IDs changed. The default fixture has 1,000 elements/3,000 aspects; the process-all scenario also has a 10,000-element fixture, and the recipe parameters control both values.

#### Recipe

A recipe defines the deterministic iModel generated for a fixture. It describes
the data, not the benchmark operation or database lifecycle.

The current recipe controls:

- The EC schema imported into the source iModel.
- Initial elements, geometric elements, aspects, and relationships.
- The deterministic seed and scale.
- Element, aspect, relationship, and geometry edits.
- The number and ordering of pushed source changesets.
- For reverse synchronization, edits to the target and the number of pushed
  target changesets.
- Optional JSON-serializable data needed by a later detached scenario.

`createSeed()` builds the initial source seed. `applySourceChangesets()` applies
the recipe's deterministic edits to an open source briefcase. A reverse
synchronization recipe also defines `applyTargetChangesets()`, which edits the
open target briefcase after provenance is established. The provider owns
the `IModelHost`, `HubMock`, briefcase, and filesystem lifecycle.

#### Provider

A provider defines the physical iModel topology and how a pristine dataset is
delivered to each scenario sample. It owns database, Hub, changeset, and cleanup
resources. The scenario constructs `IModelTransformer` from those resources and
chooses its options and measured operation.

| Provider                    | Data delivered to the scenario                                                                     | Hub availability during the scenario | Stage-one behavior                                                                     |
| --------------------------- | -------------------------------------------------------------------------------------------------- | ------------------------------------ | -------------------------------------------------------------------------------------- |
| `liveHubProvider`           | Open source and target `BriefcaseDb`s backed by `HubMock`                                          | Available                            | Captures prepared briefcases, seeds, and local-hub timelines once                      |
| `detachedBriefcaseProvider` | Read-only source `BriefcaseDb`, local changeset files, artifact metadata, and optional recipe data | Not available                        | Uses `HubMock` once to generate changesets, then captures a reusable local artifact    |
| `standaloneProvider`        | Read-only source `SnapshotDb`, newly empty target `SnapshotDb`, and artifact metadata              | Not available                        | Generates or ingests one standalone source artifact; creates targets only in stage two |

Both providers are credential-free and use local `HubMock` when they need
iModelHub semantics. “Detached” means detached during scenario consumption, not
that no Hub APIs were used to create the changesets.

`liveHubProvider` performs the initial full transformation required by
incremental synchronization once while building the artifact. It then applies
the recipe's source changesets, validates the source, and runs the recipe's
optional `applyTargetChangesets()` before it captures both timelines. Each sample copies
that artifact and restores the source and target hubs with the same iModel,
briefcase, and changeset identities. A first-time schema or full-transform
scenario uses `standaloneProvider`, whose target is created empty for every
sample and is never part of the immutable artifact.

#### Configured fixture and generated descriptor

A configured fixture is a named, reproducible invocation combining:

- A recipe ID.
- A provider topology.
- Explicit typed recipe parameters.
- A deterministic seed.
- A fixture version.
- Claims describing which scenario behaviors the generated iModel supports.

Infrastructure derives the immutable `FixtureDescriptor` from that invocation.
The descriptor does not contain database objects or authoring callbacks; it is
the serializable artifact/report manifest used to choose and validate the
recipe/provider combination. Its distribution comes from the typed parameters,
while generator versions and the recipe hash are automatic. The distribution's
`operations.direction` says which iModel its operation counts change: `forward`
for source changes, or `reverse` for target changes. A reverse distribution must
count its `targetChangesets`, and its recipe must define
`applyTargetChangesets()`; `configureFixture()` rejects any other combination.

#### Catalog

Benchmark registrations are the composition layer. Each registration bundles a
scenario with its compatible configured fixtures. One explicit list in
`BenchmarkRegistry.ts` maps user-facing IDs to definitions and keeps compiled CLI
imports predictable.

```mermaid
flowchart LR
    Workload["Define the workload<br/>contents, scale, and validation"]
    Measurement["Define the measurement<br/>transformer operation and correctness checks"]
    Registration["Register compatible<br/>workloads and measurements"]
    Preparation["Prepare a pristine dataset<br/>for each sample"]
    Results["Measure, validate,<br/>and report results"]

    Workload --> Registration
    Measurement --> Registration
    Registration --> Preparation
    Preparation --> Results
```

Resolution follows this order:

1. Resolve `QUICK_PERF_SCENARIO`, or use the default scenario.
2. Resolve `QUICK_PERF_FIXTURE`, or use the scenario's default fixture.
3. Verify that fixture topology matches the scenario requirement.
4. Verify that the fixture advertises every required scenario claim.
5. Pass the registered configured fixture to the provider.

For `standalone-source-and-empty-target`, resolution also accepts
`QUICK_PERF_STANDALONE_BIM`. It rejects the option for every other topology.
The external file's basename, length, and SHA-256 are combined with the recipe
hash. The recipe identity continues to describe the selected fixture contract,
while the external identity states that those exact bytes replace generation.
Openability and standalone topology are validated against the copied artifact,
not by benchmarking the user's original file.

Catalogs select definitions. They do not create iModels or execute transformer
code.

### Object lifecycle

“Fixture” is used at three distinct lifecycle stages:

| Stage        | Type                | Meaning                                                           |
| ------------ | ------------------- | ----------------------------------------------------------------- |
| Authoring    | `ConfiguredFixture` | Named typed recipe invocation                                     |
| Manifest     | `FixtureDescriptor` | Derived immutable serializable generation identity                |
| Built state  | `BuiltFixture`      | Stage-one provider result; may reference a reusable artifact      |
| Sample state | `PreparedDataset`   | Fresh database objects and files handed to one scenario execution |

The provider translates the descriptor into built state and then materializes a
prepared dataset for every sample.

### Generic run flow

```mermaid
sequenceDiagram
    participant Entry as QuickPerformance.test.ts
    participant Resolution as BenchmarkResolution
    participant Catalogs as Scenario + Fixture Catalogs
    participant Runner as BenchmarkRunner
    participant Provider as FixtureProvider
    participant Recipe as FixtureRecipe
    participant Scenario as BenchmarkScenario
    participant Reporter as BenchmarkReporter

    Entry->>Resolution: resolve environment configuration
    Resolution->>Catalogs: get scenario and fixture
    Catalogs-->>Resolution: definition and descriptor
    Resolution->>Resolution: validate topology, claims, and recipe
    Resolution-->>Entry: resolved benchmark run
    Entry->>Runner: run(measuredSamples)
    Runner->>Provider: build(descriptor) once
    Provider->>Recipe: generate reusable state when topology permits

    loop warm-up and measured samples
        Runner->>Provider: materialize fresh sample
        Provider->>Provider: copy artifact and restore sample resources
        Provider-->>Runner: PreparedDataset
        Runner->>Scenario: factory(PreparedDataset)
        Runner->>Scenario: measure()
        Note over Runner,Scenario: Only measure() contributes to wallMilliseconds
        Runner->>Scenario: finish()
        Scenario-->>Runner: semantic digest
        Runner->>Provider: disposeSample()
    end

    Runner->>Provider: disposeBuild()
    Runner-->>Entry: sample records
    Entry->>Reporter: aggregate and write reports
```

The runner wraps scenario, sample, fixture-build, and `IModelHost` lifecycles in
cleanup tasks. It attempts all applicable cleanup and preserves both originating
and cleanup errors when more than one operation fails.

Every quick-harness process starts `IModelHost` with a profile name derived from
its process ID. Baseline, candidate, fixture, benchmark, and integration-test
processes therefore never contend for the default profile. The harness disables
GCS workspace loading before opening any iModel, so a fresh profile never
downloads geographic coordinate data. On shutdown it removes the private profile
directory. The shared `IModelHost.cacheDir` is unchanged; only the profile is
private. The host also sets `disableThinnedNativeInstanceWorkflow`, the
configuration recommended for transformer workloads, so both comparison arms
measure the native element, model, and aspect read path.

### Profiling flow

The compiled `quick:profile` CLI reuses the normal scenario resolution, fixture
build, sample materialization, preparation, validation, and cleanup lifecycle. It
runs one pristine sample and replaces only the call to `scenario.measure()` with
a profiling wrapper. External mode pauses before and after that call for profiler
attachment; `js-cpu` mode starts and stops the V8 profiler programmatically.
Fixture generation, initial synchronization setup, `prepare()`, `finish()`, and
cleanup remain outside the profile interval.

Profile runs are diagnostic rather than benchmark samples. Their reported wall
time includes profiler control overhead and, in external mode, time spent waiting
for user input.

### Isolated pull request A/B flow

The A/B workflow checks out the pull request base and head independently and
builds each checkout's transformer package. It compiles the quick harness and
test-utils runtime once from the candidate and installs those exact files in both
checkouts. A dedicated baseline process authors one relocatable fixture artifact
before the execution schedule begins. Its manifest carries a content hash over
every workload file. All baseline and candidate workers validate and copy that
same artifact, rather than independently regenerating fixtures.

One baseline worker builds the fixture artifact before the execution schedule
starts. For live incremental synchronization, the artifact contains both
prepared briefcases, their version-zero seeds, and both local-hub timelines.
The baseline transformer performs the initial full transformation and establishes
target provenance, so candidate measurements represent processing against
baseline-created state rather than candidate-created setup.
Every later worker verifies the content hash and restores a private working copy
from the same artifact; no warm-up or measured worker regenerates fixture
contents or repeats the initial full transform.

Standalone artifacts contain one source BIM and no target. The candidate
artifact-authoring worker either runs the deterministic recipe or copies
`QUICK_PERF_STANDALONE_BIM`, validates the artifact copy as a `SnapshotDb`, and
records both source and whole-artifact hashes. Each later worker validates the
manifest, copies the artifact, opens its private source read-only, and creates a
new empty target. Workers need only the artifact after stage one; the external
original is not reopened.

The coordinator starts a separate worker process for every warm-up and measured
execution. Workers use `resolveBenchmarkRun()` and `BenchmarkRunner.runSample()`;
there is no second scenario, fixture, scanner, or correctness API. The default
schedule is:

```text
candidate warm-up, baseline warm-up
baseline sample 1, candidate sample 1
candidate sample 2, baseline sample 2
baseline sample 3, candidate sample 3
```

Each worker also proves that its resolved transformer entry point is below the
checkout assigned to its arm and records the transformer version and a content
hash of the complete compiled output. That execution provenance is excluded from workload identity:
different transformer builds are the intended independent variable. Before
reporting, the coordinator requires one baseline-authored artifact content hash,
identical scenario and fixture identity fields, and one semantic digest across
both arms. It reports the fixture-authoring baseline revision and transformer version, arm medians, measured wall times and peak worker RSS values, candidate percentage delta, a reader-friendly relative median-performance ratio, and an explicitly informational threshold status. Peak worker RSS comes from each worker's `process.resourceUsage().maxRSS` after the normal sample lifecycle and covers the complete isolated worker lifetime. The threshold applies only to wall time; peak RSS is reported for independent interpretation. The threshold is not a confidence interval, significance test, or merge gate.

## Current incremental-synchronization run

The default run resolves these components:

| Component | Selection                     |
| --------- | ----------------------------- |
| Scenario  | `incremental-synchronization` |
| Fixture   | `balanced-incremental`        |
| Recipe    | `balanced-incremental`        |
| Topology  | `source-and-empty-target`     |
| Provider  | `liveHubProvider`             |

The baseline fixture-artifact worker runs these steps once:

1. `liveHubProvider` starts `HubMock`.
2. The recipe creates a source seed and imports
   `assets/schemas/QuickPerf.ecschema.xml`.
3. The provider creates source and target iModels and opens their
   `BriefcaseDb`s.
4. The baseline transformer performs an initial full transformation to establish
   the target contents.
5. The provider pushes the target changes containing synchronization provenance.
6. The recipe applies eight deterministic source changesets.
7. Fixture validation checks the source content distribution.
8. The provider captures both briefcases, version-zero seeds, and hub timelines
   in the immutable artifact, then shuts down `HubMock`.

For the warm-up and each measured sample:

1. The provider validates and copies the shared artifact.
2. It restores a private `HubMock`, source briefcase, and prepared target
   briefcase from those bytes.
3. The scenario creates an `IModelTransformer` for the restored source and target.
4. `measure()` times only `IModelTransformer.process()`.
5. `finish()` validates synchronization provenance and semantic equality.
6. The provider closes and deletes the sample briefcases and shuts down
   `HubMock`.

The calibrated source contains 6,000 base elements, 12,000 aspects, 3,000
relationships, and 3,000 geometric elements. Its eight changesets apply:

- 600 element inserts, updates, and deletes.
- 600 aspect inserts and updates, plus 1,200 aspect deletes.
- 300 relationship inserts and updates, plus 825 relationship deletes.
- 150 geometry updates.

These values are 25 deterministic repetitions of the recipe's balanced content
unit.

## Reverse-synchronization run

The `reverse-synchronization` registration resolves these components:

| Component | Selection                 |
| --------- | ------------------------- |
| Scenario  | `reverse-synchronization` |
| Fixture   | `deletion-heavy-reverse`  |
| Recipe    | `deletion-heavy-reverse`  |
| Topology  | `source-and-empty-target` |
| Provider  | `liveHubProvider`         |

The scenario treats the fixture target as the branch and the fixture source as
the master. Its distribution has the `reverse` direction, so its operation counts
describe the target changes.

The baseline fixture-artifact worker runs these steps once:

1. `liveHubProvider` starts `HubMock`.
2. The recipe creates the same source seed as `deletion-heavy-incremental`:
   10,025 `Generic.PhysicalObject`s with FederationGuids, each with one unique
   and one multi-aspect.
3. The provider creates source and target iModels and opens their
   `BriefcaseDb`s.
4. The baseline transformer performs an initial full transformation, and the
   provider pushes the target changeset containing synchronization provenance.
5. The recipe applies no source changesets. Fixture validation checks the source
   counts and that the source has no changesets.
6. The recipe's `applyTargetChangesets()` runs a forward `process()` and
   `updateSynchronizationVersion({ initializeReverseSyncVersion: true })`, which
   records the provenance changeset as the branch's reverse synchronization
   version, and pushes the result. The transformer also records this pushed
   changeset as pending, so reverse synchronization skips it.
7. It deletes 10,000 of the elements in one target changeset, pushes it, and
   checks the target counts and changeset index.
8. The provider captures both briefcases, version-zero seeds, and hub timelines,
   including the two target changesets, then shuts down `HubMock`.

For the warm-up and each measured sample:

1. The provider validates and copies the shared artifact and restores a private
   `HubMock` with the prepared master and branch briefcases.
2. The scenario creates an `IModelTransformer` from the branch into the master,
   with an edit transaction on each.
3. `measure()` times only `IModelTransformer.process()`, which processes the
   branch's deletions back into the master.
4. `finish()` checks that the branch's scope provenance records the branch's
   latest changeset as the reverse synchronization version, and that the master
   and branch are semantically equal.
5. The provider closes and deletes the sample briefcases and shuts down
   `HubMock`.

## Standalone full-transformation lifecycle

The `standalone-full-transformation` registration uses the
`standalone-full-transform` fixture and
`standalone-source-and-empty-target` topology. By default, its recipe builds
10,000 `Generic.PhysicalObject`s with deterministic unit-box geometry and grid
placements in one `withEditTxn`.

Stage one:

1. Generate the recipe source, or copy `QUICK_PERF_STANDALONE_BIM`.
2. Open the artifact copy as a read-only standalone `SnapshotDb`.
3. Validate generated distribution, or validate external standalone
   compatibility.
4. Hash the source and every artifact file, then close the source.

For every warm-up and measured sample, `standaloneProvider` copies that artifact,
opens the private source read-only, and creates a fresh empty target. Scenario
`prepare()` runs `processSchemas()` outside measurement. `measure()` runs only
`IModelTransformer.process()` with source geometry enabled and provenance
disabled, matching the full-transform setup in
`packages/transformer/src/test/standalone/TransformerPerf.test.ts`. `finish()`
saves and ends the target edit transaction and queries entity totals by class to
compute a stable target output-shape digest. The A/B coordinator
requires that digest to match between arms, but the scenario does not compare the
target with the source. This is a benchmark comparability check, not a duplicate
full-transformation correctness suite. `abort()` disposes transformer/edit state;
provider disposal attempts to close both databases before the runner removes the
sample directory.

External BIMs must be standalone snapshots readable by the installed
`@itwin/core-backend`. Hub briefcases, corrupt files, incompatible profiles or
schemas, and unsupported encrypted/native formats are rejected. Absolute paths
are intentionally excluded from identity and reports, so a completed artifact
is relocatable. Inputs inside benchmark-managed output or artifact directories
are rejected before cleanup so the harness can never delete the user's original.
`QUICK_PERF_STANDALONE_BIM` itself must be absolute so the coordinator and
isolated A/B workers cannot resolve it against different checkout directories.

## Detached artifact lifecycle

`detachedBriefcaseProvider` supports the `source-only` topology. No benchmark
scenario in this layer consumes it yet; integration tests validate the lifecycle
for future source-only scenarios.

Stage one:

1. Start `HubMock` and create a source iModel.
2. Run the selected recipe and push its source changesets.
3. Download the changeset files.
4. Close the source briefcase and capture a portable artifact.
5. Shut down `HubMock`.

The artifact contains:

```text
fixture-artifact/
  briefcase.bim
  changesets/
  csFileProps.json
  manifest.json
  recipe.json        # only when the recipe returns artifact data
```

For each sample, the provider copies the artifact, rewrites changeset paths to
the sample directory, and opens `briefcase.bim` read-only. No Hub is running
while a scenario consumes that prepared dataset.

The artifact manifest records the fixture descriptor, briefcase identity and
size, changeset range, artifact format version, and build duration.
`recipe.json` transports deterministic expectations that cannot be recovered
from the final briefcase, such as IDs deleted by the recipe.

## Timing boundaries

The runner always executes sample zero as a warm-up. Warm-up setup, measurement,
validation, and teardown are identical to measured samples, but its wall time is
excluded from aggregate performance statistics.

| Measurement                  | Boundary                                               |
| ---------------------------- | ------------------------------------------------------ |
| `wallMilliseconds`           | Only `BenchmarkScenario.measure()`                     |
| CPU and RSS delta            | The same measured region                               |
| `workerPeakRssBytes`         | Complete isolated A/B worker lifetime                  |
| `fixtureBuildMilliseconds`   | Stage-one provider build, once per job                 |
| `reconstructionMilliseconds` | Creation or copying of one prepared sample             |
| `verificationMilliseconds`   | `BenchmarkScenario.finish()`                           |
| `teardownMilliseconds`       | Scenario and provider sample cleanup                   |
| `jobMilliseconds`            | Complete runner execution, used by the scenario budget |

For `incremental-synchronization`, only `IModelTransformer.process()` is inside the measured region. Fixture generation, initial target transformation, provenance setup, validation, and cleanup remain outside it. The same holds for `reverse-synchronization`, whose branch changes, including the reverse synchronization version setup, are part of fixture generation. The standalone full-transform scenario additionally places `processSchemas()` in untimed `prepare()`; target creation, edit-transaction setup, output-shape digest, and disposal remain outside the measured region. The `aspect-heavy-noop` scenario also runs its first full transform and records the initial target aspect IDs in `prepare()`; only the second `process()` is timed. The `aspect-heavy-process-changes` fixture provider performs the initial full transform, while its `prepare()` records target IDs and builds the custom updated-element set; only the second `processChanges()` is timed.

## Reporting and reliability

Every run writes:

- `samples.jsonl`: one record per warm-up or measured sample, including optional scenario metrics.
- `summary.json`: structured aggregate used by workflow reporting, with optional per-sample scenario metrics.
- `summary.csv`: compact aggregate for external analysis.

Compare reports only when these identity fields match:

- `reportSchemaVersion`
- `scenarioId`
- `fixtureId`
- `fixtureVersion`
- `fixtureRecipeHash`
- `fixtureSource` when an external standalone BIM is selected
- Every `fixtureGenerator` version

The reporter rejects mixed scenario or fixture identities within one report. A comparison sample also carries the worker-reported `workerPeakRssBytes`; the summary includes its measured values and median for each arm. This metric is independent of the scenario-endpoint `rssDeltaBytes` and the wall-time informational threshold.

| Field                    | Meaning                                                                  |
| ------------------------ | ------------------------------------------------------------------------ |
| `median`                 | Middle measured wall time                                                |
| `p90`, `p95`             | Linearly interpolated upper-percentile wall times                        |
| `mad`                    | Median absolute distance from the median                                 |
| `normalizedMad`          | MAD divided by the median                                                |
| `coefficientOfVariation` | Population standard deviation divided by the mean                        |
| `unstableSamples`        | Samples more than 15% away from the median                               |
| `varianceStatus`         | Reliability classification based on sample count, CV, and normalized MAD |

`stable` requires at least eight measured samples with both coefficient of
variation and normalized MAD at or below 5%. Fewer samples produce
`insufficient-samples`. An `unstable` run completed correctly but should not be
used as regression evidence.

Variance is currently advisory. Fixture correctness and the end-to-end scenario
budget are hard gates.

## Infrastructure tests

The harness tests validate the machinery without treating setup work as
performance evidence:

| Command                  | Coverage                                                                                                      |
| ------------------------ | ------------------------------------------------------------------------------------------------------------- |
| `test:quick-unit`        | Catalog lookup, environment resolution, descriptor identity, and statistics                                   |
| `test:quick-integration` | HubMock reconstruction, artifact construction/copying, database ownership, deterministic results, and cleanup |
| `test:quick-harness`     | Unit plus integration tests                                                                                   |
| `test:quick`             | The actual configured performance scenario                                                                    |

## Quick directory structure

```text
test/quick/
  QuickPerformance.test.ts
  assets/
    schemas/
  src/
    catalogs/
    cli/
    fixtures/
      providers/
      recipes/
      validation/
    framework/
    reporting/
    scenarios/
    support/
  tests/
    integration/
    support/
    unit/
  runtime/
```

The fixture CLI is compiled to native ESM under
`test/quick/runtime/.compiled/`. `runtime/package.json` creates an ESM-only
boundary for generated output without changing the package's TypeScript module
configuration.

## Weekly regression architecture

The weekly suite shares process-wide resources and therefore runs serially in
one Vitest worker with file parallelism disabled. Individual transformations and
downloads can run for hours, so the weekly entry point opts out of test and hook
timeouts.

### Collection

During Vitest collection, `TransformerRegression.test.ts`:

1. Loads environment configuration and authenticates.
2. Starts `IModelHost` with Hub access and `disableThinnedNativeInstanceWorkflow`.
3. Discovers and filters configured Hub iModels.
4. Adds the generated local iModel.
5. Loads built-in and optional comparison transformer modules.
6. Builds supported test-case/module combinations.

If collection fails after authentication or host startup, cleanup attempts to
release every initialized resource before rethrowing the original failure.

### Execution

For each selected iModel, the suite:

1. Downloads or generates a local `.bim` source and records report metadata.
2. Opens a fresh read-only source database for each test.
3. Runs every supported test-case/module combination.
4. Closes the source database after each test.

The raw-insert comparison runs after the per-iModel transform cases. Once all
tests finish, the suite exports `test/.output/report.csv`, shuts down
`IModelHost`, and signs out.

### Cases

- `identity transform (provenance)` (`createIdentityTransform`): full transform
  of the latest source into an empty target.
- `prepare-fork` (`createForkInitTransform`): fork initialization of the latest
  source.
- `process-changes (provenance)` (`createProcessChangesTransform`, which also
  requires `createIdentityTransform`): incremental synchronization. The case
  resolves a seed changeset N and an end changeset M from
  `PROCESS_CHANGES_RANGES`, or uses the last `PROCESS_CHANGES_LAST_K` changesets.
  Before timing anything, it downloads the source at N and at M, plus changesets
  N+1..M into the directory the transformer reads them from, so the timed run
  does not include those downloads. It then seeds an empty `StandaloneDb` target
  with the module's identity transform of source@N, reported as
  `seed time elapsed (seconds)`. Next it times schema processing plus
  `processChanges` from source@M starting at changeset N+1, reported as
  `time elapsed (seconds)`. The info of
  both rows records the range. iModels that are not on the Hub, such as the
  generated local iModel, are skipped.

### Registration

`RegressionTestRegistration.ts` creates the execution matrix; it does not run
tests or store results. Each test case names the factory required from
`TestTransformerModule`. Each loaded transformer module is paired only with the
cases it supports.

The module name is the human-readable identifier used in test names and reports.
Additional implementations can be loaded through `EXTRA_TRANSFORMERS`.

### Inputs and reporting

`template.env` documents weekly-suite configuration:

- `ITWIN_IDS`: iTwins from which test iModels are discovered.
- `IMODEL_IDS`: specific iModels to include, or `*` for every discovered iModel.
- `PROCESS_CHANGES_RANGES`: optional comma-separated `<iModelId>:<N>-<M>` or
  `<iModelId>:<N>` entries that fix the process-changes workload. The target is
  seeded at changeset N and synchronized through changeset M, or through the
  latest changeset when M is omitted. Fixed ranges keep results comparable
  across runs and transformer versions.
- `PROCESS_CHANGES_LAST_K`: number of latest changesets to process for iModels
  without an explicit range. Defaults to 10, so the workload moves as the iModel
  gains changesets.
- `EXTRA_TRANSFORMERS`: optional comparison module paths.
- `LOG_LEVEL`: iTwin logger verbosity.

CI uses headless authentication. Local weekly runs use the CLI authorization
client and require the OIDC and Hub configuration from `template.env`. Never
commit a populated `.env` file.

`@itwin/perf-tools` combines case measurements with iModel and branch metadata,
then writes `test/.output/report.csv`. That path and CSV format are the artifact
contract consumed by the hosted weekly performance pipeline.
