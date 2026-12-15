/*
 * Messages exchanged between the runner and arm workers. No @itwin imports.
 */

export const workloads = ["full", "full-noprov", "fork-init", "changes"] as const;
export type Workload = (typeof workloads)[number];

export const workloadDescriptions: Readonly<Record<Workload, string>> = {
  full: "processSchemas() + process() (processAll) from the base iModel into an empty StandaloneDb, provenance on (defaults)",
  "full-noprov": "processSchemas() + process() (processAll) from the base iModel into an empty StandaloneDb, noProvenance: true",
  "fork-init": "initializeBranchProvenance() on a standalone copy of the base iModel",
  changes: "process() with argsForProcessChanges (processChanges) replaying base+1..head onto this arm's own full-transform target",
};

export interface WorkerRequest {
  readonly kind: "sample" | "seed";
  readonly armLabel: string;
  readonly datasetDir: string;
  readonly workload: Workload;
  /** Scratch directory owned by this worker; created and deleted by the runner. */
  readonly workDir: string;
  /** Changes workload input (sample) or output (seed): this arm's full-transform target at base. */
  readonly seedTargetFile?: string;
  readonly sample: number;
  readonly measured: boolean;
  readonly resultFile: string;
}

export interface PhaseTiming {
  readonly name: string;
  readonly wallMs: number;
  readonly cpuUserMs: number;
  readonly cpuSystemMs: number;
}

export interface OutputDigest {
  /** sha256 over the sorted counts. */
  readonly hash: string;
  /** Row counts keyed by `<category>:<schema>:<class>`. */
  readonly counts: Readonly<Record<string, number>>;
  /** Id-independent hash of element class, code value, label, and 3d placement. */
  readonly elementContentHash: string;
}

export interface WorkerResult {
  readonly armLabel: string;
  readonly kind: WorkerRequest["kind"];
  readonly workload: Workload;
  readonly sample: number;
  readonly measured: boolean;
  readonly transformerVersion: string;
  /** Resolved transformer package directory; proves which install the worker loaded. */
  readonly transformerPackageDir: string;
  readonly coreBackendVersion: string;
  readonly nodeVersion: string;
  readonly pid: number;
  readonly startedAt: string;
  readonly phases: readonly PhaseTiming[];
  readonly totalWallMs: number;
  readonly totalCpuMs: number;
  /** process.resourceUsage().maxRSS for the whole worker lifetime, in bytes. */
  readonly peakRssBytes: number;
  readonly digest: OutputDigest;
}
