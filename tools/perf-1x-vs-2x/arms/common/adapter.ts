/*
 * The contract each arm implements with its own transformer API.
 * Only phases are timed. Construction happens before timing and dispose happens after it.
 */
import type { BriefcaseDb, IModelDb, StandaloneDb } from "@itwin/core-backend";

/** Pinned in both arms because the defaults differ (1.x "reject", 2.x "ignore"). */
export const danglingReferencesBehavior = "ignore" as const;

export interface TimedPhase {
  readonly name: string;
  run(): Promise<void> | void;
}

export interface WorkloadHandle {
  readonly phases: readonly TimedPhase[];
  /** Database to digest after the phases complete. */
  readonly output: IModelDb;
  /** Release transformer/transaction resources. Must not throw if a phase failed. */
  dispose(): void;
}

export interface ArmAdapter {
  full(source: BriefcaseDb, target: StandaloneDb, options: { provenance: boolean }): WorkloadHandle;
  forkInit(master: BriefcaseDb, branch: StandaloneDb): WorkloadHandle;
  changes(source: BriefcaseDb, target: StandaloneDb, startChangesetIndex: number): WorkloadHandle;
  /** Turn a copied briefcase file into a standalone iModel that can be opened read/write. Not timed. */
  convertToStandalone(fileName: string): void;
}
