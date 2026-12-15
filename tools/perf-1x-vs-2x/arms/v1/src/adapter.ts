/*
 * @itwin/imodel-transformer 1.x adapter (core 4.x API: IModelDb targets, no EditTxn).
 */
import { IModelHost } from "@itwin/core-backend";
import type { BriefcaseDb, StandaloneDb } from "@itwin/core-backend";
import { Guid, OpenMode } from "@itwin/core-bentley";
import { BriefcaseIdValue } from "@itwin/core-common";
import { IModelTransformer, initializeBranchProvenance } from "@itwin/imodel-transformer";
import type { ArmAdapter, WorkloadHandle } from "../../common/adapter";
import { danglingReferencesBehavior } from "../../common/adapter";

function transformerHandle(
  transformer: IModelTransformer,
  target: StandaloneDb,
  withSchemas: boolean
): WorkloadHandle {
  return {
    phases: [
      ...(withSchemas ? [{ name: "schemas", run: async () => transformer.processSchemas() }] : []),
      { name: "process", run: async () => transformer.process() },
      { name: "commit", run: () => target.saveChanges() },
    ],
    output: target,
    dispose: () => transformer.dispose(),
  };
}

export const adapter: ArmAdapter = {
  full(source, target, { provenance }) {
    const transformer = new IModelTransformer(source, target, {
      noProvenance: !provenance,
      danglingReferencesBehavior,
    });
    return transformerHandle(transformer, target, true);
  },

  forkInit(master: BriefcaseDb, branch: StandaloneDb) {
    return {
      phases: [
        { name: "process", run: async () => void (await initializeBranchProvenance({ master, branch })) },
        { name: "commit", run: () => branch.saveChanges() },
      ],
      output: branch,
      dispose: () => {},
    };
  },

  changes(source, target, startChangesetIndex) {
    const transformer = new IModelTransformer(source, target, {
      argsForProcessChanges: { startChangeset: { index: startChangesetIndex } },
      danglingReferencesBehavior,
    });
    return transformerHandle(transformer, target, false);
  },

  // Same steps as the 1.2.0 performance tests' setToStandalone; core 4 has no public helper.
  convertToStandalone(fileName) {
    // eslint-disable-next-line deprecation/deprecation
    const nativeDb = new IModelHost.platform.DgnDb();
    nativeDb.openIModel(fileName, OpenMode.ReadWrite);
    nativeDb.setITwinId(Guid.empty);
    nativeDb.saveChanges();
    nativeDb.deleteAllTxns();
    nativeDb.resetBriefcaseId(BriefcaseIdValue.Unassigned);
    nativeDb.saveLocalValue("StandaloneEdit", JSON.stringify({ txns: true }));
    nativeDb.saveChanges();
    nativeDb.closeFile();
  },
};
