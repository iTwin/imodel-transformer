/*
 * @itwin/imodel-transformer 2.x adapter (core 5.x API: explicit EditTxn targets). Bundled as ESM because 2.x is ESM-only.
 */
import { EditTxn, StandaloneDb } from "@itwin/core-backend";
import type { BriefcaseDb } from "@itwin/core-backend";
import { IModelTransformer, initializeBranchProvenance } from "@itwin/imodel-transformer";
import type { ArmAdapter, WorkloadHandle } from "../../common/adapter";
import { danglingReferencesBehavior } from "../../common/adapter";

function transformerHandle(
  transformer: IModelTransformer,
  editTxn: EditTxn,
  target: StandaloneDb,
  withSchemas: boolean
): WorkloadHandle {
  return {
    phases: [
      ...(withSchemas ? [{ name: "schemas", run: async () => transformer.processSchemas() }] : []),
      { name: "process", run: async () => transformer.process() },
      { name: "commit", run: () => editTxn.end() },
    ],
    output: target,
    dispose: () => {
      transformer.dispose();
      if (editTxn.isActive) editTxn.end("abandon");
    },
  };
}

export const adapter: ArmAdapter = {
  full(source, target, { provenance }) {
    const editTxn = new EditTxn(target, "benchmark full transform");
    editTxn.start();
    const transformer = new IModelTransformer(
      { source, target: editTxn },
      { enableProvenance: provenance, danglingReferencesBehavior }
    );
    return transformerHandle(transformer, editTxn, target, true);
  },

  forkInit(master: BriefcaseDb, branch: StandaloneDb) {
    // initializeBranchProvenance owns and saves its own EditTxn in 2.x.
    return {
      phases: [
        { name: "process", run: async () => void (await initializeBranchProvenance({ master, branch })) },
        { name: "commit", run: () => {} },
      ],
      output: branch,
      dispose: () => {},
    };
  },

  changes(source, target, startChangesetIndex) {
    const editTxn = new EditTxn(target, "benchmark process changes");
    editTxn.start();
    const transformer = new IModelTransformer(
      { source, target: editTxn },
      {
        argsForProcessChanges: { startChangeset: { index: startChangesetIndex } },
        danglingReferencesBehavior,
      }
    );
    return transformerHandle(transformer, editTxn, target, false);
  },

  convertToStandalone(fileName) {
    StandaloneDb.convertToStandalone(fileName);
  },
};
