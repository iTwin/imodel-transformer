/*
 * An offline BackendHubAccess that serves changeset metadata and files from a frozen dataset.
 * Both transformer versions resolve and download changesets through IModelHost's hub access during
 * processChanges, so this keeps the network out of every measurement while exercising the same code path.
 */
import * as fs from "node:fs";
import * as path from "node:path";
import type { BackendHubAccess } from "@itwin/core-backend";
import type { ChangesetFileProps, ChangesetProps } from "@itwin/core-common";
import type { DatasetManifest, FrozenChangeset } from "../../shared/dataset";

interface ChangesetSelector {
  readonly id?: string;
  readonly index?: number;
}

export function createLocalHubAccess(
  datasetDir: string,
  manifest: DatasetManifest
): BackendHubAccess {
  const byIndex = new Map<number, FrozenChangeset>();
  for (const cs of manifest.changesets) byIndex.set(cs.index, cs);

  const toProps = (cs: FrozenChangeset): ChangesetProps => ({
    id: cs.id,
    index: cs.index,
    parentId: cs.parentId,
    changesType: cs.changesType,
    description: cs.description,
    briefcaseId: cs.briefcaseId,
    pushDate: cs.pushDate,
    userCreated: cs.userCreated,
    size: cs.size ?? 0,
  });

  const baseProps: ChangesetProps = {
    id: manifest.base.changeset.id,
    index: manifest.base.changeset.index,
    parentId: "",
    changesType: 0,
    description: "frozen dataset base",
    briefcaseId: 0,
    pushDate: "",
    userCreated: "",
    size: 0,
  };

  const checkIModel = (iModelId: string) => {
    if (iModelId !== manifest.iModelId)
      throw new Error(
        `LocalHubAccess serves only iModel ${manifest.iModelId}; got ${iModelId}`
      );
  };

  const find = (selector: ChangesetSelector): ChangesetProps => {
    if (selector.index !== undefined) {
      if (selector.index === baseProps.index) return baseProps;
      const cs = byIndex.get(selector.index);
      if (cs) return toProps(cs);
    } else if (selector.id !== undefined) {
      if (selector.id === baseProps.id) return baseProps;
      const cs = manifest.changesets.find((c) => c.id === selector.id);
      if (cs) return toProps(cs);
    }
    throw new Error(
      `LocalHubAccess: changeset ${JSON.stringify(selector)} is not in dataset ${manifest.name}`
    );
  };

  const materialize = (cs: FrozenChangeset, targetDir: string): ChangesetFileProps => {
    const pathname = path.join(targetDir, path.basename(cs.file));
    if (!fs.existsSync(pathname)) {
      fs.mkdirSync(targetDir, { recursive: true });
      fs.copyFileSync(path.join(datasetDir, cs.file), pathname);
    }
    return { ...toProps(cs), pathname };
  };

  const range = (first: number, end: number | undefined): FrozenChangeset[] => {
    const last = end ?? manifest.head.changeset.index;
    const result: FrozenChangeset[] = [];
    for (let i = first; i <= last; ++i) {
      const cs = byIndex.get(i);
      if (!cs)
        throw new Error(
          `LocalHubAccess: changeset #${i} is not in dataset ${manifest.name} (available ${manifest.base.changeset.index + 1}..${manifest.head.changeset.index})`
        );
      result.push(cs);
    }
    return result;
  };

  const implemented = {
    async queryChangeset(arg: { iModelId: string; changeset: ChangesetSelector }) {
      checkIModel(arg.iModelId);
      return find(arg.changeset);
    },
    async queryChangesets(arg: { iModelId: string; range?: { first: number; end?: number } }) {
      checkIModel(arg.iModelId);
      return range(arg.range?.first ?? manifest.base.changeset.index + 1, arg.range?.end).map(toProps);
    },
    async getLatestChangeset(arg: { iModelId: string }) {
      checkIModel(arg.iModelId);
      return find({ index: manifest.head.changeset.index });
    },
    async downloadChangeset(arg: { iModelId: string; changeset: ChangesetSelector; targetDir: string }) {
      checkIModel(arg.iModelId);
      const props = find(arg.changeset);
      const cs = byIndex.get(props.index);
      if (!cs) throw new Error(`LocalHubAccess: changeset #${props.index} has no file`);
      return materialize(cs, arg.targetDir);
    },
    async downloadChangesets(arg: { iModelId: string; range: { first: number; end?: number }; targetDir: string }) {
      checkIModel(arg.iModelId);
      return range(arg.range.first, arg.range.end).map((cs) => materialize(cs, arg.targetDir));
    },
  };

  // Anything the transformers call beyond these methods is a surprise worth failing loudly on.
  return new Proxy(implemented, {
    get(target, prop, receiver) {
      if (prop in target) return Reflect.get(target, prop, receiver);
      if (typeof prop === "symbol" || prop === "then") return undefined;
      return () => {
        throw new Error(`LocalHubAccess.${String(prop)} is not supported by the frozen dataset`);
      };
    },
  }) as unknown as BackendHubAccess;
}

/** Copy the frozen changesets where BriefcaseManager expects downloads, so no copy happens while timing. */
export function precacheChangesets(
  datasetDir: string,
  manifest: DatasetManifest,
  changesetsDir: string
): void {
  fs.mkdirSync(changesetsDir, { recursive: true });
  for (const cs of manifest.changesets)
    fs.copyFileSync(
      path.join(datasetDir, cs.file),
      path.join(changesetsDir, path.basename(cs.file))
    );
}
