/*
 * Freeze an iModel's base/head briefcases and the changesets between them into a dataset directory.
 * Runs with core 4.x so every file it writes can be opened by both arms.
 */
import * as fs from "node:fs";
import * as path from "node:path";
import { BriefcaseManager, IModelHost } from "@itwin/core-backend";
import { AccessToken } from "@itwin/core-bentley";
import { BriefcaseIdValue, ChangesetProps, IModelVersion } from "@itwin/core-common";
import {
  computeFileDigests,
  DatasetManifest,
  datasetFormatVersion,
  datasetManifestFileName,
  FrozenChangeset,
  toPosix,
} from "../../shared/dataset";

export interface FreezeArgs {
  readonly accessToken: AccessToken;
  readonly iTwinId: string;
  readonly iModelId: string;
  readonly baseIndex: number;
  readonly headIndex: number;
  readonly outDir: string;
  readonly name: string;
  readonly description?: string;
  readonly origin: DatasetManifest["origin"];
}

function coreBackendVersion(): string {
  // eslint-disable-next-line @typescript-eslint/no-require-imports
  return (require("@itwin/core-backend/package.json") as { version: string }).version;
}

async function changesetAt(args: FreezeArgs, index: number): Promise<{ id: string; index: number }> {
  if (index === 0) return { id: "", index: 0 };
  const cs = await IModelHost.hubAccess.queryChangeset({
    accessToken: args.accessToken,
    iModelId: args.iModelId,
    changeset: { index },
  });
  return { id: cs.id, index: cs.index };
}

async function downloadAsOf(args: FreezeArgs, changeset: { id: string }, fileName: string) {
  const asOf = changeset.id === "" ? IModelVersion.first() : IModelVersion.asOfChangeSet(changeset.id);
  const props = await BriefcaseManager.downloadBriefcase({
    accessToken: args.accessToken,
    iTwinId: args.iTwinId,
    iModelId: args.iModelId,
    briefcaseId: BriefcaseIdValue.Unassigned,
    asOf: asOf.toJSON(),
    fileName,
    onProgress: (loaded, total) => {
      if (total > 0) process.stdout.write(`\r  ${path.basename(fileName)} ${((100 * loaded) / total).toFixed(0)}%   `);
      return 0;
    },
  });
  process.stdout.write("\n");
  return props;
}

export async function freezeDataset(args: FreezeArgs): Promise<DatasetManifest> {
  if (args.headIndex <= args.baseIndex)
    throw new Error(`head (${args.headIndex}) must be after base (${args.baseIndex})`);
  if (fs.existsSync(args.outDir) && fs.readdirSync(args.outDir).length > 0)
    throw new Error(`${args.outDir} already exists and is not empty`);
  fs.mkdirSync(path.join(args.outDir, "changesets"), { recursive: true });

  const base = await changesetAt(args, args.baseIndex);
  const head = await changesetAt(args, args.headIndex);

  console.log(`Downloading base briefcase at changeset #${base.index}`);
  await downloadAsOf(args, base, path.join(args.outDir, "base.bim"));
  console.log(`Downloading head briefcase at changeset #${head.index}`);
  await downloadAsOf(args, head, path.join(args.outDir, "head.bim"));

  console.log(`Downloading changesets #${base.index + 1}..#${head.index}`);
  const scratch = path.join(args.outDir, ".download");
  const downloaded = await IModelHost.hubAccess.downloadChangesets({
    accessToken: args.accessToken,
    iModelId: args.iModelId,
    range: { first: base.index + 1, end: head.index },
    targetDir: scratch,
  });
  const changesets: FrozenChangeset[] = [];
  for (const cs of [...downloaded].sort((a, b) => a.index - b.index)) {
    const file = toPosix(path.join("changesets", `${cs.index}_${cs.id}.cs`));
    fs.copyFileSync(cs.pathname, path.join(args.outDir, file));
    const props: ChangesetProps = cs;
    changesets.push({
      id: props.id,
      index: props.index,
      parentId: props.parentId,
      changesType: props.changesType,
      description: props.description,
      briefcaseId: props.briefcaseId,
      pushDate: props.pushDate,
      userCreated: props.userCreated,
      size: props.size,
      file,
    });
  }
  fs.rmSync(scratch, { recursive: true, force: true });

  console.log("Hashing dataset files");
  const files = await computeFileDigests(args.outDir, [
    "base.bim",
    "head.bim",
    ...changesets.map((cs) => cs.file),
  ]);
  const manifest: DatasetManifest = {
    formatVersion: datasetFormatVersion,
    name: args.name,
    description: args.description,
    origin: args.origin,
    iModelId: args.iModelId,
    iTwinId: args.iTwinId,
    base: { file: "base.bim", changeset: base },
    head: { file: "head.bim", changeset: head },
    changesets,
    files,
    createdWith: {
      coreBackend: coreBackendVersion(),
      node: process.version,
      createdAt: new Date().toISOString(),
    },
  };
  fs.writeFileSync(
    path.join(args.outDir, datasetManifestFileName),
    `${JSON.stringify(manifest, undefined, 2)}\n`
  );
  console.log(`Dataset written to ${args.outDir}`);
  return manifest;
}
