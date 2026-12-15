/*
 * Frozen dataset format shared by the prepare scripts, the runner, and both arms.
 * This module must not import any @itwin package so it compiles identically everywhere.
 */
import { createHash } from "node:crypto";
import * as fs from "node:fs";
import * as path from "node:path";

export const datasetManifestFileName = "manifest.json";
export const datasetFormatVersion = 1;

export interface ChangesetRef {
  readonly id: string;
  readonly index: number;
}

export interface FrozenChangeset extends ChangesetRef {
  readonly parentId: string;
  readonly changesType: number;
  readonly description: string;
  readonly briefcaseId: number;
  readonly pushDate: string;
  readonly userCreated: string;
  readonly size?: number;
  /** Path relative to the dataset directory. */
  readonly file: string;
}

export interface FrozenBriefcase {
  /** Path relative to the dataset directory. */
  readonly file: string;
  readonly changeset: ChangesetRef;
}

export interface FileDigest {
  readonly sha256: string;
  readonly bytes: number;
}

export interface DatasetManifest {
  readonly formatVersion: number;
  readonly name: string;
  readonly description?: string;
  readonly origin: "synthetic" | "hub";
  readonly iModelId: string;
  readonly iTwinId: string;
  /** Source iModel as of the base changeset. Input to full transforms and fork initialization. */
  readonly base: FrozenBriefcase;
  /** Source iModel as of the head changeset. Input to processChanges. */
  readonly head: FrozenBriefcase;
  /** Changesets base.index + 1 through head.index, in order. */
  readonly changesets: readonly FrozenChangeset[];
  /** Every file in the dataset except the manifest, keyed by relative path with forward slashes. */
  readonly files: Readonly<Record<string, FileDigest>>;
  readonly createdWith: {
    readonly coreBackend: string;
    readonly node: string;
    readonly createdAt: string;
  };
}

export function toPosix(relativePath: string): string {
  return relativePath.split(path.sep).join("/");
}

export async function sha256File(fileName: string): Promise<FileDigest> {
  const hash = createHash("sha256");
  let bytes = 0;
  for await (const chunk of fs.createReadStream(fileName)) {
    hash.update(chunk as Buffer);
    bytes += (chunk as Buffer).byteLength;
  }
  return { sha256: hash.digest("hex"), bytes };
}

export function readDatasetManifest(datasetDir: string): DatasetManifest {
  const manifest = JSON.parse(
    fs.readFileSync(path.join(datasetDir, datasetManifestFileName), "utf8")
  ) as DatasetManifest;
  if (manifest.formatVersion !== datasetFormatVersion)
    throw new Error(
      `Unsupported dataset format ${manifest.formatVersion} in ${datasetDir}`
    );
  const expected = manifest.base.changeset.index + 1;
  manifest.changesets.forEach((cs, i) => {
    if (cs.index !== expected + i)
      throw new Error(
        `Dataset ${manifest.name} changesets are not contiguous from ${expected}`
      );
  });
  const last = manifest.changesets.at(-1);
  if ((last?.index ?? manifest.base.changeset.index) !== manifest.head.changeset.index)
    throw new Error(
      `Dataset ${manifest.name} changesets do not end at head changeset ${manifest.head.changeset.index}`
    );
  return manifest;
}

export async function computeFileDigests(
  datasetDir: string,
  relativeFiles: readonly string[]
): Promise<Record<string, FileDigest>> {
  const files: Record<string, FileDigest> = {};
  for (const relative of [...relativeFiles].sort())
    files[toPosix(relative)] = await sha256File(path.join(datasetDir, relative));
  return files;
}

/** Re-hash every dataset file and throw if any differs from the manifest. */
export async function verifyDataset(datasetDir: string): Promise<DatasetManifest> {
  const manifest = readDatasetManifest(datasetDir);
  const actual = await computeFileDigests(datasetDir, Object.keys(manifest.files));
  for (const [file, digest] of Object.entries(manifest.files)) {
    const found = actual[file];
    if (found.sha256 !== digest.sha256 || found.bytes !== digest.bytes)
      throw new Error(`Dataset file ${file} does not match its manifest hash`);
  }
  return manifest;
}

/** Stable identity of the dataset content, independent of its location. */
export function datasetContentHash(manifest: DatasetManifest): string {
  const hash = createHash("sha256");
  for (const file of Object.keys(manifest.files).sort())
    hash.update(`${file}\0${manifest.files[file].sha256}\0`);
  return hash.digest("hex");
}
