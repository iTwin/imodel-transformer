/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/

export const DEFAULT_PROCESS_CHANGES_LAST_K = 10;

/** A configured range: the target is seeded at `seedIndex` and synchronized through `endIndex` (latest when omitted). */
export interface ProcessChangesRangeSpec {
  seedIndex: number;
  endIndex?: number;
}

/** Changesets `seedIndex + 1` through `endIndex` are processed. */
export interface ProcessChangesRange {
  seedIndex: number;
  endIndex: number;
}

export type ProcessChangesRangeResolution =
  | { kind: "run"; range: ProcessChangesRange; source: "explicit" | "lastK" }
  | { kind: "skip"; reason: string };

function parseIndex(text: string, entry: string): number {
  if (!/^\d+$/.test(text))
    throw new Error(
      `PROCESS_CHANGES_RANGES entry '${entry}' has an invalid changeset index '${text}'.`
    );
  return Number(text);
}

/**
 * Parses `PROCESS_CHANGES_RANGES`: comma-separated `<iModelId>:<N>-<M>` or `<iModelId>:<N>` entries.
 * `N` is the changeset index the target is seeded at; `M` is the last changeset to synchronize.
 */
export function parseProcessChangesRanges(
  value: string | undefined
): Map<string, ProcessChangesRangeSpec> {
  const ranges = new Map<string, ProcessChangesRangeSpec>();
  for (const rawEntry of value?.split(",") ?? []) {
    const entry = rawEntry.trim();
    if (entry === "") continue;
    const match =
      /^(?<iModelId>[^:\s]+)\s*:\s*(?<seed>[^-\s]+)\s*(?:-\s*(?<end>\S+))?$/.exec(
        entry
      );
    if (!match?.groups)
      throw new Error(
        `PROCESS_CHANGES_RANGES entry '${entry}' must look like '<iModelId>:<N>-<M>' or '<iModelId>:<N>'.`
      );
    const { iModelId, seed, end } = match.groups;
    if (ranges.has(iModelId))
      throw new Error(
        `PROCESS_CHANGES_RANGES lists iModel '${iModelId}' more than once.`
      );
    const seedIndex = parseIndex(seed, entry);
    const endIndex = end === undefined ? undefined : parseIndex(end, entry);
    if (endIndex !== undefined && endIndex <= seedIndex)
      throw new Error(
        `PROCESS_CHANGES_RANGES entry '${entry}' must end after its seed changeset.`
      );
    ranges.set(iModelId, { seedIndex, endIndex });
  }
  return ranges;
}

/** Parses `PROCESS_CHANGES_LAST_K`, the number of latest changesets to synchronize when an iModel has no explicit range. */
export function parseProcessChangesLastK(value: string | undefined): number {
  const text = value?.trim();
  if (!text) return DEFAULT_PROCESS_CHANGES_LAST_K;
  if (!/^\d+$/.test(text) || Number(text) < 1)
    throw new Error(
      `PROCESS_CHANGES_LAST_K must be a positive integer, got '${value}'.`
    );
  return Number(text);
}

export function resolveProcessChangesRange(args: {
  iModelId: string;
  /** Whether the iModel is on the iModels hub and so has changesets to download. */
  isHubIModel: boolean;
  latestIndex: number;
  ranges: ReadonlyMap<string, ProcessChangesRangeSpec>;
  lastK: number;
}): ProcessChangesRangeResolution {
  const { iModelId, isHubIModel, latestIndex, ranges, lastK } = args;
  if (!isHubIModel)
    return { kind: "skip", reason: "the iModel has no hub changeset history" };

  const spec = ranges.get(iModelId);
  if (spec) {
    const endIndex = spec.endIndex ?? latestIndex;
    if (endIndex > latestIndex)
      throw new Error(
        `PROCESS_CHANGES_RANGES ends iModel '${iModelId}' at changeset ${endIndex}, but its latest changeset is ${latestIndex}.`
      );
    if (endIndex <= spec.seedIndex)
      throw new Error(
        `PROCESS_CHANGES_RANGES seeds iModel '${iModelId}' at changeset ${spec.seedIndex}, which leaves no changesets to process before ${endIndex}.`
      );
    return {
      kind: "run",
      range: { seedIndex: spec.seedIndex, endIndex },
      source: "explicit",
    };
  }

  if (latestIndex < 1)
    return { kind: "skip", reason: "the iModel has no changesets" };
  return {
    kind: "run",
    range: {
      seedIndex: Math.max(0, latestIndex - lastK),
      endIndex: latestIndex,
    },
    source: "lastK",
  };
}
