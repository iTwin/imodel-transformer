/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/

import { describe, expect, it } from "vitest";
import {
  parseProcessChangesLastK,
  parseProcessChangesRanges,
  resolveProcessChangesRange,
} from "../ProcessChangesRange";

describe("parseProcessChangesRanges", () => {
  it("parses ranges with and without an end changeset", () => {
    expect(parseProcessChangesRanges(" model-a:10-25 , model-b:7 ,")).toEqual(
      new Map([
        ["model-a", { seedIndex: 10, endIndex: 25 }],
        ["model-b", { seedIndex: 7, endIndex: undefined }],
      ])
    );
    expect(parseProcessChangesRanges(undefined).size).toBe(0);
  });

  it.each(["model-a", "model-a:x-3", "model-a:5-5", "model-a:1-2,model-a:3"])(
    "rejects '%s'",
    (value) => {
      expect(() => parseProcessChangesRanges(value)).toThrow(
        /PROCESS_CHANGES_RANGES/
      );
    }
  );
});

describe("parseProcessChangesLastK", () => {
  it("defaults to 10 and rejects non-positive values", () => {
    expect(parseProcessChangesLastK(undefined)).toBe(10);
    expect(parseProcessChangesLastK("3")).toBe(3);
    expect(() => parseProcessChangesLastK("0")).toThrow(/positive integer/);
  });
});

describe("resolveProcessChangesRange", () => {
  const ranges = parseProcessChangesRanges("explicit:40-60,open:40");
  const resolve = (iModelId: string, latestIndex: number, isHubIModel = true) =>
    resolveProcessChangesRange({
      iModelId,
      isHubIModel,
      latestIndex,
      ranges,
      lastK: 10,
    });

  it("uses explicit ranges, ending at the latest changeset when open", () => {
    expect(resolve("explicit", 100)).toEqual({
      kind: "run",
      range: { seedIndex: 40, endIndex: 60 },
      source: "explicit",
    });
    expect(resolve("open", 100)).toMatchObject({
      range: { seedIndex: 40, endIndex: 100 },
    });
  });

  it("rejects explicit ranges past the latest changeset", () => {
    expect(() => resolve("explicit", 50)).toThrow(/latest changeset is 50/);
    expect(() => resolve("open", 40)).toThrow(/no changesets to process/);
  });

  it("falls back to the last K changesets", () => {
    expect(resolve("other", 100)).toEqual({
      kind: "run",
      range: { seedIndex: 90, endIndex: 100 },
      source: "lastK",
    });
    expect(resolve("other", 4)).toMatchObject({
      range: { seedIndex: 0, endIndex: 4 },
    });
  });

  it("skips iModels without changeset history", () => {
    expect(resolve("explicit", 100, false)).toMatchObject({ kind: "skip" });
    expect(resolve("other", 0)).toMatchObject({ kind: "skip" });
  });
});
