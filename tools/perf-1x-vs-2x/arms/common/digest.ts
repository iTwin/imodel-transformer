import { createHash } from "node:crypto";
import * as fs from "node:fs";
import type { IModelDb } from "@itwin/core-backend";
import type { OutputDigest } from "../../shared/protocol";

const categories: ReadonlyArray<readonly [string, string]> = [
  ["model", "bis.Model"],
  ["element", "bis.Element"],
  ["aspect", "bis.ElementAspect"],
  ["refers", "bis.ElementRefersToElements"],
  ["drives", "bis.ElementDrivesElement"],
];

/** Row counts by class for the main BIS hierarchies; enough to catch a broken or partial transform. */
export async function computeDigest(db: IModelDb): Promise<OutputDigest> {
  const counts: Record<string, number> = {};
  for (const [category, rootClass] of categories) {
    const reader = db.createQueryReader(
      `SELECT ec_classname(ECClassId) AS c, COUNT(*) AS n FROM ${rootClass} GROUP BY ECClassId`,
      undefined,
      { usePrimaryConn: true }
    );
    while (await reader.step())
      counts[`${category}:${String(reader.current[0])}`] = Number(reader.current[1]);
  }
  const sorted = Object.keys(counts)
    .sort()
    .map((key) => `${key}=${counts[key]}`)
    .join("\n");
  const elementContentHash = await hashElementContent(db);
  return {
    hash: createHash("sha256").update(sorted).update(`\n${elementContentHash}`).digest("hex"),
    counts,
    elementContentHash,
  };
}

// Core 5 may return NULL where core 4 returns 0 (e.g. zero rotation angles), so treat them the same.
const round = (v: unknown) => (typeof v === "number" ? v : 0).toFixed(6);

/**
 * Order- and id-independent hash over element class, code value, label, and 3d placement, so updates
 * are verified too. Ids and federation GUIDs are excluded because they may be assigned independently.
 */
async function hashElementContent(db: IModelDb): Promise<string> {
  const lines: string[] = [];
  const reader = db.createQueryReader(
    `SELECT ec_classname(e.ECClassId), e.CodeValue, e.UserLabel, g.Origin.X, g.Origin.Y, g.Origin.Z, g.Yaw, g.Pitch, g.Roll
     FROM bis.Element e LEFT JOIN bis.GeometricElement3d g ON g.ECInstanceId = e.ECInstanceId`,
    undefined,
    { usePrimaryConn: true }
  );
  while (await reader.step()) {
    const r = reader.current;
    lines.push([String(r[0]), r[1] ?? "", r[2] ?? "", ...[3, 4, 5, 6, 7, 8].map((i) => round(r[i]))].join("|"));
  }
  lines.sort();
  if (process.env.BENCH_DUMP_CONTENT) fs.writeFileSync(process.env.BENCH_DUMP_CONTENT, lines.join("\n"));
  return createHash("sha256").update(lines.join("\n")).digest("hex");
}
