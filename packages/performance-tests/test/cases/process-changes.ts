/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/
/*
 * Incremental synchronization: seed a target with an identity transform of the source at changeset N,
 * then time processChanges over changesets N+1..M.
 */
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { BriefcaseDb, StandaloneDb } from "@itwin/core-backend";
import { Logger, StopWatch } from "@itwin/core-bentley";
import {
  parseProcessChangesLastK,
  parseProcessChangesRanges,
  resolveProcessChangesRange,
} from "../ProcessChangesRange";
import {
  downloadBriefcase,
  downloadChangesets,
  versionAsOfChangesetIndex,
} from "../TestContext";
import { initOutputFile, timed } from "../TestUtils";
import { TestCaseContext } from "./TestCaseContext";

const loggerCategory = "Transformer Performance Tests Process Changes";
const outputDir = path.join(__dirname, ".output");

export default async function processChanges(context: TestCaseContext) {
  const { sourceDb, testIModel, transformerModule, addReport, skip } = context;
  if (
    !transformerModule.createIdentityTransform ||
    !transformerModule.createProcessChangesTransform
  ) {
    throw Error(
      "The process-changes case needs createIdentityTransform and createProcessChangesTransform on the module."
    );
  }

  const latestIndex = sourceDb.changeset.index ?? 0;
  const resolution = resolveProcessChangesRange({
    iModelId: testIModel.iModelId,
    isHubIModel: testIModel.isHubIModel,
    latestIndex,
    ranges: parseProcessChangesRanges(process.env.PROCESS_CHANGES_RANGES),
    lastK: parseProcessChangesLastK(process.env.PROCESS_CHANGES_LAST_K),
  });
  if (resolution.kind === "skip") return skip(resolution.reason);

  const { seedIndex, endIndex } = resolution.range;
  const startChangesetIndex = seedIndex + 1;
  const extraInfo = {
    "Seed changeset": seedIndex,
    "Changesets processed": `${startChangesetIndex}-${endIndex}`,
    "Changeset range source": resolution.source,
  };
  Logger.logInfo(
    loggerCategory,
    `seeding at changeset ${seedIndex}, processing changesets ${startChangesetIndex}-${endIndex} (${resolution.source})`
  );

  // Untimed setup: download both versions and the changesets to process.
  const iModelId = testIModel.iModelId;
  const briefcaseArg = { iModelId, iTwinId: testIModel.iTwinId };
  const seedSourceProps = await downloadBriefcase({
    ...briefcaseArg,
    asOf: await versionAsOfChangesetIndex(iModelId, seedIndex),
  });
  const endSourceFileName =
    endIndex === latestIndex
      ? undefined
      : (
          await downloadBriefcase({
            ...briefcaseArg,
            asOf: await versionAsOfChangesetIndex(iModelId, endIndex),
          })
        ).fileName;
  await downloadChangesets(iModelId, startChangesetIndex, endIndex);

  const targetPath = initOutputFile(
    `process-changes-${sourceDb.iModelId}-target.bim`,
    outputDir
  );
  // processChanges records target changeset indices in provenance, so the target cannot be a snapshot.
  const targetDb = StandaloneDb.createEmpty(targetPath, {
    rootSubject: { name: sourceDb.name },
  });
  const endSourceDb = endSourceFileName
    ? await BriefcaseDb.open({ fileName: endSourceFileName, readonly: true })
    : sourceDb;
  let seedTimer: StopWatch | undefined;
  let timer: StopWatch | undefined;
  try {
    const seedSourceDb = await BriefcaseDb.open({
      fileName: seedSourceProps.fileName,
      readonly: true,
    });
    try {
      const seedTransformer = await transformerModule.createIdentityTransform(
        seedSourceDb,
        targetDb
      );
      // 1.x processAll does not save; 2.x commits in its EditTxn, so the commit is timed in both.
      [seedTimer] = await timed(async () => {
        await seedTransformer.run();
        targetDb.saveChanges();
      });
    } finally {
      seedSourceDb.close();
    }
    Logger.logInfo(loggerCategory, `seed time: ${seedTimer.elapsedSeconds}`);

    const transformer = await transformerModule.createProcessChangesTransform(
      endSourceDb,
      targetDb,
      { startChangesetIndex }
    );
    [timer] = await timed(async () => transformer.run());
    Logger.logInfo(
      loggerCategory,
      `process changes time: ${timer.elapsedSeconds}`
    );
  } catch (err: any) {
    Logger.logInfo(loggerCategory, `An error was encountered: ${err.message}`);
    const schemaDumpDir = fs.mkdtempSync(
      path.join(os.tmpdir(), "process-changes-test-schemas-dump-")
    );
    // eslint-disable-next-line @itwin/no-internal, deprecation/deprecation
    endSourceDb.nativeDb.exportSchemas(schemaDumpDir);
    Logger.logInfo(loggerCategory, `dumped schemas to: ${schemaDumpDir}`);
    throw err;
  } finally {
    addReport(
      sourceDb.name,
      "seed time elapsed (seconds)",
      seedTimer?.elapsedSeconds ?? -1,
      extraInfo
    );
    addReport(
      sourceDb.name,
      "time elapsed (seconds)",
      timer?.elapsedSeconds ?? -1,
      extraInfo
    );
    targetDb.close();
    if (endSourceDb !== sourceDb) endSourceDb.close();
  }
}
