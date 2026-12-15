/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/

import {
  BriefcaseManager,
  IModelHost,
  RequestNewBriefcaseArg,
} from "@itwin/core-backend";
import { Logger } from "@itwin/core-bentley";
import {
  ChangesetIndexAndId,
  IModelVersion,
  IModelVersionProps,
  LocalBriefcaseProps,
} from "@itwin/core-common";
import { AccessTokenAdapter } from "@itwin/imodels-access-common";
import { IModelsClient } from "@itwin/imodels-client-authoring";
import assert from "node:assert";
import { generateTestIModel } from "./iModelUtils";

const loggerCategory = "TestContext";

export interface TestIModel {
  name: string;
  iModelId: string;
  iTwinId: string;
  tShirtSize: string;
  /** Whether the iModel lives on the iModels hub, so older versions and changesets can be downloaded. */
  isHubIModel: boolean;
  getFileName(): Promise<string>;
}

const iTwinIdStr = process.env.ITWIN_IDS;
assert(iTwinIdStr, "no iTwins entered");
export const testITwinIds = iTwinIdStr.split(",");

type TShirtSize = "s" | "m" | "l" | "xl" | "unknown";

export function getTShirtSizeFromName(name: string): TShirtSize {
  return (
    (/^(?<size>s|m|l|xl)\s*-/i
      .exec(name)
      ?.groups?.size?.toLowerCase() as TShirtSize) ?? "unknown"
  );
}

export async function* getTestIModels(
  hubClient: IModelsClient,
  filter: (iModel: TestIModel) => boolean
) {
  assert(IModelHost.authorizationClient !== undefined);

  for (const iTwinId of testITwinIds) {
    const iModels = hubClient.iModels.getMinimalList({
      authorization: AccessTokenAdapter.toAuthorizationCallback(async () => {
        const authClient = IModelHost.authorizationClient;
        if (!authClient) {
          throw new Error("Authorization client is not initialized");
        }
        const authTok = await authClient.getAccessToken();
        return authTok;
      }),
      urlParams: { iTwinId },
    });

    for await (const iModel of iModels) {
      const iModelId = iModel.id;
      const iModelToCheck: TestIModel = {
        name: iModel.displayName,
        iModelId,
        iTwinId,
        tShirtSize: getTShirtSizeFromName(iModel.displayName),
        isHubIModel: true,
        async getFileName(): Promise<string> {
          const _briefcase = await downloadBriefcase({ iModelId, iTwinId }); // note not downloadAndOpen
          return _briefcase.fileName;
        },
      };
      if (filter(iModelToCheck)) {
        yield iModelToCheck;
      }
    }
  }

  yield generateTestIModel({
    numElements: 100_000,
    fedGuids: true,
    fileName: "testIModel-fedguids-true.bim",
  });
}

/** Downloads the briefcase at the latest changeset, or at `asOfChangesetIndex` when given; reuses a cached briefcase at that changeset. */
export async function downloadBriefcase(
  briefcaseArg: Pick<RequestNewBriefcaseArg, "iModelId" | "iTwinId">,
  asOfChangesetIndex?: number
): Promise<LocalBriefcaseProps> {
  const PROGRESS_FREQ_MS = 2000;
  let nextProgressUpdate = Date.now() + PROGRESS_FREQ_MS;

  let changeset: ChangesetIndexAndId;
  let asOf: IModelVersionProps | undefined;
  if (asOfChangesetIndex === undefined) {
    changeset = await BriefcaseManager.getLatestChangeset({
      iModelId: briefcaseArg.iModelId,
    });
  } else if (asOfChangesetIndex === 0) {
    changeset = { index: 0, id: "" };
    asOf = IModelVersion.first().toJSON();
  } else {
    changeset = await BriefcaseManager.queryChangeset({
      iModelId: briefcaseArg.iModelId,
      changeset: { index: asOfChangesetIndex },
    });
    asOf = IModelVersion.asOfChangeSet(changeset.id).toJSON();
  }

  assert(IModelHost.authorizationClient !== undefined, "auth client undefined");
  const briefcaseProps = BriefcaseManager.getCachedBriefcases(
    briefcaseArg.iModelId
  ).find((b) => b.changeset.id === changeset.id);

  const briefcase =
    briefcaseProps ??
    (await BriefcaseManager.downloadBriefcase({
      ...briefcaseArg,
      asOf,
      accessToken: await IModelHost.authorizationClient.getAccessToken(),
      onProgress(loadedBytes, totalBytes) {
        if (
          (totalBytes !== 0 && Date.now() > nextProgressUpdate) ||
          loadedBytes === totalBytes
        ) {
          if (loadedBytes === totalBytes)
            Logger.logTrace(loggerCategory, "Briefcase download completed");
          const asMb = (n: number) => (n / (1024 * 1024)).toFixed(2);
          if (loadedBytes < totalBytes)
            Logger.logTrace(
              loggerCategory,
              `Downloaded ${asMb(loadedBytes)} of ${asMb(totalBytes)}`
            );
          nextProgressUpdate = Date.now() + PROGRESS_FREQ_MS;
        }
        return 0;
      },
    }));

  return briefcase;
}

/**
 * Downloads changesets `first` through `end` into the directory the transformer reads them from,
 * so that a later `processChanges` finds them cached instead of downloading while timed.
 */
export async function downloadChangesets(
  iModelId: string,
  first: number,
  end: number
): Promise<void> {
  await BriefcaseManager.downloadChangesets({
    iModelId,
    range: { first, end },
    // eslint-disable-next-line @itwin/no-internal -- must match the directory the transformer downloads changesets into.
    targetDir: BriefcaseManager.getChangeSetsPath(iModelId),
  });
}
