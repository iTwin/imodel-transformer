/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/
import { BriefcaseDb } from "@itwin/core-backend";
import type { TestIModel } from "../TestContext";
import { TestTransformerModule } from "../TestTransformerModule";

type ReportCallback = (
  iModelName: string,
  valDescription: string,
  value: number,
  extraInfo?: Record<string, string | number>
) => void;

export interface TestCaseContext {
  sourceDb: BriefcaseDb;
  testIModel: TestIModel;
  transformerModule: TestTransformerModule;
  addReport: ReportCallback;
  /** Marks the current test as skipped. */
  skip: (reason: string) => never;
}
