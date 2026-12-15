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
  /** Case-specific details merged into the report row's info. */
  extraInfo?: Record<string, string | number>
) => void;

export interface TestCaseContext {
  /** The source briefcase at the latest changeset, opened read-only. */
  sourceDb: BriefcaseDb;
  testIModel: TestIModel;
  transformerModule: TestTransformerModule;
  addReport: ReportCallback;
  /** Marks the test as skipped and stops it. */
  skip: (reason: string) => never;
}
