/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/

import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { EditTxn } from "@itwin/core-backend";
import { configureFixture } from "../../src/fixtures/FixtureRecipe.js";
import { FixtureTopology } from "../../src/fixtures/FixtureDescriptor.js";
import {
  getFixtureProvider,
  PreparedDataset,
  requireLiveHubDataset,
  requireStandaloneDataset,
} from "../../src/fixtures/FixtureProvider.js";
import { aspectHeavyNoopRecipe } from "../../src/fixtures/recipes/aspectHeavyNoop.js";
import { BenchmarkScenario } from "../../src/framework/BenchmarkScenario.js";
import {
  aspectHeavyNoop,
  aspectHeavyProcessChanges,
  aspectHeavyTargetEdits,
} from "../../src/scenarios/aspectHeavyNoop.js";
import {
  shutdownQuickIModelHost,
  startQuickIModelHost,
} from "../../src/framework/QuickIModelHost.js";

const elementCount = 5;
const aspectsPerElement = 3;
const aspectCount = elementCount * aspectsPerElement;

function targetDbOf(dataset: PreparedDataset) {
  return dataset.topology === "source-and-empty-target"
    ? requireLiveHubDataset(dataset).hub.targetDb
    : requireStandaloneDataset(dataset).targetDb;
}

// An unchanged source and target need no aspect writes, and every target aspect keeps its ID.
const noWrites = {
  editedTargetElementCount: 0,
  numElementAspectsInserted: 0,
  numElementAspectsUpdated: 0,
  numElementAspectsDeleted: 0,
  targetAspectIdsReplaced: 0,
  targetAspectIdsAdded: 0,
  targetAspectIdsChanged: false,
};

const modes: ReadonlyArray<{
  name: string;
  operation: "processAll" | "processChanges";
  topology: FixtureTopology;
  factory: (dataset: PreparedDataset) => BenchmarkScenario;
  updatedElementCount: number;
  updatedModelCount: number;
  writes: typeof noWrites;
}> = [
  {
    name: "noop",
    operation: "processAll",
    topology: "standalone-source-and-empty-target",
    factory: aspectHeavyNoop,
    updatedElementCount: 0,
    updatedModelCount: 0,
    writes: noWrites,
  },
  {
    name: "process-changes",
    operation: "processChanges",
    topology: "source-and-empty-target",
    factory: aspectHeavyProcessChanges,
    updatedElementCount: elementCount,
    updatedModelCount: 1,
    writes: noWrites,
  },
  {
    name: "target-edits",
    operation: "processAll",
    topology: "standalone-source-and-empty-target",
    factory: aspectHeavyTargetEdits,
    updatedElementCount: 0,
    updatedModelCount: 0,
    // Elements 0-4 rotate through: deleted multi-aspect (0, 3) is reinserted, extra multi-aspect
    // (1, 4) is deleted, and changed multi-aspect (2) is reinserted with the edited one deleted.
    // Every edited unique aspect is updated in place.
    writes: {
      editedTargetElementCount: elementCount,
      numElementAspectsInserted: 3,
      numElementAspectsUpdated: elementCount,
      numElementAspectsDeleted: 3,
      targetAspectIdsReplaced: 3,
      targetAspectIdsAdded: 3,
      targetAspectIdsChanged: true,
    },
  },
];

describe("aspect-heavy scenarios", () => {
  let root = "";

  beforeAll(async () => {
    root = fs.mkdtempSync(path.join(os.tmpdir(), "quick-aspect-heavy-"));
    await startQuickIModelHost();
  });

  afterAll(async () => {
    await shutdownQuickIModelHost();
    if (root !== "") fs.rmSync(root, { recursive: true, force: true });
  });

  it.each(modes)(
    "runs the $name lifecycle and reports its aspect writes",
    async ({
      name,
      operation,
      topology,
      factory,
      updatedElementCount,
      updatedModelCount,
      writes,
    }) => {
      const fixture = configureFixture(aspectHeavyNoopRecipe, {
        id: `aspect-heavy-${name}-test`,
        version: 1,
        label: `aspect-heavy ${name} test`,
        scenarioClaims: ["aspect-heavy repeated transformation"],
        topology,
        seed: 49979687,
        parameters: { elementCount, aspectsPerElement },
      });
      const provider = getFixtureProvider(fixture.descriptor);
      const built = await provider.build(
        fixture,
        path.join(root, `${name}-artifact`)
      );
      const digests: string[] = [];
      try {
        for (let sample = 0; sample < 2; sample++) {
          const sampleDir = path.join(root, `${name}-sample-${sample}`);
          const dataset = await provider.materialize(
            built,
            sampleDir,
            `${name}-sample-${sample}`
          );
          const scenario = factory(dataset);
          try {
            await scenario.prepare?.();
            expect(() => scenario.getMetrics?.()).to.throw(
              /not available before finish/
            );
            await scenario.measure();
            digests.push(await scenario.finish());

            expect(scenario.getMetrics?.()).to.deep.equal({
              operation,
              elementCount,
              aspectsPerElement,
              updatedElementCount,
              updatedModelCount,
              bulkAspectWriteMode: "batch",
              targetAspectIdsBefore: aspectCount,
              targetAspectIdsAfter: aspectCount,
              ...writes,
            });
            // finish saved the measured changes and ended its edit transaction,
            // so a new one can start; abort after finish is a no-op.
            const probe = new EditTxn(targetDbOf(dataset), "cleanup probe");
            expect(() => probe.start()).not.to.throw();
            probe.end();
            expect(() => scenario.abort()).not.to.throw();
          } finally {
            scenario.abort();
            await provider.disposeSample(dataset);
            fs.rmSync(sampleDir, { recursive: true, force: true });
          }
        }
      } finally {
        await provider.disposeBuild(built);
      }
      expect(digests).to.have.length(2);
      expect(new Set(digests).size).to.equal(1);
    }
  );
});
