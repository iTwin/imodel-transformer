/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/

import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { BriefcaseDb, ExternalSourceAspect } from "@itwin/core-backend";
import { IModel, QueryBinder } from "@itwin/core-common";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  ConfiguredFixture,
  configureFixture,
} from "../../src/fixtures/FixtureRecipe.js";
import {
  balancedIncrementalDescriptor,
  balancedIncrementalRecipe,
} from "../../src/fixtures/recipes/balancedIncremental.js";
import {
  BuiltFixture,
  getFixtureProvider,
  requireFixtureArtifact,
  requireLiveHubDataset,
} from "../../src/fixtures/FixtureProvider.js";
import { liveHubFixtureProvider } from "../../src/fixtures/providers/liveHubProvider.js";
import {
  reverseDeletionHeavyFixture,
  reverseDeletionHeavyRecipe,
} from "../../src/fixtures/recipes/reverseDeletionHeavy.js";
import { quickTestHub } from "../../src/fixtures/QuickTestHub.js";
import { queryCount } from "../../src/fixtures/validation/validateFixture.js";
import { incrementalSynchronization } from "../../src/scenarios/incrementalSynchronization.js";
import { reverseSynchronization } from "../../src/scenarios/reverseSynchronization.js";
import {
  shutdownQuickIModelHost,
  startQuickIModelHost,
} from "../../src/framework/QuickIModelHost.js";

describe("live hub fixture artifact", () => {
  let buildCount = 0;
  let built: BuiltFixture;
  let fixture: ConfiguredFixture;
  let root: string;

  beforeAll(async () => {
    root = fs.mkdtempSync(path.join(os.tmpdir(), "quick-live-artifact-"));
    const configured = configureFixture(balancedIncrementalRecipe, {
      id: "balanced-incremental-live-artifact-test",
      version: 1,
      label: "balanced incremental live artifact test",
      scenarioClaims: balancedIncrementalDescriptor.scenarioClaims,
      topology: "source-and-empty-target",
      seed: 328,
      parameters: { scale: 1 },
    });
    fixture = {
      ...configured,
      async createSeed(fileName: string) {
        buildCount++;
        return configured.createSeed(fileName);
      },
    };
    await startQuickIModelHost();
    built = await liveHubFixtureProvider.build(
      fixture,
      path.join(root, "fixture-artifact")
    );
  });

  afterAll(async () => {
    if (built) await liveHubFixtureProvider.disposeBuild(built);
    await shutdownQuickIModelHost();
    if (root) fs.rmSync(root, { recursive: true, force: true });
  });

  it("selects the artifact-backed live provider", () => {
    expect(getFixtureProvider(fixture.descriptor)).to.equal(
      liveHubFixtureProvider
    );
    expect(requireFixtureArtifact(built).manifest.liveHub).not.to.be.undefined;
  });

  it("restores pristine incremental iModels without rebuilding the recipe", async () => {
    const digests: string[] = [];
    for (let sample = 0; sample < 2; sample++) {
      const sampleDir = path.join(root, `sample-${sample}`);
      const dataset = await liveHubFixtureProvider.materialize(
        built,
        sampleDir,
        `live-artifact-sample-${sample}`
      );
      const scenario = incrementalSynchronization(dataset);
      try {
        await scenario.measure();
        digests.push(await scenario.finish());
      } finally {
        scenario.abort();
        await liveHubFixtureProvider.disposeSample(dataset);
        fs.rmSync(sampleDir, { recursive: true, force: true });
      }
      expect(quickTestHub.isActive).to.equal(false);
    }

    expect(buildCount).to.equal(1);
    expect(new Set(digests).size).to.equal(1);
  });
});

/** Reads the reverse synchronization version from the branch's scope provenance for `masterDb`. */
async function readReverseSyncVersion(
  masterDb: BriefcaseDb,
  branchDb: BriefcaseDb
): Promise<string | undefined> {
  const reader = branchDb.createQueryReader(
    `SELECT JsonProperties jsonProperties
     FROM bis.ExternalSourceAspect
     WHERE Element.Id=:elementId AND Kind=:kind AND Identifier=:identifier`,
    new QueryBinder()
      .bindId("elementId", IModel.rootSubjectId)
      .bindString("kind", ExternalSourceAspect.Kind.Scope)
      .bindString("identifier", masterDb.iModelId),
    { usePrimaryConn: true }
  );
  if (!(await reader.step())) return undefined;
  const jsonProperties = JSON.parse(
    (reader.current.jsonProperties as string | undefined) ?? "{}"
  ) as { reverseSyncVersion?: string };
  return jsonProperties.reverseSyncVersion;
}

describe("live hub fixture artifact with target changesets", () => {
  // Small enough to build quickly; the registered fixture deletes 10,000.
  const scale = 10;
  const survivorElements = 25;
  let built: BuiltFixture;
  let root: string;

  beforeAll(async () => {
    root = fs.mkdtempSync(path.join(os.tmpdir(), "quick-live-reverse-"));
    const fixture = configureFixture(reverseDeletionHeavyRecipe, {
      id: "deletion-heavy-reverse-live-artifact-test",
      version: 1,
      label: "deletion-heavy reverse live artifact test",
      scenarioClaims: reverseDeletionHeavyFixture.descriptor.scenarioClaims,
      topology: "source-and-empty-target",
      seed: 663,
      parameters: { scale },
    });
    await startQuickIModelHost();
    built = await liveHubFixtureProvider.build(
      fixture,
      path.join(root, "fixture-artifact")
    );
  });

  afterAll(async () => {
    if (built) await liveHubFixtureProvider.disposeBuild(built);
    await shutdownQuickIModelHost();
    if (root) fs.rmSync(root, { recursive: true, force: true });
  });

  it("captures the target changesets pushed after provenance", () => {
    const target = requireFixtureArtifact(built).manifest.liveHub?.target;
    // Provenance, then the recipe's reverse sync version and its deletions.
    expect(target?.changesets.count).to.equal(3);
    expect(target?.changesets.lastIndex).to.equal(3);
    expect(target?.briefcase.changeset.index).to.equal(3);
  });

  it("restores the prepared branch and reverse synchronizes it", async () => {
    const digests: string[] = [];
    for (let sample = 0; sample < 2; sample++) {
      const sampleDir = path.join(root, `sample-${sample}`);
      const dataset = await liveHubFixtureProvider.materialize(
        built,
        sampleDir,
        `live-reverse-sample-${sample}`
      );
      const scenario = reverseSynchronization(dataset);
      try {
        // Each sample starts from the artifact, not from an earlier sample.
        const { sourceDb: masterDb, targetDb: branchDb } =
          requireLiveHubDataset(dataset).hub;
        const countElements = async (db: BriefcaseDb) =>
          queryCount(db, "SELECT count(*) cnt FROM Generic.PhysicalObject");
        expect(await countElements(masterDb)).to.equal(
          scale + survivorElements
        );
        expect(await countElements(branchDb)).to.equal(survivorElements);
        expect(branchDb.changeset.index).to.equal(3);
        // The reverse sync version is the provenance changeset, so reverse
        // synchronization processes only the changesets after it.
        expect(await readReverseSyncVersion(masterDb, branchDb)).to.match(
          /;1$/
        );

        await scenario.measure();
        digests.push(await scenario.finish());
        expect(await countElements(masterDb)).to.equal(survivorElements);
      } finally {
        scenario.abort();
        await liveHubFixtureProvider.disposeSample(dataset);
        fs.rmSync(sampleDir, { recursive: true, force: true });
      }
      expect(quickTestHub.isActive).to.equal(false);
    }

    expect(new Set(digests).size).to.equal(1);
  });
});
