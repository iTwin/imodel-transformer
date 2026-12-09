/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/

import { describe, expect, it } from "vitest";
import {
  defaultQuickPerformanceScenarioId,
  getScenarioDefinition,
} from "../../src/catalogs/ScenarioCatalog.js";
import {
  listBenchmarkRegistrations,
  listRegisteredFixtures,
  listRegisteredScenarios,
} from "../../src/catalogs/BenchmarkRegistry.js";
import { validateFixtureDescriptor } from "../../src/fixtures/FixtureDescriptor.js";
import { hierarchicalIncrementalRecipe } from "../../src/fixtures/recipes/hierarchicalIncremental.js";
import { largeBaseIncrementalRecipe } from "../../src/fixtures/recipes/largeBaseIncremental.js";
import { aspectHeavyNoopRecipe } from "../../src/fixtures/recipes/aspectHeavyNoop.js";
import { referenceHeavyTransformRecipe } from "../../src/fixtures/recipes/referenceHeavyTransform.js";
import {
  realisticBuildingExpectedCounts,
  realisticBuildingTransformParameters,
  realisticBuildingTransformRecipe,
} from "../../src/fixtures/recipes/realisticBuildingTransform.js";
import {
  realisticBuildingTransformLargeParameters,
  realisticBuildingTransformLargeRecipe,
  realisticBuildingTransformLargeSourceExpectedCounts,
  realisticBuildingTransformManyModelsParameters,
} from "../../src/fixtures/recipes/realisticBuildingTransformLarge.js";
import {
  assertScenarioSupportsFixture,
  resolveBenchmarkRun,
} from "../../src/framework/BenchmarkResolution.js";
import { BenchmarkRegistration } from "../../src/framework/BenchmarkRegistration.js";

describe("quick performance scenario catalog", () => {
  it("selects incremental synchronization by default", () => {
    expect(getScenarioDefinition().id).to.equal(
      defaultQuickPerformanceScenarioId
    );
    expect(defaultQuickPerformanceScenarioId).to.equal(
      "incremental-synchronization"
    );
  });

  it("rejects unknown scenarios", () => {
    expect(() => getScenarioDefinition("not-a-scenario")).to.throw(
      'Unknown quick performance scenario "not-a-scenario". Available scenarios: incremental-synchronization, large-base-incremental-synchronization, reverse-synchronization, changeset-scanning, schema-processing, standalone-full-transformation, standalone-drive-relationship-processing, aspect-heavy-noop, aspect-heavy-process-changes, aspect-heavy-target-edits'
    );
  });

  it("registers the aspect-heavy repeated-transform scenario and scalable fixtures", () => {
    const small = resolveBenchmarkRun("aspect-heavy-noop");
    const large = resolveBenchmarkRun(
      "aspect-heavy-noop",
      "aspect-heavy-noop-10k-3"
    );
    expect(small.descriptor.id).to.equal("aspect-heavy-noop-1k-3");
    expect(small.descriptor.distribution.base).to.deep.equal({
      aspects: 3_000,
      elements: 1_000,
      geometricElements: 0,
      relationships: 0,
    });
    expect(large.descriptor.distribution.base).to.deep.equal({
      aspects: 30_000,
      elements: 10_000,
      geometricElements: 0,
      relationships: 0,
    });
    expect(small.scenario.configuration).to.deep.equal({
      initialTransform: "untimed processAll",
      measuredTransform: "second processAll with unchanged source",
    });
    expect(
      aspectHeavyNoopRecipe.distribution({
        elementCount: 2_000,
        aspectsPerElement: 5,
      }).base.aspects
    ).to.equal(10_000);

    const processChanges = resolveBenchmarkRun("aspect-heavy-process-changes");
    expect(processChanges.descriptor.id).to.equal(
      "aspect-heavy-process-changes-1k-3"
    );
    expect(processChanges.descriptor.layout.topology).to.equal(
      "source-and-empty-target"
    );
    expect(processChanges.scenario.configuration?.measuredTransform).to.equal(
      "processChanges with all workload elements and their model marked updated"
    );
  });

  it("registers the schema-processing scenario and its source fixture", () => {
    const resolved = resolveBenchmarkRun("schema-processing");
    expect(resolved.scenario.defaultFixtureId).to.equal(
      "schema-processing-large"
    );
    expect(resolved.descriptor.layout.topology).to.equal("source-only");
    expect(resolved.descriptor.scenarioClaims).to.include("schema processing");
  });

  it("registers the large-base incremental scenario and its fixture", () => {
    const resolved = resolveBenchmarkRun(
      "large-base-incremental-synchronization"
    );
    expect(resolved.scenario.defaultFixtureId).to.equal(
      "large-base-incremental"
    );
    expect(resolved.descriptor.layout.topology).to.equal(
      "source-and-empty-target"
    );
    expect(resolved.descriptor.scenarioClaims).to.include(
      "large-base incremental synchronization"
    );
    // the point of the fixture is the base/delta ratio; pin it against dilution
    const { base, operations } = resolved.descriptor.distribution;
    expect(base.elements).to.equal(50_000);
    expect(operations.elements.inserts).to.equal(25);
    expect(operations.elements.updates).to.equal(25);
    expect(operations.sourceChangesets).to.equal(2);
    const changed = operations.elements.inserts + operations.elements.updates;
    expect(changed).to.be.greaterThan(0);
    expect(base.elements / changed).to.equal(1_000);
  });

  it("registers the deletion-heavy fixture for incremental comparison", () => {
    const resolved = resolveBenchmarkRun(
      "incremental-synchronization",
      "deletion-heavy-incremental"
    );

    expect(resolved.descriptor).to.deep.include({
      id: "deletion-heavy-incremental",
      version: 1,
    });
    expect(resolved.descriptor.layout).to.deep.include({
      recipe: "deletion-heavy-incremental",
      topology: "source-and-empty-target",
    });
    expect(resolved.descriptor.scenarioClaims).to.include.members([
      "incremental synchronization",
      "element deletion",
    ]);
    expect(resolved.descriptor.distribution).to.deep.include({
      base: {
        aspects: 20_050,
        elements: 10_025,
        geometricElements: 0,
        relationships: 0,
      },
      operations: {
        aspects: { deletes: 20_000, inserts: 0, updates: 0 },
        elements: { deletes: 10_000, inserts: 0, updates: 0 },
        relationships: { deletes: 0, inserts: 0, updates: 0 },
        geometryUpdates: 0,
        direction: "forward",
        sourceChangesets: 1,
      },
    });
  });

  it("registers the deletion-heavy fixture for reverse synchronization", () => {
    const resolved = resolveBenchmarkRun("reverse-synchronization");

    expect(resolved.scenario.defaultFixtureId).to.equal(
      "deletion-heavy-reverse"
    );
    expect(resolved.descriptor.layout).to.deep.include({
      recipe: "deletion-heavy-reverse",
      topology: "source-and-empty-target",
    });
    expect(resolved.descriptor.scenarioClaims).to.include.members([
      "reverse synchronization",
      "element deletion",
    ]);
    expect(resolved.descriptor.distribution).to.deep.include({
      base: {
        aspects: 20_050,
        elements: 10_025,
        geometricElements: 0,
        relationships: 0,
      },
      operations: {
        aspects: { deletes: 20_000, inserts: 0, updates: 0 },
        elements: { deletes: 10_000, inserts: 0, updates: 0 },
        relationships: { deletes: 0, inserts: 0, updates: 0 },
        geometryUpdates: 0,
        direction: "reverse",
        sourceChangesets: 0,
        targetChangesets: 2,
      },
    });
    expect(() =>
      resolveBenchmarkRun(
        "incremental-synchronization",
        "deletion-heavy-reverse"
      )
    ).to.throw();
  });

  it("registers the realistic synthetic building fixture as an opt-in full transform", () => {
    const resolved = resolveBenchmarkRun(
      "standalone-full-transformation",
      "realistic-building-transform"
    );
    expect(resolved.descriptor.layout.topology).to.equal(
      "standalone-source-and-empty-target"
    );
    expect(resolved.descriptor.scenarioClaims).to.include(
      "full transformation"
    );
    expect(resolved.descriptor.scenarioClaims).to.include(
      "drive relationship processing"
    );
    expect(resolved.descriptor.distribution.base).to.deep.equal({
      aspects:
        realisticBuildingTransformParameters.multiAspectCount +
        realisticBuildingTransformParameters.uniqueAspectCount,
      elements: realisticBuildingExpectedCounts.elements,
      geometricElements: realisticBuildingExpectedCounts.geometricElements,
      relationships:
        realisticBuildingExpectedCounts.refersToRelationships +
        realisticBuildingExpectedCounts.drivesRelationships,
    });
  });

  it("keeps realistic-building geometry, aspects, and relationships independently configurable", () => {
    const distribution = realisticBuildingTransformRecipe.distribution({
      ...realisticBuildingTransformParameters,
      geometryBearingElementCount: 0,
      geometryPartCount: 0,
      multiAspectCount: 0,
      uniqueAspectCount: 0,
      refersToRelationshipCount: 0,
      drivesRelationshipCount: 0,
    });
    expect(distribution.base).to.deep.equal({
      aspects: 0,
      elements: realisticBuildingTransformParameters.elementCount,
      geometricElements:
        realisticBuildingTransformParameters.geometricElementCount,
      relationships: 0,
    });
  });

  it("registers the large realistic synthetic building fixture as an opt-in full transform", () => {
    const resolved = resolveBenchmarkRun(
      "standalone-full-transformation",
      "realistic-building-transform-large"
    );
    expect(resolved.descriptor.layout.topology).to.equal(
      "standalone-source-and-empty-target"
    );
    expect(resolved.descriptor.scenarioClaims).to.include(
      "full transformation"
    );
    expect(resolved.descriptor.scenarioClaims).to.include(
      "drive relationship processing"
    );
    expect(resolved.descriptor.distribution.base).to.deep.equal({
      aspects:
        realisticBuildingTransformLargeParameters.includedUniqueAspectCount +
        realisticBuildingTransformLargeParameters.includedMultiAspectCount +
        realisticBuildingTransformLargeParameters.externalSourceAspectCount,
      elements: realisticBuildingTransformLargeSourceExpectedCounts.elements,
      geometricElements:
        realisticBuildingTransformLargeSourceExpectedCounts.geometricElements,
      relationships:
        realisticBuildingTransformLargeSourceExpectedCounts.refersToRelationships +
        realisticBuildingTransformLargeSourceExpectedCounts.drivesRelationships,
    });
  });

  it("registers the many-models realistic building fixture as an opt-in full transform", () => {
    const resolved = resolveBenchmarkRun(
      "standalone-full-transformation",
      "realistic-building-transform-many-models"
    );
    expect(resolved.descriptor.layout.topology).to.equal(
      "standalone-source-and-empty-target"
    );
    expect(realisticBuildingTransformManyModelsParameters).to.deep.equal({
      ...realisticBuildingTransformLargeParameters,
      modelCount: 2_000,
    });
    expect(resolved.descriptor.distribution.base).to.deep.equal({
      aspects:
        realisticBuildingTransformLargeParameters.includedUniqueAspectCount +
        realisticBuildingTransformLargeParameters.includedMultiAspectCount +
        realisticBuildingTransformLargeParameters.externalSourceAspectCount,
      elements: realisticBuildingTransformLargeParameters.elementCount,
      geometricElements:
        realisticBuildingTransformLargeParameters.geometricElementCount,
      relationships:
        realisticBuildingTransformLargeParameters.refersToRelationshipCount +
        realisticBuildingTransformLargeParameters.drivesRelationshipCount,
    });
  });

  it("registers both realistic fixtures for drive relationship processing", () => {
    for (const fixtureId of [
      "realistic-building-transform",
      "realistic-building-transform-large",
    ]) {
      const resolvedDriveRun = resolveBenchmarkRun(
        "standalone-drive-relationship-processing",
        fixtureId
      );
      expect(resolvedDriveRun.descriptor.layout.topology).to.equal(
        "standalone-source-and-empty-target"
      );
      expect(resolvedDriveRun.descriptor.scenarioClaims).to.include(
        "drive relationship processing"
      );
    }
  });

  it("keeps large realistic-building geometry, aspects, and relationships independently configurable", () => {
    const distribution = realisticBuildingTransformLargeRecipe.distribution({
      ...realisticBuildingTransformLargeParameters,
      geometryBearingElementCount: 0,
      geometryPartCount: 0,
      includedUniqueAspectCount: 0,
      includedUniqueAspectClassCount: 0,
      includedMultiAspectCount: 0,
      includedMultiAspectClassCount: 0,
      externalSourceAspectCount: 0,
      externalSourceAspectOwnerCount: 0,
      refersToRelationshipCount: 0,
      drivesRelationshipCount: 0,
    });
    expect(distribution.base).to.deep.equal({
      aspects: 0,
      elements: realisticBuildingTransformLargeParameters.elementCount,
      geometricElements:
        realisticBuildingTransformLargeParameters.geometricElementCount,
      relationships: 0,
    });
  });

  it("derives the large-base workload from scale", () => {
    const distribution = largeBaseIncrementalRecipe.distribution({ scale: 50 });
    expect(distribution.base.elements).to.equal(100_000);
    expect(distribution.operations.elements.inserts).to.equal(50);
    expect(distribution.operations.elements.updates).to.equal(50);
    expect(distribution.operations.sourceChangesets).to.equal(2);
    expect(
      distribution.base.elements /
        (distribution.operations.elements.inserts +
          distribution.operations.elements.updates)
    ).to.equal(1_000);
  });

  it("registers the reference-heavy standalone workload at its calibrated shape", () => {
    const resolved = resolveBenchmarkRun(
      "standalone-full-transformation",
      "reference-heavy-transform"
    );
    expect(resolved.descriptor.distribution.base).to.deep.equal({
      aspects: 0,
      elements: 45_000,
      geometricElements: 0,
      relationships: 0,
    });
    expect(resolved.descriptor.scenarioClaims).to.include(
      "full transformation"
    );
    expect(resolved.descriptor.layout.topology).to.equal(
      "standalone-source-and-empty-target"
    );
  });

  it.each([
    { parentElementCount: 0, childElementCount: 1 },
    { parentElementCount: 1.5, childElementCount: 2 },
    { parentElementCount: 2, childElementCount: 1 },
    { parentElementCount: 2, childElementCount: 2.5 },
  ])("rejects invalid reference-heavy parameters %j", (parameters) => {
    expect(() =>
      referenceHeavyTransformRecipe.distribution(parameters)
    ).to.throw(/Reference-heavy/);
  });

  it.each([0, -1, 1.5])(
    "rejects invalid large-base fixture scale %s",
    (scale) => {
      expect(() => largeBaseIncrementalRecipe.distribution({ scale })).to.throw(
        "Large-base fixture scale must be a positive integer"
      );
    }
  );

  it("registers the hierarchical fixture for incremental synchronization", () => {
    const resolved = resolveBenchmarkRun(
      "incremental-synchronization",
      "hierarchical-incremental"
    );
    expect(resolved.descriptor.scenarioClaims).to.include("element hierarchy");
    // each changed part needs its own assembly, and half of the assemblies stay unchanged
    const { base, operations } = resolved.descriptor.distribution;
    expect(base.elements).to.equal(11_000);
    expect(operations.elements.inserts).to.equal(250);
    expect(operations.elements.updates).to.equal(250);
    expect(operations.sourceChangesets).to.equal(2);
  });

  it.each([0, -1, 1.5])(
    "rejects invalid hierarchical fixture scale %s",
    (scale) => {
      expect(() =>
        hierarchicalIncrementalRecipe.distribution({ scale })
      ).to.throw("Hierarchical fixture scale must be a positive integer");
    }
  );

  it("validates every registered benchmark and configured fixture", () => {
    const registeredScenarioIds = new Set(
      listRegisteredScenarios().map((scenario) => scenario.id)
    );
    const registeredFixtureIds = new Set(
      listRegisteredFixtures().map((fixture) => fixture.descriptor.id)
    );

    for (const registration of listBenchmarkRegistrations()) {
      expect(registeredScenarioIds.has(registration.scenario.id)).to.be.true;
      const resolved = resolveBenchmarkRun(registration.scenario.id);
      expect(resolved.scenario).to.equal(registration.scenario);
      for (const fixture of registration.fixtures ?? []) {
        expect(registeredFixtureIds.has(fixture.descriptor.id)).to.be.true;
        expect(validateFixtureDescriptor(fixture.descriptor)).to.equal(
          fixture.descriptor
        );
        expect(fixture.recipeId).to.equal(fixture.descriptor.layout.recipe);
        expect(() =>
          assertScenarioSupportsFixture(
            registration.scenario,
            fixture.descriptor
          )
        ).to.not.throw();
      }
    }
  });

  it("does not expose a mutable registration list", () => {
    const registrations = listBenchmarkRegistrations();
    expect(Object.isFrozen(registrations)).to.be.true;
    expect(() =>
      (registrations as BenchmarkRegistration[]).push(registrations[0])
    ).to.throw();
    expect(Object.isFrozen(registrations[0].scenario)).to.be.true;
    expect(Object.isFrozen(registrations[0].scenario.capabilities)).to.be.true;
    expect(() => {
      (registrations[0].scenario as { id: string }).id = "mutated";
    }).to.throw();
    expect(getScenarioDefinition().id).to.equal(
      defaultQuickPerformanceScenarioId
    );
  });
});
