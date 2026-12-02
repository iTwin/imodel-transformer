/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/

import { afterEach, beforeEach, expect } from "vitest";
import { installCheckpointDownload } from "@itwin/imodel-transformer-test-utils";
import {
  BriefcaseDb,
  DefinitionPartition,
  EditTxn,
  ExternalSourceAspect,
  PhysicalModel,
  PhysicalObject,
  PhysicalPartition,
  SpatialCategory,
  Subject,
  SubjectOwnsPartitionElements,
  withEditTxn,
} from "@itwin/core-backend";
import { AccessToken, GuidString, Id64String } from "@itwin/core-bentley";
import {
  Code,
  IModel,
  PhysicalElementProps,
  QueryBinder,
  SubjectProps,
} from "@itwin/core-common";
import {
  IModelTransformer,
  IModelTransformOptions,
} from "../../IModelTransformer.js";
import {
  createStartedEditTxn,
  HubWrappers,
  IModelTransformerTestUtils,
} from "../IModelTransformerUtils.js";
import * as TestUtils from "../TestUtils/index.js";
import { IModelTestUtils } from "../TestUtils/IModelTestUtils.js";
import { KnownTestLocations } from "../TestUtils/KnownTestLocations.js";
import { transformerTestHub } from "../TestUtils/TransformerTestHub.js";

/** iTwin/imodel-transformer#425: a source element ID reused by a different element after a deletion. */
describe("Source element ID reused by a different element", () => {
  let iTwinId: GuidString;
  let accessToken: AccessToken;
  let restoreCheckpointDownload: (() => void) | undefined;
  let sourceDb: BriefcaseDb;
  let targetDb: BriefcaseDb;

  async function openBriefcaseWithoutLocks(name: string) {
    const iModelId = await HubWrappers.recreateIModel({
      accessToken,
      iTwinId,
      iModelName: IModelTransformerTestUtils.generateUniqueName(name),
      noLocks: true,
    });
    return HubWrappers.downloadAndOpenBriefcase({
      accessToken,
      iTwinId,
      iModelId,
    });
  }

  async function closeAndDeleteBriefcase(db: BriefcaseDb) {
    const iModelId = db.iModelId;
    await HubWrappers.closeAndDeleteBriefcaseDb(accessToken, db);
    await transformerTestHub.deleteIModel({ iTwinId, iModelId });
  }

  async function transform(
    options: IModelTransformOptions,
    description: string
  ) {
    const targetEditTxn = createStartedEditTxn(targetDb);
    const transformer = new IModelTransformer(
      { source: sourceDb, target: targetEditTxn },
      options
    );
    try {
      await transformer.process();
    } finally {
      transformer.dispose();
      targetEditTxn.end();
    }
    await targetDb.pushChanges({ description });
  }

  async function editSource(description: string, edit: (txn: EditTxn) => void) {
    withEditTxn(sourceDb, description, edit);
    await sourceDb.pushChanges({ description });
  }

  function insertSubjectWithId(
    txn: EditTxn,
    id: Id64String,
    codeValue: string,
    federationGuid?: GuidString
  ) {
    const subject = Subject.create(sourceDb, IModel.rootSubjectId, codeValue);
    txn.insertElement(
      { ...subject.toJSON(), id, federationGuid },
      { forceUseId: true }
    );
  }

  function subjectTargetId(codeValue: string) {
    return targetDb.elements.queryElementIdByCode(
      Subject.createCode(targetDb, IModel.rootSubjectId, codeValue)
    );
  }

  function categoryTargetId(codeValue: string) {
    return targetDb.elements.queryElementIdByCode(
      SpatialCategory.createCode(targetDb, IModel.dictionaryId, codeValue)
    );
  }

  function physicalObjectProps(
    modelId: Id64String,
    categoryId: Id64String,
    userLabel: string
  ): PhysicalElementProps {
    return {
      classFullName: PhysicalObject.classFullName,
      model: modelId,
      category: categoryId,
      code: Code.createEmpty(),
      userLabel,
    };
  }

  async function targetPhysicalObjects() {
    const elements: { id: Id64String; userLabel: string }[] = [];
    for await (const row of targetDb.createQueryReader(
      `SELECT ECInstanceId, UserLabel FROM ${PhysicalObject.classFullName} ORDER BY UserLabel`
    ))
      elements.push({ id: row[0], userLabel: row[1] });
    return elements;
  }

  /** The target elements with element provenance for a source element ID. */
  async function provenanceOwnersOf(sourceId: Id64String) {
    const owners: Id64String[] = [];
    for await (const row of targetDb.createQueryReader(
      `SELECT Element.Id FROM ${ExternalSourceAspect.classFullName} WHERE Kind='Element' AND Identifier=?`,
      QueryBinder.from([sourceId])
    ))
      owners.push(row[0]);
    return owners;
  }

  beforeAll(async () => {
    transformerTestHub.start("ReusedElementId", KnownTestLocations.outputDir);
    iTwinId = transformerTestHub.iTwinId;
    accessToken = await HubWrappers.getAccessToken(
      TestUtils.TestUserType.Regular
    );
  });

  afterAll(() => transformerTestHub.stop());

  beforeEach(async () => {
    restoreCheckpointDownload = installCheckpointDownload(transformerTestHub);
    sourceDb = await openBriefcaseWithoutLocks("Source");
    targetDb = await openBriefcaseWithoutLocks("Target");
  });

  afterEach(async () => {
    await closeAndDeleteBriefcase(sourceDb);
    await closeAndDeleteBriefcase(targetDb);
    restoreCheckpointDownload?.();
    restoreCheckpointDownload = undefined;
  });

  for (const forceExternalSourceAspectProvenance of [false, true]) {
    const provenanceKind = forceExternalSourceAspectProvenance
      ? "external source aspect"
      : "federation guid";
    const options = { forceExternalSourceAspectProvenance };

    for (const [sameChangeset, keepFederationGuid] of [
      [true, false],
      [false, false],
      [true, true],
      [false, true],
    ]) {
      const changesets = sameChangeset
        ? "the same changeset"
        : "separate changesets";
      const federationGuid = keepFederationGuid
        ? " with the deleted element's federation guid"
        : "";

      it(`replaces the target element when an element of another class${federationGuid} reuses the ID in ${changesets} (${provenanceKind} provenance)`, async () => {
        const categoryId = withEditTxn(sourceDb, "insert Cat1", (txn) =>
          SpatialCategory.insert(txn, IModel.dictionaryId, "Cat1", {})
        );
        const newFederationGuid = keepFederationGuid
          ? sourceDb.elements.getElement(categoryId).federationGuid
          : undefined;
        await sourceDb.pushChanges({ description: "insert Cat1" });
        await transform(options, "process all");
        expect(categoryTargetId("Cat1")).to.not.be.undefined;

        await editSource("delete Cat1", (txn) => {
          txn.deleteDefinitionElements([categoryId]);
          if (sameChangeset)
            insertSubjectWithId(
              txn,
              categoryId,
              "New Subject",
              newFederationGuid
            );
        });
        if (!sameChangeset)
          await editSource("insert New Subject", (txn) =>
            insertSubjectWithId(
              txn,
              categoryId,
              "New Subject",
              newFederationGuid
            )
          );

        await transform(
          { ...options, argsForProcessChanges: {} },
          "process changes"
        );

        expect(subjectTargetId("New Subject")).to.not.be.undefined;
        if (newFederationGuid !== undefined)
          expect(
            targetDb.elements.getElement(subjectTargetId("New Subject")!)
              .federationGuid
          ).to.equal(newFederationGuid);
        expect(categoryTargetId("Cat1")).to.be.undefined;
        expect(
          IModelTestUtils.count(
            targetDb,
            "BisCore.SubCategory",
            "CodeValue='Cat1'"
          )
        ).to.equal(0);

        await editSource("update New Subject", (txn) => {
          const props =
            sourceDb.elements.getElementProps<SubjectProps>(categoryId);
          props.description = "updated";
          txn.updateElement(props);
        });
        await transform(
          { ...options, argsForProcessChanges: {} },
          "process changes again"
        );
        const targetSubjectId = subjectTargetId("New Subject")!;
        expect(
          targetDb.elements.getElement<Subject>(targetSubjectId).description
        ).to.equal("updated");
      });
    }

    it(`deletes the target element when the element that reused the ID is deleted too (${provenanceKind} provenance)`, async () => {
      const categoryId = withEditTxn(sourceDb, "insert Cat1", (txn) =>
        SpatialCategory.insert(txn, IModel.dictionaryId, "Cat1", {})
      );
      await sourceDb.pushChanges({ description: "insert Cat1" });
      await transform(options, "process all");

      await editSource("delete Cat1", (txn) =>
        txn.deleteDefinitionElements([categoryId])
      );
      await editSource("insert New Subject", (txn) =>
        insertSubjectWithId(txn, categoryId, "New Subject")
      );
      await editSource("delete New Subject", (txn) =>
        txn.deleteElement(categoryId)
      );

      await transform(
        { ...options, argsForProcessChanges: {} },
        "process changes"
      );

      expect(categoryTargetId("Cat1")).to.be.undefined;
      expect(subjectTargetId("New Subject")).to.be.undefined;
    });

    it(`inserts the element that reused the ID with preserved element IDs (${provenanceKind} provenance)`, async () => {
      const preserveIdsOptions = {
        ...options,
        preserveElementIdsForFiltering: true,
      };
      const categoryId = withEditTxn(sourceDb, "insert Cat1", (txn) =>
        SpatialCategory.insert(txn, IModel.dictionaryId, "Cat1", {})
      );
      await sourceDb.pushChanges({ description: "insert Cat1" });
      await transform(preserveIdsOptions, "process all");
      expect(categoryTargetId("Cat1")).to.equal(categoryId);

      await editSource("delete Cat1", (txn) =>
        txn.deleteDefinitionElements([categoryId])
      );
      await editSource("insert New Subject", (txn) =>
        insertSubjectWithId(txn, categoryId, "New Subject")
      );

      await transform(
        { ...preserveIdsOptions, argsForProcessChanges: {} },
        "process changes"
      );

      expect(categoryTargetId("Cat1")).to.be.undefined;
      expect(subjectTargetId("New Subject")).to.equal(categoryId);
    });

    it(`keeps the Code of an element of another class that reuses the ID and the Code (${provenanceKind} provenance)`, async () => {
      const partitionProps = (classFullName: string) => ({
        classFullName,
        model: IModel.repositoryModelId,
        parent: new SubjectOwnsPartitionElements(IModel.rootSubjectId),
        code: PhysicalPartition.createCode(
          sourceDb,
          IModel.rootSubjectId,
          "Partition1"
        ),
      });
      const partitionId = withEditTxn(sourceDb, "insert Partition1", (txn) =>
        txn.insertElement(partitionProps(PhysicalPartition.classFullName))
      );
      await sourceDb.pushChanges({ description: "insert Partition1" });
      await transform(options, "process all");

      await editSource("delete Partition1", (txn) =>
        txn.deleteElement(partitionId)
      );
      await editSource("insert DefinitionPartition1", (txn) =>
        txn.insertElement(
          {
            ...partitionProps(DefinitionPartition.classFullName),
            id: partitionId,
          },
          { forceUseId: true }
        )
      );

      await transform(
        { ...options, argsForProcessChanges: {} },
        "process changes"
      );

      const targetId = targetDb.elements.queryElementIdByCode(
        PhysicalPartition.createCode(
          targetDb,
          IModel.rootSubjectId,
          "Partition1"
        )
      );
      expect(targetId).to.not.be.undefined;
      expect(targetDb.elements.getElement(targetId!).classFullName).to.equal(
        DefinitionPartition.classFullName
      );
      expect(
        IModelTestUtils.count(targetDb, PhysicalPartition.classFullName)
      ).to.equal(0);
    });

    it(`removes the reused ID's provenance from an old target that another element matches by Code (${provenanceKind} provenance)`, async () => {
      const categoryId = withEditTxn(sourceDb, "insert Cat1", (txn) =>
        SpatialCategory.insert(txn, IModel.dictionaryId, "Cat1", {})
      );
      await sourceDb.pushChanges({ description: "insert Cat1" });
      await transform(options, "process all");
      const oldTargetId = categoryTargetId("Cat1")!;

      await editSource("replace Cat1", (txn) => {
        txn.deleteDefinitionElements([categoryId]);
        SpatialCategory.insert(txn, IModel.dictionaryId, "Cat1", {});
      });
      await editSource("insert New Subject", (txn) =>
        insertSubjectWithId(txn, categoryId, "New Subject")
      );

      await transform(
        { ...options, argsForProcessChanges: {} },
        "process changes"
      );

      expect(categoryTargetId("Cat1")).to.equal(oldTargetId);
      expect(subjectTargetId("New Subject")).to.not.be.undefined;
      expect(await provenanceOwnersOf(categoryId)).to.not.include(oldTargetId);

      await editSource("update New Subject", (txn) => {
        const props =
          sourceDb.elements.getElementProps<SubjectProps>(categoryId);
        props.description = "updated";
        txn.updateElement(props);
      });
      await transform(
        { ...options, argsForProcessChanges: {} },
        "process changes again"
      );
      expect(
        targetDb.elements.getElement<Subject>(subjectTargetId("New Subject")!)
          .description
      ).to.equal("updated");
      expect(targetDb.elements.getElement(oldTargetId).classFullName).to.equal(
        SpatialCategory.classFullName
      );
    });

    it(`replaces the target element when an element of the same class with another federation guid reuses the ID (${provenanceKind} provenance)`, async () => {
      const { modelId, categoryId, elementId } = withEditTxn(
        sourceDb,
        "insert Element1",
        (txn) => {
          const category = SpatialCategory.insert(
            txn,
            IModel.dictionaryId,
            "C1",
            {}
          );
          const model = PhysicalModel.insert(txn, IModel.rootSubjectId, "PM1");
          const element = txn.insertElement(
            physicalObjectProps(model, category, "Element1")
          );
          return { modelId: model, categoryId: category, elementId: element };
        }
      );
      const oldFederationGuid =
        sourceDb.elements.getElement(elementId).federationGuid!;
      await sourceDb.pushChanges({ description: "insert Element1" });
      await transform(options, "process all");
      const oldTargetId = targetDb.elements.getElement({
        federationGuid: oldFederationGuid,
      }).id;

      await editSource("delete Element1", (txn) =>
        txn.deleteElement(elementId)
      );
      await editSource("insert Element2", (txn) =>
        txn.insertElement(
          {
            ...physicalObjectProps(modelId, categoryId, "Element2"),
            id: elementId,
          },
          { forceUseId: true }
        )
      );

      await transform(
        { ...options, argsForProcessChanges: {} },
        "process changes"
      );

      expect(targetDb.elements.tryGetElementProps(oldTargetId)).to.be.undefined;
      expect(
        (await targetPhysicalObjects()).map((element) => element.userLabel)
      ).to.deep.equal(["Element2"]);
      expect(
        targetDb.elements.getElement({
          federationGuid:
            sourceDb.elements.getElement(elementId).federationGuid,
        }).userLabel
      ).to.equal("Element2");
    });

    it(`keeps the target element when another element takes the federation guid of the element whose ID is reused (${provenanceKind} provenance)`, async () => {
      const { modelId, categoryId, elementId } = withEditTxn(
        sourceDb,
        "insert Element1",
        (txn) => {
          const category = SpatialCategory.insert(
            txn,
            IModel.dictionaryId,
            "C1",
            {}
          );
          const model = PhysicalModel.insert(txn, IModel.rootSubjectId, "PM1");
          const element = txn.insertElement(
            physicalObjectProps(model, category, "Element1")
          );
          return { modelId: model, categoryId: category, elementId: element };
        }
      );
      const federationGuid =
        sourceDb.elements.getElement(elementId).federationGuid!;
      await sourceDb.pushChanges({ description: "insert Element1" });
      await transform(options, "process all");
      const originalTargetId = targetDb.elements.getElement({
        federationGuid,
      }).id;

      await editSource("move Element1", (txn) => {
        txn.deleteElement(elementId);
        txn.insertElement({
          ...physicalObjectProps(modelId, categoryId, "Element1_moved"),
          federationGuid,
        });
      });
      await editSource("insert Element2", (txn) =>
        txn.insertElement(
          {
            ...physicalObjectProps(modelId, categoryId, "Element2"),
            id: elementId,
          },
          { forceUseId: true }
        )
      );

      await transform(
        { ...options, argsForProcessChanges: {} },
        "process changes"
      );

      const movedTarget = targetDb.elements.getElement({ federationGuid });
      expect(movedTarget.id).to.equal(originalTargetId);
      expect(movedTarget.userLabel).to.equal("Element1_moved");
      expect(
        (await targetPhysicalObjects()).map((element) => element.userLabel)
      ).to.deep.equal(["Element1_moved", "Element2"]);
      expect(await provenanceOwnersOf(elementId)).to.not.include(
        originalTargetId
      );

      await editSource("update Element2", (txn) => {
        const props = sourceDb.elements.getElementProps(elementId);
        props.userLabel = "Element2_updated";
        txn.updateElement(props);
      });
      await transform(
        { ...options, argsForProcessChanges: {} },
        "process changes again"
      );
      expect(
        (await targetPhysicalObjects()).map((element) => element.userLabel)
      ).to.deep.equal(["Element1_moved", "Element2_updated"]);
      expect(await provenanceOwnersOf(elementId)).to.not.include(
        originalTargetId
      );
    });
  }
});
