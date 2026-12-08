/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/
import * as path from "node:path";
import { KnownTestLocations } from "../TestUtils/index.js";
import {
  ChangeInstance,
  DocumentListModel,
  Drawing,
  ElementGroupsMembers,
  ElementOwnsExternalSourceAspects,
  ExternalSourceAspect,
  IModelDb,
  IModelJsFs,
  PropertyFilter,
  SnapshotDb,
  Subject,
  withEditTxn,
} from "@itwin/core-backend";
import {
  expectTransformerError,
  IModelTransformerTestUtils,
} from "../IModelTransformerUtils.js";
import { Id64String, ITwinError } from "@itwin/core-bentley";
import {
  ElementProps,
  ExternalSourceAspectProps,
  IModel,
  QueryBinder,
} from "@itwin/core-common";
import {
  ChangedInstanceIds,
  ChangedInstanceOps,
} from "../../IModelExporter.js";
import {
  IModelTransformerError,
  IModelTransformerErrorScope,
} from "../../IModelTransformerError.js";
import { expect } from "vitest";

describe("ChangedInstanceIds", () => {
  const outputDir = path.join(
    KnownTestLocations.outputDir,
    "IModelTransformer"
  );

  let sourceDb: SnapshotDb;

  let documentListModel: Id64String;
  let parentDrawing: ElementProps;
  let childDrawing1: ElementProps;
  let childDrawing2: ElementProps;
  let aspect1Id: Id64String;
  let aspect2Id: Id64String;
  let parentAspect1Id: Id64String;
  let parentRelationshipId: Id64String;
  let relationshipId: Id64String;

  describe("error propagation", () => {
    it("identifies missing changed-instance metadata", async () => {
      const changes = new ChangedInstanceIds(sourceDb);
      const change = {
        ECInstanceId: "0x1",
        $meta: {
          op: "Updated",
          stage: "New",
          tables: ["bis_Element"],
          changeIndexes: [1],
          instanceKey: "0x1-0x0",
          propFilter: PropertyFilter.InstanceKey,
          changeFetchedPropNames: [],
          isIndirectChange: false,
        },
      } as ChangeInstance;

      await expectTransformerError(
        changes.addChange(change),
        IModelTransformerError.ChangedInstanceMetadataMissing,
        "ECClassId was not found for id: 0x1! Table is : bis_Element"
      );
    });
  });

  beforeAll(async () => {
    if (!IModelJsFs.existsSync(KnownTestLocations.outputDir)) {
      IModelJsFs.mkdirSync(KnownTestLocations.outputDir);
    }
    if (!IModelJsFs.existsSync(outputDir)) {
      IModelJsFs.mkdirSync(outputDir);
    }

    sourceDb = prepareSnapshotDb("ChangedInstanceIds");
    // add data to source iModel
    withEditTxn(sourceDb, "add data to source iModel", (txn) => {
      const sourceSubjectId = Subject.insert(txn, IModel.rootSubjectId, "S1");
      documentListModel = DocumentListModel.insert(txn, sourceSubjectId, "DL");
      parentDrawing = insertDrawingElement(
        txn,
        sourceDb,
        documentListModel,
        "ParentDrawing"
      );
      childDrawing1 = insertDrawingElement(
        txn,
        sourceDb,
        parentDrawing.id!,
        "ChildDrawing1"
      );
      childDrawing2 = insertDrawingElement(
        txn,
        sourceDb,
        parentDrawing.id!,
        "ChildDrawing2"
      );
      const parentDrawing2 = insertDrawingElement(
        txn,
        sourceDb,
        documentListModel,
        "ParentDrawing2"
      );
      insertDrawingElement(txn, sourceDb, parentDrawing2.id!, "ChildDrawing3");
      parentAspect1Id = insertElementAspect(
        txn,
        sourceSubjectId,
        parentDrawing.id!,
        "TestParentAspect1"
      );
      aspect1Id = insertElementAspect(
        txn,
        sourceSubjectId,
        childDrawing1.id!,
        "TestChildAspect1"
      );
      aspect2Id = insertElementAspect(
        txn,
        sourceSubjectId,
        childDrawing2.id!,
        "TestChildAspect2"
      );
      relationshipId = ElementGroupsMembers.create(
        sourceDb,
        childDrawing1.id!,
        childDrawing2.id!,
        0
      ).insert(txn);

      parentRelationshipId = ElementGroupsMembers.create(
        sourceDb,
        parentDrawing.id!,
        parentDrawing2.id!,
        0
      ).insert(txn);
    });
  });

  afterAll(() => {
    sourceDb.close();
  });

  function prepareSnapshotDb(name: string) {
    const sourceDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "ChangedInstanceIds",
      `${name}.bim`
    );
    return SnapshotDb.createEmpty(sourceDbPath, {
      rootSubject: { name },
    });
  }

  function insertDrawingElement(
    txn: Parameters<Parameters<typeof withEditTxn>[2]>[0],
    iModel: IModelDb,
    documentListModelId: Id64String,
    drawingName: string
  ): ElementProps {
    const id = Drawing.insert(txn, documentListModelId, drawingName);
    return iModel.elements.getElementProps(id);
  }

  function insertElementAspect(
    txn: Parameters<Parameters<typeof withEditTxn>[2]>[0],
    scopeId: Id64String,
    elementId: Id64String,
    identifier: string
  ): Id64String {
    const aspectProps: ExternalSourceAspectProps = {
      classFullName: ExternalSourceAspect.classFullName,
      kind: "something",
      scope: { id: scopeId },
      element: {
        id: elementId,
        relClassName: ElementOwnsExternalSourceAspects.classFullName,
      },
      identifier,
    };

    return txn.insertAspect(aspectProps);
  }

  function assertHasValues(
    instanceOps: ChangedInstanceOps,
    propertyName: string,
    expectedInserted: Id64String[],
    expectedUpdated: Id64String[],
    expectedDeleted: Id64String[]
  ) {
    expect([...instanceOps.insertIds]).to.have.all.members(
      expectedInserted,
      `'${propertyName}.insertIds' contains different values than expected`
    );
    expect([...instanceOps.updateIds]).to.have.all.members(
      expectedUpdated,
      `'${propertyName}.updateIds' contains different values than expected`
    );
    expect([...instanceOps.deleteIds]).to.have.all.members(
      expectedDeleted,
      `'${propertyName}.deleteIds' contains different values than expected`
    );
  }
  describe("addCustomElementChange", async function () {
    it("should add changes for related entities when element is Inserted", async function () {
      const sourceDbChanges = new ChangedInstanceIds(sourceDb);
      const getAspect = vi.spyOn(sourceDb.elements, "getAspect");
      try {
        await sourceDbChanges.addCustomElementChange(
          "Inserted",
          childDrawing1.id!
        );
      } finally {
        getAspect.mockRestore();
      }
      expect(getAspect).not.toHaveBeenCalled();

      assertHasValues(
        sourceDbChanges.element,
        "element",
        [childDrawing1.id!],
        ["0x1", documentListModel, parentDrawing.id!],
        []
      );
      assertHasValues(
        sourceDbChanges.model,
        "model",
        [],
        ["0x1", documentListModel, parentDrawing.id!],
        []
      );
      assertHasValues(
        sourceDbChanges.aspect,
        "aspect",
        [aspect1Id, parentAspect1Id],
        [],
        []
      );
      expect(sourceDbChanges.aspectOwnerElementIds.has(childDrawing1.id!)).to.be
        .true;
      assertHasValues(
        sourceDbChanges.relationship,
        "relationship",
        [relationshipId, parentRelationshipId],
        [],
        []
      );
    });

    it("should add changes for related entities when element is Updated", async function () {
      const sourceDbChanges = new ChangedInstanceIds(sourceDb);
      await sourceDbChanges.addCustomElementChange(
        "Updated",
        childDrawing1.id!
      );

      assertHasValues(
        sourceDbChanges.element,
        "element",
        [],
        ["0x1", documentListModel, parentDrawing.id!, childDrawing1.id!],
        []
      );
      assertHasValues(
        sourceDbChanges.model,
        "model",
        [],
        ["0x1", documentListModel, parentDrawing.id!],
        []
      );
      assertHasValues(sourceDbChanges.aspect, "aspect", [], [], []);
      assertHasValues(sourceDbChanges.relationship, "relationship", [], [], []);
    });

    it("should add changes for related entities when multiple elements are updated", async function () {
      const sourceDbChanges = new ChangedInstanceIds(sourceDb);
      await sourceDbChanges.addCustomElementChange("Updated", [
        childDrawing1.id!,
        childDrawing2.id!,
      ]);

      assertHasValues(
        sourceDbChanges.element,
        "element",
        [],
        [
          "0x1",
          documentListModel,
          parentDrawing.id!,
          childDrawing1.id!,
          childDrawing2.id!,
        ],
        []
      );
      assertHasValues(
        sourceDbChanges.model,
        "model",
        [],
        ["0x1", documentListModel, parentDrawing.id!],
        []
      );
      assertHasValues(sourceDbChanges.aspect, "aspect", [], [], []);
      assertHasValues(sourceDbChanges.relationship, "relationship", [], [], []);
    });

    it("should add changes for related entities when element is Deleted", async function () {
      const sourceDbChanges = new ChangedInstanceIds(sourceDb);
      await sourceDbChanges.addCustomElementChange(
        "Deleted",
        childDrawing1.id!
      );

      assertHasValues(
        sourceDbChanges.element,
        "element",
        [],
        [],
        [childDrawing1.id!]
      );
      assertHasValues(sourceDbChanges.model, "model", [], [], []);
      assertHasValues(sourceDbChanges.aspect, "aspect", [], [], []);
      assertHasValues(sourceDbChanges.relationship, "relationship", [], [], []);
    });

    it("should not add changes when empty array is passed for custom element change ", async function () {
      const sourceDbChanges = new ChangedInstanceIds(sourceDb);
      await sourceDbChanges.addCustomElementChange("Inserted", []);

      assertHasValues(sourceDbChanges.element, "element", [], [], []);
      assertHasValues(sourceDbChanges.model, "model", [], [], []);
      assertHasValues(sourceDbChanges.aspect, "aspect", [], [], []);
      assertHasValues(sourceDbChanges.relationship, "relationship", [], [], []);
    });
  });

  describe("addCustomModelChange", async function () {
    it("should add custom changes when one model is inserted", async function () {
      const sourceDbChanges = new ChangedInstanceIds(sourceDb);
      await sourceDbChanges.addCustomModelChange("Inserted", parentDrawing.id!);
      // Act
      assertHasValues(
        sourceDbChanges.element,
        "element",
        [parentDrawing.id!],
        [documentListModel, "0x1"],
        []
      );
      assertHasValues(
        sourceDbChanges.model,
        "model",
        [parentDrawing.id!],
        [documentListModel, "0x1"],
        []
      );
      assertHasValues(
        sourceDbChanges.aspect,
        "aspect",
        [parentAspect1Id],
        [],
        []
      );
      assertHasValues(
        sourceDbChanges.relationship,
        "relationship",
        [parentRelationshipId],
        [],
        []
      );
    });

    it("should add custom changes when multiple models are inserted", async function () {
      // Arrange
      const sourceDbChanges = new ChangedInstanceIds(sourceDb);
      await sourceDbChanges.addCustomModelChange("Inserted", [
        childDrawing1.id!,
        childDrawing2.id!,
      ]);

      // Act
      assertHasValues(
        sourceDbChanges.element,
        "element",
        [childDrawing1.id!, childDrawing2.id!],
        ["0x1", documentListModel, parentDrawing.id!],
        []
      );
      assertHasValues(
        sourceDbChanges.model,
        "model",
        [childDrawing1.id!, childDrawing2.id!],
        ["0x1", documentListModel, parentDrawing.id!],
        []
      );
      assertHasValues(
        sourceDbChanges.aspect,
        "aspect",
        [aspect1Id, aspect2Id, parentAspect1Id],
        [],
        []
      );
      assertHasValues(
        sourceDbChanges.relationship,
        "relationship",
        [relationshipId, parentRelationshipId],
        [],
        []
      );
    });

    it("should add custom changes when set with multiple models is passed to insert", async function () {
      // Arrange
      const sourceDbChanges = new ChangedInstanceIds(sourceDb);
      await sourceDbChanges.addCustomModelChange(
        "Inserted",
        new Set([childDrawing1.id!, childDrawing2.id!])
      );

      // Act
      assertHasValues(
        sourceDbChanges.element,
        "element",
        [childDrawing1.id!, childDrawing2.id!],
        ["0x1", documentListModel, parentDrawing.id!],
        []
      );
      assertHasValues(
        sourceDbChanges.model,
        "model",
        [childDrawing1.id!, childDrawing2.id!],
        ["0x1", documentListModel, parentDrawing.id!],
        []
      );
      assertHasValues(
        sourceDbChanges.aspect,
        "aspect",
        [aspect1Id, aspect2Id, parentAspect1Id],
        [],
        []
      );
      assertHasValues(
        sourceDbChanges.relationship,
        "relationship",
        [relationshipId, parentRelationshipId],
        [],
        []
      );
    });

    it("should add custom changes when model is Updated", async function () {
      const sourceDbChanges = new ChangedInstanceIds(sourceDb);
      await sourceDbChanges.addCustomModelChange("Updated", parentDrawing.id!);
      // Act
      assertHasValues(
        sourceDbChanges.element,
        "element",
        [],
        [documentListModel, "0x1", parentDrawing.id!],
        []
      );
      assertHasValues(
        sourceDbChanges.model,
        "model",
        [],
        [documentListModel, "0x1", parentDrawing.id!],
        []
      );
      assertHasValues(sourceDbChanges.aspect, "aspect", [], [], []);
      assertHasValues(sourceDbChanges.relationship, "relationship", [], [], []);
    });

    it("should add custom changes when model is Deleted", async function () {
      const sourceDbChanges = new ChangedInstanceIds(sourceDb);
      await sourceDbChanges.addCustomModelChange("Deleted", parentDrawing.id!);
      // Act
      assertHasValues(
        sourceDbChanges.element,
        "element",
        [],
        [],
        [parentDrawing.id!]
      );
      assertHasValues(
        sourceDbChanges.model,
        "model",
        [],
        [],
        [parentDrawing.id!]
      );
      assertHasValues(sourceDbChanges.aspect, "aspect", [], [], []);
      assertHasValues(sourceDbChanges.relationship, "relationship", [], [], []);
    });

    it("should not add changes when empty array is passed for custom model change ", async function () {
      const sourceDbChanges = new ChangedInstanceIds(sourceDb);
      await sourceDbChanges.addCustomModelChange("Inserted", []);

      assertHasValues(sourceDbChanges.element, "element", [], [], []);
      assertHasValues(sourceDbChanges.model, "model", [], [], []);
      assertHasValues(sourceDbChanges.aspect, "aspect", [], [], []);
      assertHasValues(sourceDbChanges.relationship, "relationship", [], [], []);
    });
  });

  describe("addCustomAspectChange", async function () {
    function expectMissingAspectOwnerError(
      operation: () => void,
      message: string
    ): void {
      let thrownError: unknown;
      try {
        operation();
      } catch (error) {
        thrownError = error;
      }

      expect(
        ITwinError.isError(
          thrownError,
          IModelTransformerErrorScope,
          IModelTransformerError.AspectOwnerRequired
        )
      ).to.be.true;
      expect(thrownError).to.have.property("message", message);
    }

    it("should add custom changes when aspect is Inserted", async function () {
      const sourceDbChanges = new ChangedInstanceIds(sourceDb);
      sourceDbChanges.addCustomAspectChange("Inserted", aspect1Id);
      // Act
      assertHasValues(sourceDbChanges.element, "element", [], [], []);
      assertHasValues(sourceDbChanges.model, "model", [], [], []);
      assertHasValues(sourceDbChanges.aspect, "aspect", [aspect1Id], [], []);
      expect([...sourceDbChanges.aspectOwnerElementIds]).to.deep.equal([
        childDrawing1.id,
      ]);
      assertHasValues(sourceDbChanges.relationship, "relationship", [], [], []);
    });

    it("should add custom changes when aspect is Updated", async function () {
      const sourceDbChanges = new ChangedInstanceIds(sourceDb);
      sourceDbChanges.addCustomAspectChange("Updated", aspect1Id);
      // Act
      assertHasValues(sourceDbChanges.element, "element", [], [], []);
      assertHasValues(sourceDbChanges.model, "model", [], [], []);
      assertHasValues(sourceDbChanges.aspect, "aspect", [], [aspect1Id], []);
      expect([...sourceDbChanges.aspectOwnerElementIds]).to.deep.equal([
        childDrawing1.id,
      ]);
      assertHasValues(sourceDbChanges.relationship, "relationship", [], [], []);
    });

    it("rejects a custom deleted aspect without owner IDs", async function () {
      const sourceDbChanges = new ChangedInstanceIds(sourceDb);

      expectMissingAspectOwnerError(
        () => sourceDbChanges.addCustomAspectChange("Deleted", aspect1Id),
        "Custom deleted ElementAspect changes require the owning element ID."
      );
      assertHasValues(sourceDbChanges.aspect, "aspect", [], [], []);
    });

    it("rejects a missing custom aspect without owner IDs", async function () {
      const sourceDbChanges = new ChangedInstanceIds(sourceDb);

      expectMissingAspectOwnerError(
        () => sourceDbChanges.addCustomAspectChange("Updated", "0xffffff"),
        "Custom ElementAspect changes require the owning element ID when the source aspect is unavailable."
      );
      assertHasValues(sourceDbChanges.aspect, "aspect", [], [], []);
    });

    it("should add custom changes when aspect is Deleted", async function () {
      const sourceDbChanges = new ChangedInstanceIds(sourceDb);
      sourceDbChanges.addCustomAspectChange(
        "Deleted",
        aspect1Id,
        childDrawing1.id
      );
      // Act
      assertHasValues(sourceDbChanges.element, "element", [], [], []);
      assertHasValues(sourceDbChanges.model, "model", [], [], []);
      assertHasValues(sourceDbChanges.aspect, "aspect", [], [], [aspect1Id]);
      expect([...sourceDbChanges.aspectOwnerElementIds]).to.deep.equal([
        childDrawing1.id,
      ]);
      assertHasValues(sourceDbChanges.relationship, "relationship", [], [], []);
    });

    it("should not add changes when empty array is passed for custom aspect change ", async function () {
      const sourceDbChanges = new ChangedInstanceIds(sourceDb);
      sourceDbChanges.addCustomAspectChange("Inserted", []);
      assertHasValues(sourceDbChanges.element, "element", [], [], []);
      assertHasValues(sourceDbChanges.model, "model", [], [], []);
      assertHasValues(sourceDbChanges.aspect, "aspect", [], [], []);
      assertHasValues(sourceDbChanges.relationship, "relationship", [], [], []);
    });
  });

  describe("addChange", () => {
    it("recovers the current owner when an aspect update omits Element.Id", async () => {
      const reader = sourceDb.createQueryReader(
        `SELECT ECClassId FROM ${ExternalSourceAspect.classFullName}
         WHERE ECInstanceId=:aspectId`,
        new QueryBinder().bindId("aspectId", aspect1Id)
      );
      expect(await reader.step()).to.be.true;
      const classId = reader.current[0];
      const sourceDbChanges = new ChangedInstanceIds(sourceDb);
      const change: ChangeInstance = {
        ECInstanceId: aspect1Id,
        ECClassId: classId,
        $meta: {
          op: "Updated",
          stage: "New",
          tables: ["bis_ExternalSourceAspect"],
          changeIndexes: [1],
          instanceKey: `${classId}-${aspect1Id}`,
          propFilter: PropertyFilter.InstanceKey,
          changeFetchedPropNames: [],
          isIndirectChange: false,
        },
      };
      await sourceDbChanges.addChange(change);

      expect([...sourceDbChanges.aspectOwnerElementIds]).to.deep.equal([
        childDrawing1.id,
      ]);
    });
  });

  describe("addChangeRecord", () => {
    const classIdOf = (id: Id64String, classFullName: string) =>
      sourceDb.withQueryReader(
        `SELECT ECClassId FROM ${classFullName} WHERE ECInstanceId=:id`,
        (reader) => {
          expect(reader.step()).to.be.true;
          return reader.current[0] as Id64String;
        },
        new QueryBinder().bindId("id", id)
      );

    it("categorizes changes by class and records aspect owners", async () => {
      const ids = new ChangedInstanceIds(sourceDb);
      await ids.addChangeRecord({
        id: childDrawing1.id!,
        ecClassId: classIdOf(childDrawing1.id!, "BisCore.Element"),
        op: "Updated",
      });
      // The owner given for a deleted aspect is used without reading the source iModel.
      await ids.addChangeRecord({
        id: "0xffffffffff",
        ecClassId: classIdOf(aspect1Id, ExternalSourceAspect.classFullName),
        op: "Deleted",
        aspectOwnerElementId: childDrawing2.id,
      });

      assertHasValues(ids.element, "element", [], [childDrawing1.id!], []);
      assertHasValues(ids.aspect, "aspect", [], [], ["0xffffffffff"]);
      expect([...ids.aspectOwnerElementIds]).to.deep.equal([childDrawing2.id]);
    });

    it("requires the owner of a deleted aspect", async () => {
      const ids = new ChangedInstanceIds(sourceDb);
      const ecClassId = classIdOf(
        aspect1Id,
        ExternalSourceAspect.classFullName
      );
      await expectTransformerError(
        ids.addChangeRecord({ id: "0xffffffffff", ecClassId, op: "Deleted" }),
        IModelTransformerError.AspectOwnerRequired,
        "Deleted ElementAspect change 0xffffffffff requires the owning element ID."
      );
      // An inserted aspect needs no owner, because a later delete of it must give one.
      await ids.addChangeRecord({
        id: "0xffffffffff",
        ecClassId,
        op: "Inserted",
      });
      assertHasValues(ids.aspect, "aspect", ["0xffffffffff"], [], []);
    });

    it("combines changes to the same instance in order", async () => {
      const ids = new ChangedInstanceIds(sourceDb);
      const ecClassId = classIdOf(childDrawing1.id!, "BisCore.Element");
      await ids.addChangeRecord({ id: "0x123", ecClassId, op: "Inserted" });
      await ids.addChangeRecord({ id: "0x123", ecClassId, op: "Deleted" });
      await ids.addChangeRecord({ id: "0x456", ecClassId, op: "Updated" });
      await ids.addChangeRecord({ id: "0x456", ecClassId, op: "Deleted" });
      // A delete of a reused ID also deletes the entity that had the ID before.
      await ids.addChangeRecord({ id: "0x789", ecClassId, op: "Deleted" });
      await ids.addChangeRecord({ id: "0x789", ecClassId, op: "Inserted" });
      await ids.addChangeRecord({ id: "0x789", ecClassId, op: "Deleted" });

      assertHasValues(ids.element, "element", [], [], ["0x456", "0x789"]);
    });
  });

  describe("addChanges", () => {
    afterEach(() => vi.restoreAllMocks());

    it("resolves uncommitted batch owners and misses without deferring ordinary addChange calls", async () => {
      await withEditTxn(sourceDb, "create uncommitted aspect", async (txn) => {
        const owner = Subject.insert(
          txn,
          IModel.rootSubjectId,
          "uncommitted owner"
        );
        const props: ExternalSourceAspectProps = {
          classFullName: ExternalSourceAspect.classFullName,
          element: { id: owner },
          scope: { id: IModel.rootSubjectId },
          kind: "Element",
          identifier: "aspect",
        };
        const aspect = txn.insertAspect(props);
        const classId = sourceDb.withQueryReader(
          `SELECT ECClassId FROM ${ExternalSourceAspect.classFullName} WHERE ECInstanceId=:id`,
          (reader) => {
            expect(reader.step()).toBe(true);
            return reader.current[0];
          },
          new QueryBinder().bindId("id", aspect)
        );
        const change = (id: string): ChangeInstance => ({
          ECInstanceId: id,
          ECClassId: classId,
          $meta: {
            op: "Updated",
            stage: "New",
            tables: ["bis_ElementMultiAspect"],
            changeIndexes: [1],
            instanceKey: `${classId}-${id}`,
            propFilter: PropertyFilter.BisCoreElement,
            changeFetchedPropNames: [],
            isIndirectChange: false,
          },
        });
        const ids = new ChangedInstanceIds(sourceDb);
        const getAspectSpy = vi.spyOn(sourceDb.elements, "getAspect");
        const bindSpy = vi.spyOn(QueryBinder.prototype, "bindIdSet");
        let immediateChange: Promise<void> | undefined;
        function* batch() {
          yield change(aspect);
          // Run after the first batch item initialized class metadata, but before the batch finishes.
          immediateChange = ids.addChange(change(aspect));
          expect(getAspectSpy).toHaveBeenCalledTimes(1);
          for (let i = 0; i < 3; i++) {
            yield change(aspect);
            yield change("0xffffffffff");
          }
        }
        await ids.addChanges(batch());
        await immediateChange;
        expect([...ids.aspectOwnerElementIds]).toEqual([owner]);
        expect(getAspectSpy).toHaveBeenCalledTimes(1);
        expect(bindSpy.mock.calls).toEqual([
          ["aspectIds", new Set([aspect, "0xffffffffff"])],
        ]);

        let iteratorClosed = false;
        function* invalidBatch() {
          try {
            yield { ...change(aspect), ECClassId: undefined };
          } finally {
            iteratorClosed = true;
          }
        }
        await expect(ids.addChanges(invalidBatch())).rejects.toThrow(
          "ECClassId was not found"
        );
        expect(iteratorClosed).toBe(true);
        await ids.addChange(change(aspect));
        expect(getAspectSpy).toHaveBeenCalledTimes(2);
      });
    });
  });
});
