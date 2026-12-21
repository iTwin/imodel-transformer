/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/

import { assert, expect } from "vitest";
import * as fs from "node:fs";
import * as path from "node:path";
import * as Semver from "semver";
import {
  CategorySelector,
  DefinitionModel,
  DisplayStyle3d,
  DocumentListModel,
  Drawing,
  DrawingCategory,
  DrawingGraphic,
  DrawingModel,
  EditTxn,
  // eslint-disable-next-line @typescript-eslint/no-redeclare
  Element,
  ElementAspect,
  ElementMultiAspect,
  ElementOwnsChildElements,
  ElementOwnsExternalSourceAspects,
  ElementOwnsMultiAspects,
  ElementOwnsUniqueAspect,
  ElementRefersToElements,
  ElementUniqueAspect,
  ExternalSourceAspect,
  GenericGraphicalModel3d,
  GenericPhysicalMaterial,
  GeometricElement,
  GeometryPart,
  Graphic3d,
  GraphicalElement3dRepresentsElement,
  IModelDb,
  IModelElementCloneContext,
  IModelJsFs,
  InformationRecordModel,
  InformationRecordPartition,
  LineStyleDefinition,
  LinkElement,
  Model,
  ModelSelector,
  OrthographicViewDefinition,
  PhysicalModel,
  PhysicalObject,
  PhysicalPartition,
  PhysicalType,
  Relationship,
  RenderMaterialElement,
  RepositoryLink,
  Schema,
  SnapshotDb,
  SpatialCategory,
  SqliteStatement,
  StandaloneDb,
  SubCategory,
  Subject,
  Texture,
  withEditTxn,
} from "@itwin/core-backend";
import coreBackendPkgJson from "@itwin/core-backend/package.json" with { type: "json" };
import * as ECSchemaMetaData from "@itwin/ecschema-metadata";

import * as TestUtils from "../TestUtils/index.js";
import {
  DbResult,
  Guid,
  Id64,
  Id64String,
  Logger,
  LoggingMetaData,
  LogLevel,
  OpenMode,
} from "@itwin/core-bentley";
import {
  AxisAlignedBox3d,
  Code,
  CodeScopeSpec,
  CodeSpec,
  ColorDef,
  CreateIModelProps,
  ElementAspectProps,
  ElementProps,
  ExternalSourceAspectProps,
  GeometricElement2dProps,
  GeometricElement3dProps,
  GeometryParams,
  GeometryPartProps,
  GeometryStreamBuilder,
  ImageSourceFormat,
  IModel,
  LineStyle,
  PhysicalElementProps,
  Placement3d,
  ProfileOptions,
  QueryBinder,
  QueryRowFormat,
  RelatedElement,
  RelationshipProps,
  RepositoryLinkProps,
} from "@itwin/core-common";
import {
  Arc3d,
  LineSegment3d,
  Point3d,
  Range3d,
  StandardViewIndex,
  Transform,
  YawPitchRollAngles,
} from "@itwin/core-geometry";
import {
  ChangedInstanceIds,
  ExportedRelationship,
  IModelExporter,
  IModelExportHandler,
} from "../../IModelExporter.js";
import {
  IModelTransformer,
  IModelTransformOptions,
} from "../../IModelTransformer.js";
import { TransformerLoggerCategory } from "../../TransformerLoggerCategory.js";
import { IModelTransformerError } from "../../IModelTransformerError.js";
import { initializeBranchProvenance } from "../../BranchProvenanceInitializer.js";
import {
  AspectTrackingImporter,
  AspectTrackingTransformer,
  assertIdentityTransformation,
  AssertOrderTransformer,
  ClassCounter,
  cmpProfileVersion,
  createStartedEditTxn,
  expectTransformerError,
  FilterByViewTransformer,
  getProfileVersion,
  IModelToTextFileExporter,
  IModelTransformer3d,
  IModelTransformerTestUtils,
  PhysicalModelConsolidator,
  RecordingIModelImporter,
  runWithCpuProfiler,
  TestIModelTransformer,
  TransformerExtensiveTestScenario,
} from "../IModelTransformerUtils.js";
import { KnownTestLocations } from "../TestUtils/KnownTestLocations.js";

import { SchemaTestUtils } from "../TestUtils/index.js";

describe("IModelTransformer", () => {
  const outputDir = path.join(
    KnownTestLocations.outputDir,
    "IModelTransformer"
  );

  /** Instead creating empty snapshots and populating them via routines for new tests incurring a wait,
   * if it's going to be reused, store it here as a getter and a promise that `SnapshotDb.createFrom` can be called on
   */
  class ReusedSnapshots {
    private static _extensiveTestScenario: Promise<SnapshotDb> | undefined;

    public static get extensiveTestScenario(): Promise<SnapshotDb> {
      return (this._extensiveTestScenario ??= (async () => {
        const dbPath = IModelTransformerTestUtils.prepareOutputFile(
          "IModelTransformer",
          "ReusedExtensiveTestScenario.bim"
        );
        const db = SnapshotDb.createEmpty(dbPath, {
          rootSubject: { name: "ReusedExtensiveTestScenario" },
          createClassViews: true,
        });
        await withEditTxn(db, "prepare and populate", async () => {
          await TransformerExtensiveTestScenario.prepareDb(db);
          await TransformerExtensiveTestScenario.populateDb(db);
        });
        return db;
      })());
    }

    public static async cleanup() {
      (await this._extensiveTestScenario)?.close();
    }
  }

  beforeAll(async () => {
    if (!IModelJsFs.existsSync(KnownTestLocations.outputDir)) {
      IModelJsFs.mkdirSync(KnownTestLocations.outputDir);
    }
    if (!IModelJsFs.existsSync(outputDir)) {
      IModelJsFs.mkdirSync(outputDir);
    }
  });

  beforeEach(async () => {
    // initialize logging
    if (process.env.LOG_TRANSFORMER_IN_TESTS) {
      Logger.initializeToConsole();
      Logger.setLevelDefault(LogLevel.Error);
      Logger.setLevel(TransformerLoggerCategory.IModelExporter, LogLevel.Trace);
      Logger.setLevel(TransformerLoggerCategory.IModelImporter, LogLevel.Trace);
      Logger.setLevel(
        TransformerLoggerCategory.IModelTransformer,
        LogLevel.Trace
      );
    }
  });

  afterAll(async () => {
    await ReusedSnapshots.cleanup();
  });

  it("should transform changes from source to target", async () => {
    // Source IModelDb
    const sourceDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "TestIModelTransformer-Source.bim"
    );
    const sourceDb = SnapshotDb.createFrom(
      await ReusedSnapshots.extensiveTestScenario,
      sourceDbFile
    );
    // Target IModelDb
    const targetDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "TestIModelTransformer-Target.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbFile, {
      rootSubject: { name: "TestIModelTransformer-Target" },
    });
    await TransformerExtensiveTestScenario.prepareTargetDb(targetDb);

    const numSourceUniqueAspects = await count(
      sourceDb,
      ElementUniqueAspect.classFullName
    );
    const numSourceMultiAspects = await count(
      sourceDb,
      ElementMultiAspect.classFullName
    );
    const numSourceRelationships = await count(
      sourceDb,
      ElementRefersToElements.classFullName
    );
    assert.isAtLeast(numSourceUniqueAspects, 1);
    assert.isAtLeast(numSourceMultiAspects, 1);
    assert.isAtLeast(numSourceRelationships, 1);

    if (true) {
      // initial import
      Logger.logInfo(
        TransformerLoggerCategory.IModelTransformer,
        "=============="
      );
      Logger.logInfo(
        TransformerLoggerCategory.IModelTransformer,
        "Initial Import"
      );
      Logger.logInfo(
        TransformerLoggerCategory.IModelTransformer,
        "=============="
      );
      const testEditTxn = new EditTxn(targetDb, "IModelTransformer");
      testEditTxn.start();
      const targetImporter = new RecordingIModelImporter(testEditTxn);
      const transformer = await TestIModelTransformer.create(
        sourceDb,
        targetImporter,
        {
          forceExternalSourceAspectProvenance: true,
        }
      );
      assert.isTrue(transformer.context.isBetweenIModels);
      await transformer.process();
      testEditTxn.saveChanges();
      assert.isAtLeast(targetImporter.numModelsInserted, 1);
      assert.equal(targetImporter.numModelsUpdated, 0);
      assert.isAtLeast(targetImporter.numElementsInserted, 1);
      assert.isAtLeast(targetImporter.numElementsUpdated, 1);
      assert.equal(targetImporter.numElementsExplicitlyDeleted, 0);
      assert.isAtLeast(targetImporter.numElementAspectsInserted, 1);
      assert.equal(targetImporter.numElementAspectsUpdated, 0);
      assert.isAtLeast(targetImporter.numRelationshipsInserted, 1);
      assert.equal(targetImporter.numRelationshipsUpdated, 0);
      assert.isAtLeast(
        await count(targetDb, ElementRefersToElements.classFullName),
        1
      );
      assert.isAtLeast(
        await count(targetDb, InformationRecordPartition.classFullName),
        1
      );
      assert.isAtLeast(
        await count(targetDb, InformationRecordModel.classFullName),
        1
      );
      assert.isAtLeast(
        await count(
          targetDb,
          "ExtensiveTestScenarioTarget:PhysicalPartitionIsTrackedByRecords"
        ),
        1
      );
      assert.isAtLeast(
        await count(targetDb, "ExtensiveTestScenarioTarget:AuditRecord"),
        1
      );
      assert.equal(
        3,
        await count(
          targetDb,
          "ExtensiveTestScenarioTarget:TargetInformationRecord"
        )
      );
      TransformerExtensiveTestScenario.assertTargetDbContents(
        sourceDb,
        targetDb,
        { expectEsas: true }
      );
      testEditTxn.end();
      transformer.dispose();
    }

    const numTargetElements = await count(targetDb, Element.classFullName);
    const numTargetUniqueAspects = await count(
      targetDb,
      ElementUniqueAspect.classFullName
    );
    const numTargetMultiAspects = await count(
      targetDb,
      ElementMultiAspect.classFullName
    );
    const numTargetExternalSourceAspects = await count(
      targetDb,
      ExternalSourceAspect.classFullName
    );
    const numTargetRelationships = await count(
      targetDb,
      ElementRefersToElements.classFullName
    );
    assert.isAtLeast(numTargetElements, 1);
    assert.isAtLeast(numTargetUniqueAspects, 1);
    assert.isAtLeast(numTargetMultiAspects, 1);
    assert.isAtLeast(numTargetRelationships, 1);

    if (true) {
      // tests of IModelExporter
      // test #1 - export structure
      const exportFileName: string =
        IModelTransformerTestUtils.prepareOutputFile(
          "IModelTransformer",
          "TestIModelTransformer-Source-Export.txt"
        );
      assert.isFalse(IModelJsFs.existsSync(exportFileName));
      const exporter = new IModelToTextFileExporter(sourceDb, exportFileName);
      await exporter.export();
      assert.isTrue(IModelJsFs.existsSync(exportFileName));

      // test #2 - count occurrences of classFullNames
      const classCountsFileName: string =
        IModelTransformerTestUtils.prepareOutputFile(
          "IModelTransformer",
          "TestIModelTransformer-Source-Counts.txt"
        );
      assert.isFalse(IModelJsFs.existsSync(classCountsFileName));
      const classCounter = new ClassCounter(sourceDb, classCountsFileName);
      await classCounter.count();
      assert.isTrue(IModelJsFs.existsSync(classCountsFileName));
    }

    if (true) {
      // second import with no changes to source, should only update lastmod of elements
      Logger.logInfo(TransformerLoggerCategory.IModelTransformer, "");
      Logger.logInfo(
        TransformerLoggerCategory.IModelTransformer,
        "================="
      );
      Logger.logInfo(
        TransformerLoggerCategory.IModelTransformer,
        "Reimport (no-op)"
      );
      Logger.logInfo(
        TransformerLoggerCategory.IModelTransformer,
        "================="
      );
      const testEditTxn2 = new EditTxn(targetDb, "IModelTransformer");
      testEditTxn2.start();
      const targetImporter = new RecordingIModelImporter(testEditTxn2);
      const transformer = await TestIModelTransformer.create(
        sourceDb,
        targetImporter,
        {
          forceExternalSourceAspectProvenance: true,
        }
      );
      await transformer.process();
      assert.equal(targetImporter.numModelsInserted, 0);
      assert.equal(targetImporter.numModelsUpdated, 0);
      assert.equal(targetImporter.numElementsInserted, 0);
      // TODO: explain which elements are updated
      assert.equal(targetImporter.numElementsUpdated, 38);
      assert.equal(targetImporter.numElementsExplicitlyDeleted, 0);
      assert.equal(targetImporter.numElementAspectsInserted, 0);
      assert.equal(targetImporter.numElementAspectsUpdated, 0);
      assert.equal(targetImporter.numRelationshipsInserted, 0);
      assert.equal(targetImporter.numRelationshipsUpdated, 0);
      assert.equal(targetImporter.numRelationshipsDeleted, 0);
      // assert.equal(numTargetElements, count(targetDb, Element.classFullName), "Second import should not add elements");
      assert.equal(
        numTargetExternalSourceAspects,
        await count(targetDb, ExternalSourceAspect.classFullName),
        "Second import should not add aspects"
      );
      assert.equal(
        numTargetRelationships,
        await count(targetDb, ElementRefersToElements.classFullName),
        "Second import should not add relationships"
      );
      assert.equal(
        3,
        await count(sourceDb, "ExtensiveTestScenario:SourceInformationRecord")
      );
      assert.equal(
        3,
        await count(
          targetDb,
          "ExtensiveTestScenarioTarget:TargetInformationRecord"
        )
      );
      testEditTxn2.end();
      transformer.dispose();
    }

    IModelTransformerTestUtils.dumpIModelInfo(sourceDb);
    IModelTransformerTestUtils.dumpIModelInfo(targetDb);
    sourceDb.close();
    targetDb.close();
  });

  it("should synchronize changes from master to branch and back", async () => {
    // Simulate branching workflow by initializing branchDb to be a copy of the populated masterDb
    const masterDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "Master.bim"
    );
    const masterDb = SnapshotDb.createFrom(
      await ReusedSnapshots.extensiveTestScenario,
      masterDbFile
    );
    const branchDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "Branch.bim"
    );
    const branchDb = SnapshotDb.createFrom(masterDb, branchDbFile, {
      createClassViews: true,
    });

    const numMasterElements = await count(masterDb, Element.classFullName);
    const numMasterRelationships = await count(
      masterDb,
      ElementRefersToElements.classFullName
    );
    assert.isAtLeast(numMasterElements, 12);
    assert.isAtLeast(numMasterRelationships, 1);
    assert.equal(
      numMasterElements,
      await count(branchDb, Element.classFullName)
    );
    assert.equal(
      numMasterRelationships,
      await count(branchDb, ElementRefersToElements.classFullName)
    );
    assert.equal(0, await count(branchDb, ExternalSourceAspect.classFullName));

    // Ensure that branch initialization did not add any new Elements or Relationships, but did add ExternalSourceAspects
    await initializeBranchProvenance({
      master: masterDb,
      branch: branchDb,
      targetScopeElementId: IModel.rootSubjectId,
    });
    const masterToBranchEditTxn = new EditTxn(branchDb, "IModelTransformer");
    masterToBranchEditTxn.start();
    assert.equal(
      numMasterElements,
      await count(branchDb, Element.classFullName)
    );
    assert.equal(
      numMasterRelationships,
      await count(branchDb, ElementRefersToElements.classFullName)
    );
    const scopeAspectReader = branchDb.createQueryReader(
      `SELECT COUNT(*) FROM ${ExternalSourceAspect.classFullName} WHERE Kind=:kind`,
      new QueryBinder().bindString("kind", ExternalSourceAspect.Kind.Scope),
      { usePrimaryConn: true }
    );
    assert.isTrue(await scopeAspectReader.step());
    assert.equal(scopeAspectReader.current[0], 1); // provenance aspect added for target scope element

    // Confirm that provenance (captured in ExternalSourceAspects) was set correctly
    const sql = `SELECT aspect.Identifier,aspect.Element.Id FROM ${ExternalSourceAspect.classFullName} aspect WHERE aspect.Kind=:kind`;
    const params = new QueryBinder().bindString(
      "kind",
      ExternalSourceAspect.Kind.Element
    );
    for await (const row of branchDb.createQueryReader(sql, params)) {
      const masterElementId = row[0];
      const branchElementId = row[1];
      assert.equal(masterElementId, branchElementId);
    }

    // Make changes to simulate working on the branch
    TransformerExtensiveTestScenario.updateDb(branchDb);
    TransformerExtensiveTestScenario.assertUpdatesInDb(branchDb);
    masterToBranchEditTxn.saveChanges();

    const numBranchElements = await count(branchDb, Element.classFullName);
    const numBranchRelationships = await count(
      branchDb,
      ElementRefersToElements.classFullName
    );
    assert.notEqual(numBranchElements, numMasterElements);
    assert.notEqual(numBranchRelationships, numMasterRelationships);

    // Synchronize changes from branch back to master
    const branchToMasterEditTxn = new EditTxn(masterDb, "IModelTransformer");
    branchToMasterEditTxn.start();
    const branchToMasterTransformer = new IModelTransformer(
      { source: branchDb, target: branchToMasterEditTxn },
      { enableProvenance: false }
    );
    await branchToMasterTransformer.process();
    branchToMasterTransformer.dispose();
    branchToMasterEditTxn.saveChanges();
    TransformerExtensiveTestScenario.assertUpdatesInDb(masterDb, false);
    assert.equal(
      numBranchElements,
      (await count(masterDb, Element.classFullName)) - 5
    ); // processAll cannot detect deletes when isReverseSynchronization=true
    assert.equal(
      numBranchRelationships,
      (await count(masterDb, ElementRefersToElements.classFullName)) - 1
    ); // processAll cannot detect deletes when isReverseSynchronization=true
    assert.equal(0, await count(masterDb, ExternalSourceAspect.classFullName));

    masterDb.close();
    branchDb.close();
  });

  async function count(
    iModelDb: IModelDb,
    classFullName: string
  ): Promise<number> {
    const sql = `SELECT COUNT(*) FROM ${classFullName}`;
    const reader = iModelDb.createQueryReader(sql, undefined, {
      usePrimaryConn: true,
    });
    return (await reader.step()) ? reader.current[0] : 0;
  }

  it("should import everything below a Subject", async () => {
    // Source IModelDb
    const sourceDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "SourceImportSubject.bim"
    );
    const sourceDb = SnapshotDb.createFrom(
      await ReusedSnapshots.extensiveTestScenario,
      sourceDbFile
    );
    const sourceSubjectId = sourceDb.elements.queryElementIdByCode(
      Subject.createCode(sourceDb, IModel.rootSubjectId, "Subject")
    )!;
    assert.isTrue(Id64.isValidId64(sourceSubjectId));
    // Target IModelDb
    const targetDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "TargetImportSubject.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbFile, {
      rootSubject: { name: "TargetImportSubject" },
    });
    await TransformerExtensiveTestScenario.prepareTargetDb(targetDb);
    const targetSubjectId = withEditTxn(targetDb, "insert test data", (txn) =>
      Subject.insert(
        txn,
        IModel.rootSubjectId,
        "Target Subject",
        "Target Subject Description"
      )
    );
    assert.isTrue(Id64.isValidId64(targetSubjectId));
    // Import from beneath source Subject into target Subject
    const targetEditTxn = createStartedEditTxn(targetDb);
    const transformer = await TestIModelTransformer.create(
      sourceDb,
      targetEditTxn
    );
    await transformer.processFonts();
    await transformer.processSubject(sourceSubjectId, targetSubjectId);
    await transformer.processRelationships(
      ElementRefersToElements.classFullName
    );
    transformer.dispose();
    targetEditTxn.saveChanges("save changes");
    targetEditTxn.end();
    TransformerExtensiveTestScenario.assertTargetDbContents(
      sourceDb,
      targetDb,
      { targetSubjectName: "Target Subject" }
    );
    const targetSubject: Subject =
      targetDb.elements.getElement<Subject>(targetSubjectId);
    assert.equal(targetSubject.description, "Target Subject Description");
    // Close
    sourceDb.close();
    targetDb.close();
  });

  /** @note For debugging/testing purposes, you can use `it.only` and hard-code `sourceFileName` to test cloning of a particular iModel. */
  it("should clone test file", async () => {
    // open source iModel
    const sourceFileName = TestUtils.IModelTestUtils.resolveAssetFile(
      "CompatibilityTestSeed.bim"
    );
    const sourceDb = SnapshotDb.openFile(sourceFileName);
    const numSourceElements = await count(sourceDb, Element.classFullName);
    assert.exists(sourceDb);
    assert.isAtLeast(numSourceElements, 12);
    // create target iModel
    const targetDbFile = path.join(
      KnownTestLocations.outputDir,
      "IModelTransformer",
      "Clone-Target.bim"
    );
    if (IModelJsFs.existsSync(targetDbFile)) {
      IModelJsFs.removeSync(targetDbFile);
    }
    const targetDbProps: CreateIModelProps = {
      rootSubject: {
        name: `Cloned target of ${
          sourceDb.elements.getRootSubject().code.value
        }`,
      },
      ecefLocation: sourceDb.ecefLocation,
    };
    const targetDb = SnapshotDb.createEmpty(targetDbFile, targetDbProps);
    assert.exists(targetDb);
    // import
    const editTxn = new EditTxn(targetDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer({
      source: sourceDb,
      target: editTxn,
    });
    await transformer.processSchemas();
    await transformer.process();
    editTxn.saveChanges();
    transformer.dispose();
    const numTargetElements = await count(targetDb, Element.classFullName);
    assert.isAtLeast(numTargetElements, numSourceElements);
    assert.deepEqual(sourceDb.ecefLocation, targetDb.ecefLocation);
    // clean up
    sourceDb.close();
    targetDb.close();
  });

  it("should include source provenance", async () => {
    // create source iModel
    const sourceDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "SourceProvenance.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: { name: "Source Provenance Test" },
    });
    const sourceRepositoryId = IModelTransformerTestUtils.insertRepositoryLink(
      sourceDb,
      "master.dgn",
      "https://test.bentley.com/folder/master.dgn",
      "DGN"
    );
    const sourceExternalSourceId =
      IModelTransformerTestUtils.insertExternalSource(
        sourceDb,
        sourceRepositoryId,
        "Default Model"
      );
    withEditTxn(sourceDb, "insert test data", (txn) => {
      const sourceCategoryId = SpatialCategory.insert(
        txn,
        IModel.dictionaryId,
        "SpatialCategory",
        {
          color: ColorDef.green.toJSON(),
        }
      );
      const sourceModelId = PhysicalModel.insert(
        txn,
        IModel.rootSubjectId,
        "Physical"
      );
      for (const x of [1, 2, 3]) {
        const physicalObjectProps: PhysicalElementProps = {
          classFullName: PhysicalObject.classFullName,
          model: sourceModelId,
          category: sourceCategoryId,
          code: Code.createEmpty(),
          userLabel: `PhysicalObject(${x})`,
          geom: IModelTransformerTestUtils.createBox(Point3d.create(1, 1, 1)),
          placement: Placement3d.fromJSON({ origin: { x }, angles: {} }),
        };
        const physicalObjectId = txn.insertElement(physicalObjectProps);
        const aspectProps: ExternalSourceAspectProps = {
          // simulate provenance from a Connector
          classFullName: ExternalSourceAspect.classFullName,
          element: {
            id: physicalObjectId,
            relClassName: ElementOwnsExternalSourceAspects.classFullName,
          },
          scope: { id: sourceExternalSourceId },
          source: { id: sourceExternalSourceId },
          identifier: `ID${x}`,
          kind: ExternalSourceAspect.Kind.Element,
        };
        txn.insertAspect(aspectProps);
      }
    });

    // create target iModel
    const targetDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "SourceProvenance-Target.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbFile, {
      rootSubject: { name: "Source Provenance Test (Target)" },
    });

    // clone
    const editTxn = new EditTxn(targetDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer(
      { source: sourceDb, target: editTxn },
      {
        includeSourceProvenance: true,
      }
    );
    await transformer.process();
    editTxn.saveChanges();

    // verify target contents
    assert.equal(1, await count(sourceDb, RepositoryLink.classFullName));
    const targetRepositoryId = targetDb.elements.queryElementIdByCode(
      LinkElement.createCode(targetDb, IModel.repositoryModelId, "master.dgn")
    )!;
    assert.isTrue(Id64.isValidId64(targetRepositoryId));
    const targetExternalSourceId = IModelTransformerTestUtils.queryByUserLabel(
      targetDb,
      "Default Model"
    );
    assert.isTrue(Id64.isValidId64(targetExternalSourceId));
    const targetCategoryId = targetDb.elements.queryElementIdByCode(
      SpatialCategory.createCode(
        targetDb,
        IModel.dictionaryId,
        "SpatialCategory"
      )
    )!;
    assert.isTrue(Id64.isValidId64(targetCategoryId));
    const targetPhysicalObjectIds = [
      IModelTransformerTestUtils.queryByUserLabel(
        targetDb,
        "PhysicalObject(1)"
      ),
      IModelTransformerTestUtils.queryByUserLabel(
        targetDb,
        "PhysicalObject(2)"
      ),
      IModelTransformerTestUtils.queryByUserLabel(
        targetDb,
        "PhysicalObject(3)"
      ),
    ];
    for (const targetPhysicalObjectId of targetPhysicalObjectIds) {
      assert.isTrue(Id64.isValidId64(targetPhysicalObjectId));
      const physicalObject = targetDb.elements.getElement<PhysicalObject>(
        targetPhysicalObjectId,
        PhysicalObject
      );
      assert.equal(physicalObject.category, targetCategoryId);
      const aspects = targetDb.elements.getAspects(
        targetPhysicalObjectId,
        ExternalSourceAspect.classFullName
      );
      assert.equal(1, aspects.length, "Expect original source provenance");
      for (const aspect of aspects) {
        const externalSourceAspect = aspect as ExternalSourceAspect;
        if (
          externalSourceAspect.scope?.id === transformer.targetScopeElementId
        ) {
          // provenance added by IModelTransformer
          assert.equal(
            externalSourceAspect.kind,
            ExternalSourceAspect.Kind.Element
          );
        } else {
          // provenance carried over from the source iModel
          assert.equal(externalSourceAspect.scope?.id, targetExternalSourceId);
          assert.equal(externalSourceAspect.source!.id, targetExternalSourceId);
          assert.isTrue(externalSourceAspect.identifier.startsWith("ID"));
          assert.isTrue(
            physicalObject.userLabel!.includes(
              externalSourceAspect.identifier[2]
            )
          );
          assert.equal(
            externalSourceAspect.kind,
            ExternalSourceAspect.Kind.Element
          );
        }
      }
    }

    // clean up
    transformer.dispose();
    sourceDb.close();
    targetDb.close();
  });

  it("should transform 3d elements in target iModel", async () => {
    // create source iModel
    const sourceDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "Transform3d-Source.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: { name: "Transform3d-Source" },
    });
    const categoryId: Id64String = withEditTxn(
      sourceDb,
      "insert test data",
      (txn) =>
        SpatialCategory.insert(txn, IModel.dictionaryId, "SpatialCategory", {
          color: ColorDef.green.toJSON(),
        })
    );
    const sourceModelId: Id64String = withEditTxn(
      sourceDb,
      "insert test data",
      (txn) => PhysicalModel.insert(txn, IModel.rootSubjectId, "Physical")
    );
    const xArray: number[] = [1, 3, 5, 7, 9];
    const yArray: number[] = [0, 2, 4, 6, 8];
    for (const x of xArray) {
      for (const y of yArray) {
        const physicalObjectProps1: PhysicalElementProps = {
          classFullName: PhysicalObject.classFullName,
          model: sourceModelId,
          category: categoryId,
          code: Code.createEmpty(),
          userLabel: `PhysicalObject(${x},${y})`,
          geom: IModelTransformerTestUtils.createBox(Point3d.create(1, 1, 1)),
          placement: Placement3d.fromJSON({ origin: { x, y }, angles: {} }),
        };
        withEditTxn(sourceDb, "insertElement", (txn) =>
          txn.insertElement(physicalObjectProps1)
        );
      }
    }
    const sourceModel: PhysicalModel =
      sourceDb.models.getModel<PhysicalModel>(sourceModelId);
    const sourceModelExtents: AxisAlignedBox3d = sourceModel.queryExtents();
    assert.deepEqual(sourceModelExtents, new Range3d(1, 0, 0, 10, 9, 1));
    // create target iModel
    const targetDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "Transform3d-Target.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbFile, {
      rootSubject: { name: "Transform3d-Target" },
    });
    // transform
    const transform3d: Transform = Transform.createTranslation(
      new Point3d(100, 200)
    );
    const editTxn = new EditTxn(targetDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer3d(sourceDb, editTxn, transform3d);
    await transformer.process();
    const targetModelId: Id64String =
      transformer.context.findTargetElementId(sourceModelId);
    const targetModel: PhysicalModel =
      targetDb.models.getModel<PhysicalModel>(targetModelId);
    const targetModelExtents: AxisAlignedBox3d = targetModel.queryExtents();
    assert.deepEqual(targetModelExtents, new Range3d(101, 200, 0, 110, 209, 1));
    assert.deepEqual(
      targetModelExtents,
      transform3d.multiplyRange(sourceModelExtents)
    );
    // clean up
    transformer.dispose();
    sourceDb.close();
    targetDb.close();
  });

  it("should combine models", async () => {
    const sourceDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "source-separate-models.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: { name: "Separate Models" },
    });
    let sourceElementId11!: Id64String;
    let sourceElementId21!: Id64String;
    withEditTxn(sourceDb, "insert test data", (txn) => {
      const sourceCategoryId = SpatialCategory.insert(
        txn,
        IModel.dictionaryId,
        "Category",
        {}
      );
      const sourceModelId1 = PhysicalModel.insert(
        txn,
        IModel.rootSubjectId,
        "M1"
      );
      const sourceModelId2 = PhysicalModel.insert(
        txn,
        IModel.rootSubjectId,
        "M2"
      );
      sourceElementId11 = txn.insertElement({
        classFullName: PhysicalObject.classFullName,
        model: sourceModelId1,
        code: Code.createEmpty(),
        userLabel: "PhysicalObject-M1-E1",
        category: sourceCategoryId,
        geom: IModelTransformerTestUtils.createBox(new Point3d(1, 1, 1)),
        placement: Placement3d.fromJSON({
          origin: { x: 1, y: 1 },
          angles: {},
        }),
      } as PhysicalElementProps);
      sourceElementId21 = txn.insertElement({
        classFullName: PhysicalObject.classFullName,
        model: sourceModelId2,
        code: Code.createEmpty(),
        userLabel: "PhysicalObject-M2-E1",
        category: sourceCategoryId,
        geom: IModelTransformerTestUtils.createBox(new Point3d(2, 2, 2)),
        placement: Placement3d.fromJSON({
          origin: { x: 2, y: 2 },
          angles: {},
        }),
      } as PhysicalElementProps);
    });
    assert.equal(await count(sourceDb, PhysicalPartition.classFullName), 2);
    assert.equal(await count(sourceDb, PhysicalModel.classFullName), 2);
    assert.equal(await count(sourceDb, PhysicalObject.classFullName), 2);

    const targetDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "target-combined-model.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbFile, {
      rootSubject: { name: "Combined Model" },
    });
    const targetModelId = withEditTxn(targetDb, "insert test data", (txn) =>
      PhysicalModel.insert(txn, IModel.rootSubjectId, "PhysicalModel-Combined")
    );

    const consolidateEditTxn = createStartedEditTxn(targetDb);
    const transformer = new PhysicalModelConsolidator(
      sourceDb,
      targetDb,
      consolidateEditTxn,
      targetModelId
    );
    await transformer.process();
    consolidateEditTxn.end();

    const targetElement11 = targetDb.elements.getElement(
      transformer.context.findTargetElementId(sourceElementId11)
    );
    assert.equal(targetElement11.userLabel, "PhysicalObject-M1-E1");
    assert.equal(targetElement11.model, targetModelId);
    const targetElement21 = targetDb.elements.getElement(
      transformer.context.findTargetElementId(sourceElementId21)
    );
    assert.equal(targetElement21.userLabel, "PhysicalObject-M2-E1");
    assert.equal(targetElement21.model, targetModelId);
    const targetPartition = targetDb.elements.getElement(targetModelId);
    assert.equal(
      targetPartition.code.value,
      "PhysicalModel-Combined",
      "Original CodeValue should be retained"
    );
    assert.equal(await count(targetDb, PhysicalPartition.classFullName), 1);
    assert.equal(await count(targetDb, PhysicalModel.classFullName), 1);
    assert.equal(await count(targetDb, PhysicalObject.classFullName), 2);

    transformer.dispose();
    sourceDb.close();
    targetDb.close();
  });

  it("should sync Team iModels into Shared", async () => {
    const iModelShared: SnapshotDb =
      IModelTransformerTestUtils.createSharedIModel(
        outputDir,
        ["A", "B"],
        "shared"
      );

    if (true) {
      const iModelA: SnapshotDb = IModelTransformerTestUtils.createTeamIModel(
        outputDir,
        "A",
        Point3d.create(0, 0, 0),
        ColorDef.green,
        "team"
      );
      IModelTransformerTestUtils.assertTeamIModelContents(iModelA, "A");
      const iModelExporterA = new IModelExporter(iModelA);
      iModelExporterA.excludeElement(
        iModelA.elements.queryElementIdByCode(
          Subject.createCode(iModelA, IModel.rootSubjectId, "Context")
        )!
      );
      const subjectId: Id64String = IModelTransformerTestUtils.querySubjectId(
        iModelShared,
        "A"
      );
      const transformerA2SEditTxn = new EditTxn(
        iModelShared,
        "IModelTransformer"
      );
      transformerA2SEditTxn.start();
      const transformerA2S = new IModelTransformer(
        { source: iModelExporterA, target: transformerA2SEditTxn },
        {
          targetScopeElementId: subjectId,
          danglingReferencesBehavior: "ignore",
          skipPropagateChangesToRootElements: false,
        }
      );
      transformerA2S.context.remapElement(IModel.rootSubjectId, subjectId);
      await transformerA2S.process();
      transformerA2SEditTxn.saveChanges("Imported A");
      transformerA2SEditTxn.end();
      transformerA2S.dispose();
      // Make sure some properties, for example, description, can persist
      const teamIModelA: Subject = iModelA.elements.getElement<Subject>(
        IModel.rootSubjectId
      );
      const sharedIModelA: Subject =
        iModelShared.elements.getElement<Subject>(subjectId);
      assert.equal(teamIModelA.description, sharedIModelA.description);
      IModelTransformerTestUtils.dumpIModelInfo(iModelA);
      iModelA.close();
      IModelTransformerTestUtils.assertSharedIModelContents(iModelShared, [
        "A",
      ]);
    }

    if (true) {
      const iModelB: SnapshotDb = IModelTransformerTestUtils.createTeamIModel(
        outputDir,
        "B",
        Point3d.create(0, 10, 0),
        ColorDef.blue
      );
      IModelTransformerTestUtils.assertTeamIModelContents(iModelB, "B");
      const iModelExporterB = new IModelExporter(iModelB);
      iModelExporterB.excludeElement(
        iModelB.elements.queryElementIdByCode(
          Subject.createCode(iModelB, IModel.rootSubjectId, "Context")
        )!
      );
      const subjectId: Id64String = IModelTransformerTestUtils.querySubjectId(
        iModelShared,
        "B"
      );
      const transformerB2SEditTxn = new EditTxn(
        iModelShared,
        "IModelTransformer"
      );
      transformerB2SEditTxn.start();
      const transformerB2S = new IModelTransformer(
        { source: iModelExporterB, target: transformerB2SEditTxn },
        {
          targetScopeElementId: subjectId,
          danglingReferencesBehavior: "ignore",
        }
      );
      transformerB2S.context.remapElement(IModel.rootSubjectId, subjectId);
      await transformerB2S.process();
      transformerB2SEditTxn.saveChanges("Imported B");
      transformerB2SEditTxn.end();
      transformerB2S.dispose();
      IModelTransformerTestUtils.dumpIModelInfo(iModelB);
      iModelB.close();
      IModelTransformerTestUtils.assertSharedIModelContents(iModelShared, [
        "A",
        "B",
      ]);
    }

    if (true) {
      const iModelConsolidated: SnapshotDb =
        IModelTransformerTestUtils.createConsolidatedIModel(
          outputDir,
          "Consolidated"
        );
      const transformerS2CEditTxn = new EditTxn(
        iModelConsolidated,
        "IModelTransformer"
      );
      transformerS2CEditTxn.start();
      const transformerS2C = new IModelTransformer({
        source: iModelShared,
        target: transformerS2CEditTxn,
      });
      const subjectA: Id64String = IModelTransformerTestUtils.querySubjectId(
        iModelShared,
        "A"
      );
      const subjectB: Id64String = IModelTransformerTestUtils.querySubjectId(
        iModelShared,
        "B"
      );
      const definitionA: Id64String =
        IModelTransformerTestUtils.queryDefinitionPartitionId(
          iModelShared,
          subjectA,
          "A"
        );
      const definitionB: Id64String =
        IModelTransformerTestUtils.queryDefinitionPartitionId(
          iModelShared,
          subjectB,
          "B"
        );
      const definitionC: Id64String =
        IModelTransformerTestUtils.queryDefinitionPartitionId(
          iModelConsolidated,
          IModel.rootSubjectId,
          "Consolidated"
        );
      transformerS2C.context.remapElement(definitionA, definitionC);
      transformerS2C.context.remapElement(definitionB, definitionC);
      const physicalA: Id64String =
        IModelTransformerTestUtils.queryPhysicalPartitionId(
          iModelShared,
          subjectA,
          "A"
        );
      const physicalB: Id64String =
        IModelTransformerTestUtils.queryPhysicalPartitionId(
          iModelShared,
          subjectB,
          "B"
        );
      const physicalC: Id64String =
        IModelTransformerTestUtils.queryPhysicalPartitionId(
          iModelConsolidated,
          IModel.rootSubjectId,
          "Consolidated"
        );
      transformerS2C.context.remapElement(physicalA, physicalC);
      transformerS2C.context.remapElement(physicalB, physicalC);
      await transformerS2C.processModel(definitionA);
      await transformerS2C.processModel(definitionB);
      await transformerS2C.processModel(physicalA);
      await transformerS2C.processModel(physicalB);
      await transformerS2C.processRelationships(
        ElementRefersToElements.classFullName
      );
      transformerS2CEditTxn.end();
      transformerS2C.dispose();
      IModelTransformerTestUtils.assertConsolidatedIModelContents(
        iModelConsolidated,
        "Consolidated"
      );
      IModelTransformerTestUtils.dumpIModelInfo(iModelConsolidated);
      iModelConsolidated.close();
    }

    IModelTransformerTestUtils.dumpIModelInfo(iModelShared);
    iModelShared.close();
  });

  it("remap root subject to root subject", async () => {
    const sourceIModelFile: string =
      IModelTransformerTestUtils.prepareOutputFile(
        "IModelTransformer",
        "source.bim"
      );
    const targetIModelFile: string =
      IModelTransformerTestUtils.prepareOutputFile(
        "IModelTransformer",
        "target.bim"
      );
    const sourceIModelDb: SnapshotDb = SnapshotDb.createEmpty(
      sourceIModelFile,
      {
        rootSubject: { name: "rootSource" },
        createClassViews: true,
      }
    );
    const targetIModelDb: SnapshotDb = SnapshotDb.createEmpty(
      targetIModelFile,
      {
        rootSubject: { name: "rootTarget" },
        createClassViews: true,
      }
    );
    assert.exists(sourceIModelDb);
    assert.exists(targetIModelDb);

    const editTxn = new EditTxn(targetIModelDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer({
      source: sourceIModelDb,
      target: editTxn,
    });
    transformer.context.remapElement(
      IModel.rootSubjectId,
      IModel.rootSubjectId
    );
    await transformer.process();
    transformer.dispose();
    const sourceIModelSubject: Subject =
      sourceIModelDb.elements.getElement<Subject>(IModel.rootSubjectId);
    const targetIModelSubject: Subject =
      targetIModelDb.elements.getElement<Subject>(IModel.rootSubjectId);
    expect(sourceIModelSubject).to.have.property("parent").that.is.undefined;
    expect(sourceIModelSubject.code.scope).to.eq(IModel.rootSubjectId);
    // rootSubjectId's parent still doesn't exist after the clone
    expect(targetIModelSubject).to.have.property("parent").that.is.undefined;
    // the scope on its code is still itself.
    expect(targetIModelSubject.code.scope).to.eq(IModel.rootSubjectId);
    sourceIModelDb.close();
    targetIModelDb.close();
  });

  it("remap non-root subject to non-root subject", async () => {
    const sourceIModelFile: string =
      IModelTransformerTestUtils.prepareOutputFile(
        "IModelTransformer",
        "source.bim"
      );
    const targetIModelFile: string =
      IModelTransformerTestUtils.prepareOutputFile(
        "IModelTransformer",
        "target.bim"
      );
    const sourceIModelDb: SnapshotDb = SnapshotDb.createEmpty(
      sourceIModelFile,
      {
        rootSubject: { name: "rootSource" },
        createClassViews: true,
      }
    );
    const targetIModelDb: SnapshotDb = SnapshotDb.createEmpty(
      targetIModelFile,
      {
        rootSubject: { name: "rootTarget" },
        createClassViews: true,
      }
    );
    assert.exists(sourceIModelDb);
    assert.exists(targetIModelDb);
    const sourceSubjectId: Id64String = withEditTxn(
      sourceIModelDb,
      "insert test data",
      (txn) => Subject.insert(txn, IModel.rootSubjectId, "source")
    );
    const targetSubjectId: Id64String = withEditTxn(
      targetIModelDb,
      "insert test data",
      (txn) => Subject.insert(txn, IModel.rootSubjectId, "target")
    );
    const editTxn = new EditTxn(targetIModelDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer({
      source: sourceIModelDb,
      target: editTxn,
    });
    transformer.context.remapElement(sourceSubjectId, targetSubjectId);
    await transformer.process();
    transformer.dispose();
    const sourceIModelSubject: Subject =
      sourceIModelDb.elements.getElement<Subject>(sourceSubjectId);
    const targetIModelSubject: Subject =
      targetIModelDb.elements.getElement<Subject>(targetSubjectId);
    // ParentId of non root-subject == rootSubjectId
    expect(sourceIModelSubject.parent?.id).to.eq(IModel.rootSubjectId);
    expect(targetIModelSubject.parent?.id).to.eq(IModel.rootSubjectId);
    // rootSubjectId == scope on the code of non root-subject
    expect(sourceIModelSubject.code.scope).to.eq(IModel.rootSubjectId);
    expect(targetIModelSubject.code.scope).to.eq(IModel.rootSubjectId);
    // Remapping a non root-subject to a non root-subject keeps its parent and code as expected
    expect(sourceIModelSubject.parent).to.deep.eq(targetIModelSubject.parent);
    expect(sourceIModelSubject.code).to.deep.eq(targetIModelSubject.code);
    sourceIModelDb.close();
    targetIModelDb.close();
  });

  it("remap root subject to non-root subject", async () => {
    const sourceIModelFile: string =
      IModelTransformerTestUtils.prepareOutputFile(
        "IModelTransformer",
        "source.bim"
      );
    const targetIModelFile: string =
      IModelTransformerTestUtils.prepareOutputFile(
        "IModelTransformer",
        "target.bim"
      );
    const sourceIModelDb: SnapshotDb = SnapshotDb.createEmpty(
      sourceIModelFile,
      {
        rootSubject: { name: "rootSource" },
        createClassViews: true,
      }
    );
    const targetIModelDb: SnapshotDb = SnapshotDb.createEmpty(
      targetIModelFile,
      {
        rootSubject: { name: "rootTarget" },
        createClassViews: true,
      }
    );
    assert.exists(sourceIModelDb);
    assert.exists(targetIModelDb);
    const targetSubjectId: Id64String = withEditTxn(
      targetIModelDb,
      "insert test data",
      (txn) => Subject.insert(txn, IModel.rootSubjectId, "target")
    );
    const editTxn = new EditTxn(targetIModelDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer(
      { source: sourceIModelDb, target: editTxn },
      { danglingReferencesBehavior: "ignore" }
    );
    transformer.context.remapElement(IModel.rootSubjectId, targetSubjectId);
    await transformer.process();
    transformer.dispose();
    const targetIModelSubject: Subject =
      targetIModelDb.elements.getElement<Subject>(targetSubjectId);
    expect(targetIModelSubject.parent?.id).eq(IModel.rootSubjectId);
    expect(targetIModelSubject.code.scope).eq(IModel.rootSubjectId);
    sourceIModelDb.close();
    targetIModelDb.close();
  });

  it("remap root subject to non-root subject with non-root parent", async () => {
    const sourceIModelFile: string =
      IModelTransformerTestUtils.prepareOutputFile(
        "IModelTransformer",
        "source.bim"
      );
    const targetIModelFile: string =
      IModelTransformerTestUtils.prepareOutputFile(
        "IModelTransformer",
        "target.bim"
      );
    const sourceIModelDb: SnapshotDb = SnapshotDb.createEmpty(
      sourceIModelFile,
      {
        rootSubject: { name: "rootSource" },
        createClassViews: true,
      }
    );
    const targetIModelDb: SnapshotDb = SnapshotDb.createEmpty(
      targetIModelFile,
      {
        rootSubject: { name: "rootTarget" },
        createClassViews: true,
      }
    );
    assert.exists(sourceIModelDb);
    assert.exists(targetIModelDb);
    const targetParentSubjectId: Id64String = withEditTxn(
      targetIModelDb,
      "insert test data",
      (txn) => Subject.insert(txn, IModel.rootSubjectId, "targetParent")
    );
    const targetChildSubjectId: Id64String = withEditTxn(
      targetIModelDb,
      "insert test data",
      (txn) => Subject.insert(txn, targetParentSubjectId, "targetChild")
    );
    const editTxn = new EditTxn(targetIModelDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer(
      { source: sourceIModelDb, target: editTxn },
      { danglingReferencesBehavior: "ignore" }
    );
    transformer.context.remapElement(
      IModel.rootSubjectId,
      targetChildSubjectId
    );
    await transformer.process();
    transformer.dispose();
    const targetChildIModelSubject: Subject =
      targetIModelDb.elements.getElement<Subject>(targetChildSubjectId);
    // child's parent should still be its original parent after remapping
    expect(targetChildIModelSubject.parent?.id).eq(targetParentSubjectId);
    // child's code scope should still be its parent after remapping
    expect(targetChildIModelSubject.code.scope).eq(targetParentSubjectId);
    sourceIModelDb.close();
    targetIModelDb.close();
  });

  it.skip("should log unresolved references", async () => {
    const iModelShared: SnapshotDb =
      IModelTransformerTestUtils.createSharedIModel(outputDir, ["A", "B"]);
    const iModelA: SnapshotDb = IModelTransformerTestUtils.createTeamIModel(
      outputDir,
      "A",
      Point3d.create(0, 0, 0),
      ColorDef.green
    );
    IModelTransformerTestUtils.assertTeamIModelContents(iModelA, "A");
    const iModelExporterA = new IModelExporter(iModelA);

    // Exclude element
    const excludedId = iModelA.elements.queryElementIdByCode(
      Subject.createCode(iModelA, IModel.rootSubjectId, "Context")
    );
    assert.isDefined(excludedId);
    iModelExporterA.excludeElement(excludedId);

    const subjectId: Id64String = IModelTransformerTestUtils.querySubjectId(
      iModelShared,
      "A"
    );
    const transformerA2SEditTxn = new EditTxn(
      iModelShared,
      "IModelTransformer"
    );
    transformerA2SEditTxn.start();
    const transformerA2S = new IModelTransformer(
      { source: iModelExporterA, target: transformerA2SEditTxn },
      { targetScopeElementId: subjectId, danglingReferencesBehavior: "ignore" }
    );
    transformerA2S.context.remapElement(IModel.rootSubjectId, subjectId);

    // Configure logger to capture warning message about unresolved references
    const messageStart = "The following elements were never fully resolved:\n";
    const messageEnd =
      "\nThis indicates that either some references were excluded from the transformation\nor the source has dangling references.";

    let unresolvedElementMessage: string | undefined;
    const logWarning = (
      _category: string,
      message: string,
      _metaData: LoggingMetaData
    ) => {
      if (message.startsWith(messageStart)) {
        unresolvedElementMessage = message;
      }
    };
    Logger.initialize(undefined, logWarning);
    Logger.setLevelDefault(LogLevel.Warning);

    // Act
    await transformerA2S.process();

    // Collect expected ids
    const result = iModelA.queryEntityIds({
      from: "BisCore.Element",
      where: "Model.Id = :rootId AND ECInstanceId NOT IN (:excludedId)",
      bindings: { rootId: IModel.rootSubjectId, excludedId },
    });
    const expectedIds = [...result].map((x) => `e${x}`);

    // Collect actual ids
    assert.isDefined(unresolvedElementMessage);
    const actualIds = unresolvedElementMessage
      .split(messageStart)[1]
      .split(messageEnd)[0]
      .split(",");

    // Assert
    assert.equal(actualIds.length, 5);
    assert.sameMembers(actualIds, expectedIds);

    transformerA2S.dispose();
    iModelA.close();
    iModelShared.close();
  });

  it("should detect conflicting provenance scopes", async () => {
    const sourceDb1 = IModelTransformerTestUtils.createTeamIModel(
      outputDir,
      "S1",
      Point3d.create(0, 0, 0),
      ColorDef.green
    );
    const sourceDb2 = IModelTransformerTestUtils.createTeamIModel(
      outputDir,
      "S2",
      Point3d.create(0, 10, 0),
      ColorDef.blue
    );
    assert.notEqual(sourceDb1.iModelId, sourceDb2.iModelId); // iModelId must be different to detect provenance scope conflicts

    const targetDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "ConflictingScopes.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbFile, {
      rootSubject: { name: "Conflicting Scopes Test" },
    });

    const transformerEditTxn = new EditTxn(targetDb, "IModelTransformer");
    transformerEditTxn.start();
    const transformer1 = new IModelTransformer({
      source: sourceDb1,
      target: transformerEditTxn,
    }); // did not set targetScopeElementId
    const transformer2 = new IModelTransformer({
      source: sourceDb2,
      target: transformerEditTxn,
    }); // did not set targetScopeElementId

    await transformer1.process(); // first one succeeds using IModel.rootSubjectId as the default targetScopeElementId

    try {
      await expectTransformerError(
        transformer2.process(),
        IModelTransformerError.ProvenanceScopeConflict,
        "Provenance scope conflict"
      );
    } finally {
      transformerEditTxn.end();
      transformer1.dispose();
      transformer2.dispose();
      sourceDb1.close();
      sourceDb2.close();
      targetDb.close();
    }
  });

  it("IModelElementCloneContext remap tests", async () => {
    const iModelDb: SnapshotDb = IModelTransformerTestUtils.createTeamIModel(
      outputDir,
      "Test",
      Point3d.create(0, 0, 0),
      ColorDef.green
    );
    const cloneContext = new IModelElementCloneContext(iModelDb);
    const sourceId: Id64String = Id64.fromLocalAndBriefcaseIds(1, 1);
    const targetId: Id64String = Id64.fromLocalAndBriefcaseIds(1, 2);
    cloneContext.remapElement(sourceId, targetId);
    assert.equal(targetId, cloneContext.findTargetElementId(sourceId));
    assert.equal(Id64.invalid, cloneContext.findTargetElementId(targetId));
    assert.equal(Id64.invalid, cloneContext.findTargetCodeSpecId(targetId));
    assert.throws(() =>
      cloneContext.remapCodeSpec("SourceNotFound", "TargetNotFound")
    );
    cloneContext[Symbol.dispose]();
    iModelDb.close();
  });

  it("should clone across schema versions", async () => {
    // NOTE: schema differences between 01.00.00 and 01.00.01 were crafted to reproduce a cloning bug. The goal of this test is to prevent regressions.
    const cloneTestSchema100 = TestUtils.IModelTestUtils.resolveAssetFile(
      "CloneTest.01.00.00.ecschema.xml"
    );
    const cloneTestSchema101 = TestUtils.IModelTestUtils.resolveAssetFile(
      "CloneTest.01.00.01.ecschema.xml"
    );

    const seedDb = SnapshotDb.openFile(
      TestUtils.IModelTestUtils.resolveAssetFile("CompatibilityTestSeed.bim")
    );
    const sourceDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "CloneWithSchemaChanges-Source.bim"
    );
    const sourceDb = SnapshotDb.createFrom(seedDb, sourceDbFile);
    await sourceDb.importSchemas([cloneTestSchema100]);
    const sourceElementProps = {
      classFullName: "CloneTest:PhysicalType",
      model: IModel.dictionaryId,
      code: PhysicalType.createCode(sourceDb, IModel.dictionaryId, "Type1"),
      string1: "a",
      string2: "b",
    };
    const sourceElementId = withEditTxn(sourceDb, "insertElement", (txn) =>
      txn.insertElement(sourceElementProps)
    );
    const sourceElement = sourceDb.elements.getElement(sourceElementId);
    assert.equal(sourceElement.asAny.string1, "a");
    assert.equal(sourceElement.asAny.string2, "b");

    const targetDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "CloneWithSchemaChanges-Target.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbFile, {
      rootSubject: { name: "CloneWithSchemaChanges-Target" },
    });
    await targetDb.importSchemas([cloneTestSchema101]);

    const editTxn = new EditTxn(targetDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer({
      source: sourceDb,
      target: editTxn,
    });
    await expectTransformerError(
      transformer.processElement(IModel.rootSubjectId),
      IModelTransformerError.RootSubjectNotProcessable,
      "The root Subject should not be directly imported"
    );
    await transformer.processElement(sourceElementId);
    editTxn.saveChanges();

    const targetElementId =
      transformer.context.findTargetElementId(sourceElementId);
    const targetElement = targetDb.elements.getElement(targetElementId);
    assert.equal(targetElement.asAny.string1, "a");
    assert.equal(targetElement.asAny.string2, "b");

    seedDb.close();
    sourceDb.close();
    targetDb.close();
  });

  it("processElement exports the owner's aspects", async () => {
    const sourceDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "ProcessElementAspects-Source.bim"
    );
    const targetDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "ProcessElementAspects-Target.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: { name: "ProcessElementAspectsSource" },
    });
    const targetDb = SnapshotDb.createEmpty(targetDbFile, {
      rootSubject: { name: "ProcessElementAspectsTarget" },
    });
    const sourceElementId = withEditTxn(
      sourceDb,
      "insert source aspect",
      (txn) => {
        const elementId = Subject.insert(
          txn,
          IModel.rootSubjectId,
          "AspectOwner"
        );
        txn.insertAspect({
          classFullName: ExternalSourceAspect.classFullName,
          element: new ElementOwnsExternalSourceAspects(elementId),
          scope: { id: IModel.rootSubjectId },
          identifier: "processElement",
          kind: ExternalSourceAspect.Kind.Element,
        } as ExternalSourceAspectProps);
        return elementId;
      }
    );
    const editTxn = createStartedEditTxn(targetDb);
    try {
      const transformer = new IModelTransformer(
        { source: sourceDb, target: editTxn },
        { includeSourceProvenance: true, enableProvenance: false }
      );
      await transformer.processElement(sourceElementId);
      const targetElementId =
        transformer.context.findTargetElementId(sourceElementId);
      expect(
        targetDb.elements.getAspects(
          targetElementId,
          ExternalSourceAspect.classFullName
        )
      ).to.have.lengthOf(1);
      expect(
        (
          targetDb.elements.getAspects(
            targetElementId,
            ExternalSourceAspect.classFullName
          )[0] as ExternalSourceAspect
        ).identifier
      ).to.equal("processElement");
      transformer.dispose();
    } finally {
      editTxn.end("abandon");
      sourceDb.close();
      targetDb.close();
    }
  });

  it("all subset entry points use scoped ElementAspect processing", async () => {
    const sourceDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "ScopedAspectEntryPoints-Source.bim"
    );
    const targetDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "ScopedAspectEntryPoints-Target.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: { name: "ScopedAspectEntryPointsSource" },
    });
    const targetDb = SnapshotDb.createEmpty(targetDbFile, {
      rootSubject: { name: "ScopedAspectEntryPointsTarget" },
    });
    const sourceElementId = withEditTxn(
      sourceDb,
      "insert subset entry point element",
      (txn) => Subject.insert(txn, IModel.rootSubjectId, "SubsetElement")
    );
    const exporter = new IModelExporter(sourceDb);
    const editTxn = createStartedEditTxn(targetDb);
    const coordinator = exporter.elementAspectExportCoordinator;
    const beginScope = vi.spyOn(coordinator, "begin");
    const endScope = vi.spyOn(coordinator, "end");
    vi.spyOn(exporter, "exportElement").mockResolvedValue(undefined);
    vi.spyOn(exporter, "exportChildElements").mockResolvedValue(undefined);
    vi.spyOn(exporter, "exportModel").mockResolvedValue(undefined);
    vi.spyOn(exporter, "exportModelContents").mockResolvedValue(undefined);
    try {
      const transformer = new IModelTransformer({
        source: exporter,
        target: editTxn,
      });
      await transformer.processElement(sourceElementId);
      await transformer.processChildElements(sourceElementId);
      await transformer.processModel(IModel.repositoryModelId);
      await transformer.processModelContents(
        IModel.repositoryModelId,
        IModel.repositoryModelId
      );
      expect(beginScope.mock.calls.length).to.equal(4);
      expect(endScope.mock.calls.length).to.equal(4);
      transformer.dispose();
    } finally {
      editTxn.end("abandon");
      sourceDb.close();
      targetDb.close();
    }
  });

  it("aborts a scoped aspect pass when subset element export fails", async () => {
    const sourceDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "ScopedAspectFailure-Source.bim"
    );
    const targetDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "ScopedAspectFailure-Target.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: { name: "ScopedAspectFailureSource" },
    });
    const targetDb = SnapshotDb.createEmpty(targetDbFile, {
      rootSubject: { name: "ScopedAspectFailureTarget" },
    });
    const sourceElementId = withEditTxn(
      sourceDb,
      "insert failing subset element",
      (txn) => Subject.insert(txn, IModel.rootSubjectId, "Failure")
    );
    const exporter = new IModelExporter(sourceDb);
    const failure = new Error("subset export failed");
    vi.spyOn(exporter, "exportElement").mockRejectedValue(failure);
    const editTxn = createStartedEditTxn(targetDb);
    try {
      const transformer = new IModelTransformer({
        source: exporter,
        target: editTxn,
      });
      await expect(transformer.processElement(sourceElementId)).rejects.toBe(
        failure
      );
      expect(exporter.elementAspectExportCoordinator.isActive).to.be.false;
      transformer.dispose();
    } finally {
      editTxn.end("abandon");
      sourceDb.close();
      targetDb.close();
    }
  });

  it("imports required references before transforming the element that uses them", async () => {
    const sourceDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "RequiredReferenceOrder-Source.bim"
    );
    const targetDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "RequiredReferenceOrder-Target.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: { name: "RequiredReferenceOrderSource" },
    });
    const targetDb = SnapshotDb.createEmpty(targetDbFile, {
      rootSubject: { name: "RequiredReferenceOrderTarget" },
    });
    // Elements in a model are exported in ECInstanceId order, so a view that is retargeted to
    // selectors and a display style inserted after it is reached before the elements it requires.
    const { viewId, requiredIds } = withEditTxn(
      sourceDb,
      "insert a view whose required references are inserted after it",
      (txn) => {
        const definitionModelId = DefinitionModel.insert(
          txn,
          IModel.rootSubjectId,
          "Definitions"
        );
        const physicalModelId = PhysicalModel.insert(
          txn,
          IModel.rootSubjectId,
          "PhysicalModel"
        );
        const categoryId = SpatialCategory.insert(
          txn,
          definitionModelId,
          "Category",
          {}
        );
        const insertViewReferences = (suffix: string) => ({
          modelSelectorId: ModelSelector.insert(
            txn,
            definitionModelId,
            `Models${suffix}`,
            [physicalModelId]
          ),
          categorySelectorId: CategorySelector.insert(
            txn,
            definitionModelId,
            `Categories${suffix}`,
            [categoryId]
          ),
          displayStyleId: DisplayStyle3d.insert(
            txn,
            definitionModelId,
            `Style${suffix}`
          ),
        });
        const placeholders = insertViewReferences("Placeholder");
        const view = OrthographicViewDefinition.insert(
          txn,
          definitionModelId,
          "EarlyView",
          placeholders.modelSelectorId,
          placeholders.categorySelectorId,
          placeholders.displayStyleId,
          new Range3d(0, 0, 0, 1, 1, 1)
        );
        const late = insertViewReferences("Late");
        txn.updateElement({
          ...sourceDb.elements.getElementProps(view),
          modelSelectorId: late.modelSelectorId,
          categorySelectorId: late.categorySelectorId,
          displayStyleId: late.displayStyleId,
        });
        return { viewId: view, requiredIds: late };
      }
    );

    type Event = [kind: "export" | "transform", id: Id64String];
    class RecordingTransformer extends IModelTransformer {
      public events: Event[] = [];
      public override async onExportElement(sourceElement: Element) {
        this.events.push(["export", sourceElement.id]);
        return super.onExportElement(sourceElement);
      }
      public override async onTransformElement(sourceElement: Element) {
        this.events.push(["transform", sourceElement.id]);
        return super.onTransformElement(sourceElement);
      }
    }

    const editTxn = createStartedEditTxn(targetDb);
    try {
      const transformer = new RecordingTransformer({
        source: sourceDb,
        target: editTxn,
      });
      await transformer.process();

      const indexOf = (event: Event) =>
        transformer.events.findIndex(
          ([kind, id]) => kind === event[0] && id === event[1]
        );
      const exportView = indexOf(["export", viewId]);
      const transformView = indexOf(["transform", viewId]);
      expect(exportView).to.be.greaterThanOrEqual(0);
      expect(transformView).to.be.greaterThan(exportView);
      // the view is exported exactly once by the traversal
      expect(
        transformer.events.filter(
          ([kind, id]) => kind === "export" && id === viewId
        )
      ).to.have.lengthOf(1);

      for (const [name, requiredId] of Object.entries(requiredIds)) {
        const exportRequired = indexOf(["export", requiredId]);
        const transformRequired = indexOf(["transform", requiredId]);
        // the traversal reaches the view first, so each required reference is exported
        // and transformed inside the view's onExportElement, before the view is transformed
        expect(exportRequired, `${name} export`).to.be.greaterThan(exportView);
        expect(transformRequired, `${name} transform`).to.be.greaterThan(
          exportRequired
        );
        expect(transformRequired, `${name} transform`).to.be.lessThan(
          transformView
        );
      }

      const targetView =
        targetDb.elements.getElement<OrthographicViewDefinition>(
          transformer.context.findTargetElementId(viewId)
        );
      const expectTargetRef = (sourceId: Id64String, targetRef: Id64String) => {
        const targetId = transformer.context.findTargetElementId(sourceId);
        expect(Id64.isValid(targetId)).to.be.true;
        expect(targetRef).to.equal(targetId);
      };
      expectTargetRef(requiredIds.modelSelectorId, targetView.modelSelectorId);
      expectTargetRef(
        requiredIds.categorySelectorId,
        targetView.categorySelectorId
      );
      expectTargetRef(requiredIds.displayStyleId, targetView.displayStyleId);
      transformer.dispose();
    } finally {
      editTxn.end("abandon");
      sourceDb.close();
      targetDb.close();
    }
  });

  it("processSubject does not export aspects for unrelated mapped elements", async () => {
    const sourceDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "ProcessSubjectAspects-Source.bim"
    );
    const targetDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "ProcessSubjectAspects-Target.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: { name: "ProcessSubjectAspectsSource" },
    });
    const targetDb = SnapshotDb.createEmpty(targetDbFile, {
      rootSubject: { name: "ProcessSubjectAspectsTarget" },
    });
    const ids = withEditTxn(
      sourceDb,
      "insert source subjects and aspect",
      (txn) => {
        const selected = Subject.insert(txn, IModel.rootSubjectId, "Selected");
        const unrelated = Subject.insert(
          txn,
          IModel.rootSubjectId,
          "Unrelated"
        );
        const sourceScope = Subject.insert(
          txn,
          IModel.rootSubjectId,
          "SourceScope"
        );
        txn.insertAspect({
          classFullName: ExternalSourceAspect.classFullName,
          element: new ElementOwnsExternalSourceAspects(unrelated),
          scope: { id: sourceScope },
          identifier: "source-unrelated",
          kind: ExternalSourceAspect.Kind.Element,
        } as ExternalSourceAspectProps);
        return { selected, unrelated, sourceScope };
      }
    );
    const targetIds = withEditTxn(
      targetDb,
      "insert target subjects and aspect",
      (txn) => {
        const selected = Subject.insert(
          txn,
          IModel.rootSubjectId,
          "TargetSelected"
        );
        const unrelated = Subject.insert(
          txn,
          IModel.rootSubjectId,
          "TargetUnrelated"
        );
        const targetScope = Subject.insert(
          txn,
          IModel.rootSubjectId,
          "TargetScope"
        );
        txn.insertAspect({
          classFullName: ExternalSourceAspect.classFullName,
          element: new ElementOwnsExternalSourceAspects(unrelated),
          scope: { id: targetScope },
          identifier: "target-unrelated",
          kind: ExternalSourceAspect.Kind.Element,
        } as ExternalSourceAspectProps);
        return { selected, unrelated, targetScope };
      }
    );
    const editTxn = createStartedEditTxn(targetDb);
    try {
      const transformer = new IModelTransformer(
        { source: sourceDb, target: editTxn },
        { includeSourceProvenance: true, enableProvenance: false }
      );
      transformer.context.remapElement(ids.selected, targetIds.selected);
      transformer.context.remapElement(ids.unrelated, targetIds.unrelated);
      transformer.context.remapElement(ids.sourceScope, targetIds.targetScope);
      await transformer.processSubject(ids.selected, targetIds.selected);
      expect(
        (
          targetDb.elements.getAspects(
            targetIds.unrelated,
            ExternalSourceAspect.classFullName
          )[0] as ExternalSourceAspect
        ).identifier
      ).to.equal("target-unrelated");
      transformer.dispose();
    } finally {
      editTxn.end("abandon");
      sourceDb.close();
      targetDb.close();
    }
  });

  it("does not clean target aspects for filtered changed owners", async () => {
    const sourceDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "FilteredAspectCleanup-Source.bim"
    );
    const targetDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "FilteredAspectCleanup-Target.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: { name: "FilteredAspectCleanupSource" },
    });
    const targetDb = SnapshotDb.createEmpty(targetDbFile, {
      rootSubject: { name: "FilteredAspectCleanupTarget" },
    });
    const sourceElementId = withEditTxn(
      sourceDb,
      "insert filtered source element",
      (txn) => Subject.insert(txn, IModel.rootSubjectId, "Filtered")
    );
    const targetIds = withEditTxn(
      targetDb,
      "insert filtered target aspect",
      (txn) => {
        const targetElementId = Subject.insert(
          txn,
          IModel.rootSubjectId,
          "FilteredTarget"
        );
        const targetScopeId = Subject.insert(
          txn,
          IModel.rootSubjectId,
          "TargetScope"
        );
        const aspectId = txn.insertAspect({
          classFullName: ExternalSourceAspect.classFullName,
          element: new ElementOwnsExternalSourceAspects(targetElementId),
          scope: { id: targetScopeId },
          identifier: "preserve-filtered",
          kind: ExternalSourceAspect.Kind.Element,
        } as ExternalSourceAspectProps);
        return { targetElementId, targetScopeId, aspectId };
      }
    );
    class FilteringTransformer extends IModelTransformer {
      public override async shouldExportElement(element: Element) {
        return element.id !== sourceElementId;
      }
    }
    const exporter = new IModelExporter(sourceDb);
    const editTxn = createStartedEditTxn(targetDb);
    try {
      const transformer = new FilteringTransformer(
        { source: exporter, target: editTxn },
        { includeSourceProvenance: true, enableProvenance: false }
      );
      transformer.context.remapElement(
        sourceElementId,
        targetIds.targetElementId
      );
      const acceptedOwnerIds = await exporter[
        "filterOwnerElementIdsForAspectExport"
      ](new Set([sourceElementId]));
      await transformer["prepareElementAspects"](new Set(), acceptedOwnerIds);
      expect(targetDb.elements.getAspect(targetIds.aspectId).id).to.equal(
        targetIds.aspectId
      );
      transformer.dispose();
    } finally {
      editTxn.end("abandon");
      sourceDb.close();
      targetDb.close();
    }
  });

  it("rebuilds the accepted aspect set after rejecting an aspect", async () => {
    const sourceDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "RejectedAspectCleanup-Source.bim"
    );
    const targetDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "RejectedAspectCleanup-Target.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: { name: "RejectedAspectCleanupSource" },
    });
    const targetDb = SnapshotDb.createEmpty(targetDbFile, {
      rootSubject: { name: "RejectedAspectCleanupTarget" },
    });
    const sourceIds = withEditTxn(
      sourceDb,
      "insert rejected source aspect",
      (txn) => {
        const elementId = Subject.insert(
          txn,
          IModel.rootSubjectId,
          "AspectOwner"
        );
        const scopeId = Subject.insert(
          txn,
          IModel.rootSubjectId,
          "SourceScope"
        );
        const aspectId = txn.insertAspect({
          classFullName: ExternalSourceAspect.classFullName,
          element: new ElementOwnsExternalSourceAspects(elementId),
          scope: { id: scopeId },
          identifier: "rejected",
          kind: ExternalSourceAspect.Kind.Element,
        } as ExternalSourceAspectProps);
        return { elementId, scopeId, aspectId };
      }
    );
    const targetIds = withEditTxn(
      targetDb,
      "insert replaceable target aspect",
      (txn) => {
        const elementId = Subject.insert(
          txn,
          IModel.rootSubjectId,
          "AspectOwner"
        );
        const scopeId = Subject.insert(
          txn,
          IModel.rootSubjectId,
          "TargetScope"
        );
        const aspectId = txn.insertAspect({
          classFullName: ExternalSourceAspect.classFullName,
          element: new ElementOwnsExternalSourceAspects(elementId),
          scope: { id: scopeId },
          identifier: "target",
          kind: ExternalSourceAspect.Kind.Element,
        } as ExternalSourceAspectProps);
        return { elementId, scopeId, aspectId };
      }
    );
    const exporter = new IModelExporter(sourceDb);
    const changes = new ChangedInstanceIds(sourceDb);
    changes.element.updateIds.add(sourceIds.elementId);
    changes.model.updateIds.add(IModel.repositoryModelId);
    changes.addCustomAspectChange(
      "Deleted",
      sourceIds.aspectId,
      sourceIds.elementId
    );
    exporter["_sourceDbChanges"] = changes;
    class RejectingAspectTransformer extends IModelTransformer {
      public override async shouldExportElementAspect(
        _aspect: ElementAspect
      ): Promise<boolean> {
        return false;
      }
    }
    const editTxn = createStartedEditTxn(targetDb);
    try {
      const transformer = new RejectingAspectTransformer(
        { source: exporter, target: editTxn },
        { includeSourceProvenance: true, enableProvenance: false }
      );
      transformer.context.remapElement(
        sourceIds.elementId,
        targetIds.elementId
      );
      transformer.context.remapElement(sourceIds.scopeId, targetIds.scopeId);
      await transformer.initialize();
      await exporter.exportAll();
      expect(
        targetDb.elements.getAspects(
          targetIds.elementId,
          ExternalSourceAspect.classFullName
        )
      ).to.have.lengthOf(0);
      transformer.dispose();
    } finally {
      editTxn.end("abandon");
      sourceDb.close();
      targetDb.close();
    }
  });

  describe("provenance of other target scopes with includeSourceProvenance", () => {
    const createDbs = (name: string) => ({
      sourceDb: SnapshotDb.createEmpty(
        IModelTransformerTestUtils.prepareOutputFile(
          "IModelTransformer",
          `${name}-Source.bim`
        ),
        { rootSubject: { name: `${name}Source` } }
      ),
      targetDb: SnapshotDb.createEmpty(
        IModelTransformerTestUtils.prepareOutputFile(
          "IModelTransformer",
          `${name}-Target.bim`
        ),
        { rootSubject: { name: `${name}Target` } }
      ),
    });

    const transform = async (
      sourceDb: IModelDb,
      targetDb: IModelDb,
      targetScopeElementId: Id64String
    ) => {
      const editTxn = createStartedEditTxn(targetDb);
      const transformer = new IModelTransformer(
        { source: sourceDb, target: editTxn },
        { includeSourceProvenance: true, targetScopeElementId }
      );
      try {
        await transformer.process();
        editTxn.end("save");
      } finally {
        if (editTxn.isActive) editTxn.end("abandon");
        transformer.dispose();
      }
    };

    const subjectId = (db: IModelDb, name: string): Id64String => {
      const id = db.elements.queryElementIdByCode(
        Subject.createCode(db, IModel.rootSubjectId, name)
      );
      expect(id).toBeDefined();
      return id!;
    };

    const externalSourceAspects = (db: IModelDb, ownerId: Id64String) =>
      db.elements.getAspects(
        ownerId,
        ExternalSourceAspect.classFullName
      ) as ExternalSourceAspect[];

    const insertSubjectWithoutFederationGuid = (
      txn: EditTxn,
      db: IModelDb,
      name: string
    ) => {
      const id = Subject.insert(txn, IModel.rootSubjectId, name);
      txn.updateElement({
        ...db.elements.getElementProps(id),
        federationGuid: Guid.empty,
      });
      return id;
    };

    const insertScopeAspect = (txn: EditTxn, scopeElementId: Id64String) =>
      txn.insertAspect({
        classFullName: ExternalSourceAspect.classFullName,
        element: new ElementOwnsExternalSourceAspects(scopeElementId),
        scope: { id: IModel.rootSubjectId },
        identifier: Guid.createValue(),
        kind: ExternalSourceAspect.Kind.Scope,
      } as ExternalSourceAspectProps);

    const insertElementAspect = (
      txn: EditTxn,
      ownerId: Id64String,
      scopeId: Id64String,
      identifier: string
    ) =>
      txn.insertAspect({
        classFullName: ExternalSourceAspect.classFullName,
        element: new ElementOwnsExternalSourceAspects(ownerId),
        scope: { id: scopeId },
        identifier,
        kind: ExternalSourceAspect.Kind.Element,
      } as ExternalSourceAspectProps);

    const deleteSourceAspects = (
      sourceDb: IModelDb,
      ownerId: Id64String,
      identifier: string
    ) =>
      withEditTxn(sourceDb, "delete cloned provenance", (txn) => {
        for (const aspect of externalSourceAspects(sourceDb, ownerId))
          if (aspect.identifier === identifier) txn.deleteAspect(aspect.id);
      });

    it("keeps Element and Relationship provenance of other target scopes on a shared target element", async () => {
      const { sourceDb, targetDb } = createDbs("OtherScopeProvenance");
      try {
        // Without a FederationGuid, the owner and its relationship are tracked by
        // ExternalSourceAspects scoped to each target scope that imports them, and
        // the owner is matched by Code, so both scopes share one target element.
        withEditTxn(sourceDb, "insert owner and member", (txn) => {
          const ownerId = insertSubjectWithoutFederationGuid(
            txn,
            sourceDb,
            "Owner"
          );
          const memberId = Subject.insert(txn, IModel.rootSubjectId, "Member");
          txn.insertRelationship({
            classFullName: "BisCore:ElementGroupsMembers",
            sourceId: ownerId,
            targetId: memberId,
            memberPriority: 0,
          } as RelationshipProps);
        });
        const [scope1, scope2] = withEditTxn(
          targetDb,
          "insert target scopes",
          (txn) => [
            Subject.insert(txn, IModel.rootSubjectId, "Scope1"),
            Subject.insert(txn, IModel.rootSubjectId, "Scope2"),
          ]
        );
        const expectProvenanceOfBothScopes = () => {
          const aspects = externalSourceAspects(
            targetDb,
            subjectId(targetDb, "Owner")
          );
          for (const kind of [
            ExternalSourceAspect.Kind.Element,
            ExternalSourceAspect.Kind.Relationship,
          ]) {
            expect(
              aspects
                .filter((a) => a.kind === kind)
                .map((a) => a.scope?.id)
                .sort()
            ).toEqual([scope1, scope2].sort());
          }
        };

        await transform(sourceDb, targetDb, scope1);
        await transform(sourceDb, targetDb, scope2);
        expectProvenanceOfBothScopes();

        await transform(sourceDb, targetDb, scope1);
        expectProvenanceOfBothScopes();
      } finally {
        sourceDb.close();
        targetDb.close();
      }
    });

    it.each(["with", "without"])(
      "lets provenance cloned from a source scope %s a FederationGuid follow the source",
      async (federationGuid) => {
        const { sourceDb, targetDb } = createDbs(
          `ClonedScopeProvenance-${federationGuid}`
        );
        try {
          // The source was itself the target of a transformation scoped to Upstream,
          // so its owner carries Element provenance of that scope.
          const ownerId = withEditTxn(
            sourceDb,
            "insert upstream provenance",
            (txn) => {
              const upstreamId =
                federationGuid === "with"
                  ? Subject.insert(txn, IModel.rootSubjectId, "Upstream")
                  : insertSubjectWithoutFederationGuid(
                      txn,
                      sourceDb,
                      "Upstream"
                    );
              insertScopeAspect(txn, upstreamId);
              const id = Subject.insert(txn, IModel.rootSubjectId, "Owner");
              insertElementAspect(txn, id, upstreamId, "0x123");
              return id;
            }
          );
          const scopeId = withEditTxn(targetDb, "insert target scope", (txn) =>
            Subject.insert(txn, IModel.rootSubjectId, "Scope")
          );
          const clonedProvenance = () =>
            externalSourceAspects(
              targetDb,
              subjectId(targetDb, "Owner")
            ).filter((a) => a.identifier === "0x123");

          await transform(sourceDb, targetDb, scopeId);
          expect(clonedProvenance().map((a) => a.scope?.id)).toEqual([
            subjectId(targetDb, "Upstream"),
          ]);

          // The target copy of Upstream now owns a Scope ExternalSourceAspect,
          // but its provenance still follows the source.
          await transform(sourceDb, targetDb, scopeId);
          expect(clonedProvenance()).toHaveLength(1);

          deleteSourceAspects(sourceDb, ownerId, "0x123");
          await transform(sourceDb, targetDb, scopeId);
          expect(clonedProvenance()).toHaveLength(0);
        } finally {
          sourceDb.close();
          targetDb.close();
        }
      }
    );

    it("lets provenance cloned from the source root follow the source when the target root is a scope", async () => {
      const { sourceDb, targetDb } = createDbs("ClonedRootScopeProvenance");
      try {
        const ownerId = withEditTxn(
          sourceDb,
          "insert root provenance",
          (txn) => {
            const id = Subject.insert(txn, IModel.rootSubjectId, "Owner");
            insertElementAspect(txn, id, IModel.rootSubjectId, "0x456");
            return id;
          }
        );
        // Another transformation used the target root as its scope.
        const scopeId = withEditTxn(targetDb, "insert target scopes", (txn) => {
          insertScopeAspect(txn, IModel.rootSubjectId);
          return Subject.insert(txn, IModel.rootSubjectId, "Scope");
        });
        const clonedProvenance = () =>
          externalSourceAspects(targetDb, subjectId(targetDb, "Owner")).filter(
            (a) => a.identifier === "0x456"
          );

        await transform(sourceDb, targetDb, scopeId);
        expect(clonedProvenance().map((a) => a.scope?.id)).toEqual([
          IModel.rootSubjectId,
        ]);

        deleteSourceAspects(sourceDb, ownerId, "0x456");
        await transform(sourceDb, targetDb, scopeId);
        expect(clonedProvenance()).toHaveLength(0);
      } finally {
        sourceDb.close();
        targetDb.close();
      }
    });

    it("keeps one copy of provenance cloned into the current target scope and lets it follow the source", async () => {
      const { sourceDb, targetDb } = createDbs("ClonedCurrentScopeProvenance");
      try {
        // Source provenance scoped to the source root is cloned with the target root as its scope,
        // which is also the scope of this transformation.
        const ownerId = withEditTxn(
          sourceDb,
          "insert root provenance",
          (txn) => {
            const id = Subject.insert(txn, IModel.rootSubjectId, "Owner");
            insertElementAspect(txn, id, IModel.rootSubjectId, "0x789");
            return id;
          }
        );
        const clonedProvenance = () =>
          externalSourceAspects(targetDb, subjectId(targetDb, "Owner")).filter(
            (a) => a.identifier === "0x789"
          );

        await transform(sourceDb, targetDb, IModel.rootSubjectId);
        expect(clonedProvenance().map((a) => a.scope?.id)).toEqual([
          IModel.rootSubjectId,
        ]);
        const clonedAspectId = clonedProvenance()[0].id;

        await transform(sourceDb, targetDb, IModel.rootSubjectId);
        await transform(sourceDb, targetDb, IModel.rootSubjectId);
        expect(clonedProvenance().map((a) => a.id)).toEqual([clonedAspectId]);

        // Copies left by earlier versions are removed.
        withEditTxn(targetDb, "insert duplicate", (txn) =>
          insertElementAspect(
            txn,
            subjectId(targetDb, "Owner"),
            IModel.rootSubjectId,
            "0x789"
          )
        );
        await transform(sourceDb, targetDb, IModel.rootSubjectId);
        expect(clonedProvenance()).toHaveLength(1);

        deleteSourceAspects(sourceDb, ownerId, "0x789");
        await transform(sourceDb, targetDb, IModel.rootSubjectId);
        expect(clonedProvenance()).toHaveLength(0);
      } finally {
        sourceDb.close();
        targetDb.close();
      }
    });

    it("lets a Scope ExternalSourceAspect cloned onto the current target scope follow the source", async () => {
      const { sourceDb, targetDb } = createDbs("ClonedScopeAspectOnScope");
      try {
        // Shared was itself the target scope of an earlier transformation of the source.
        const sourceSharedId = withEditTxn(
          sourceDb,
          "insert scope provenance",
          (txn) => {
            const id = insertSubjectWithoutFederationGuid(
              txn,
              sourceDb,
              "Shared"
            );
            insertScopeAspect(txn, id);
            return id;
          }
        );
        // The target scope of this transformation is matched to the source Shared by Code.
        const sharedId = withEditTxn(targetDb, "insert scope", (txn) =>
          insertSubjectWithoutFederationGuid(txn, targetDb, "Shared")
        );
        const scopeAspects = () =>
          externalSourceAspects(targetDb, sharedId)
            .filter((a) => a.kind === ExternalSourceAspect.Kind.Scope)
            .map((a) => ({ id: a.id, identifier: a.identifier }))
            .sort((a, b) => a.id.localeCompare(b.id));

        await transform(sourceDb, targetDb, sharedId);
        const afterFirstRun = scopeAspects();
        expect(afterFirstRun.map((a) => a.identifier)).toContain(
          sourceDb.iModelId
        );
        expect(afterFirstRun).toHaveLength(2);

        await transform(sourceDb, targetDb, sharedId);
        await transform(sourceDb, targetDb, sharedId);
        expect(scopeAspects()).toEqual(afterFirstRun);

        withEditTxn(sourceDb, "delete scope provenance", (txn) => {
          for (const aspect of externalSourceAspects(sourceDb, sourceSharedId))
            txn.deleteAspect(aspect.id);
        });
        await transform(sourceDb, targetDb, sharedId);
        expect(scopeAspects()).toEqual(
          afterFirstRun.filter((a) => a.identifier === sourceDb.iModelId)
        );
      } finally {
        sourceDb.close();
        targetDb.close();
      }
    });

    it("keeps its own Element and Relationship provenance when the target root is the scope", async () => {
      const { sourceDb, targetDb } = createDbs("OwnRootScopeProvenance");
      try {
        withEditTxn(sourceDb, "insert owner and member", (txn) => {
          const ownerId = insertSubjectWithoutFederationGuid(
            txn,
            sourceDb,
            "Owner"
          );
          const memberId = Subject.insert(txn, IModel.rootSubjectId, "Member");
          txn.insertRelationship({
            classFullName: "BisCore:ElementGroupsMembers",
            sourceId: ownerId,
            targetId: memberId,
            memberPriority: 0,
          } as RelationshipProps);
        });
        const ownProvenance = () =>
          externalSourceAspects(targetDb, subjectId(targetDb, "Owner"))
            .map((a) => ({ id: a.id, kind: a.kind, scope: a.scope?.id }))
            .sort((a, b) => a.kind.localeCompare(b.kind));

        await transform(sourceDb, targetDb, IModel.rootSubjectId);
        const afterFirstRun = ownProvenance();
        expect(afterFirstRun.map((a) => [a.kind, a.scope])).toEqual([
          [ExternalSourceAspect.Kind.Element, IModel.rootSubjectId],
          [ExternalSourceAspect.Kind.Relationship, IModel.rootSubjectId],
        ]);

        await transform(sourceDb, targetDb, IModel.rootSubjectId);
        expect(ownProvenance()).toEqual(afterFirstRun);
      } finally {
        sourceDb.close();
        targetDb.close();
      }
    });
  });

  it("Should not visit elements or relationships", async () => {
    // class that asserts if it encounters an element or relationship
    class TestExporter extends IModelExportHandler {
      public iModelExporter: IModelExporter;
      public modelCount = 0;
      public constructor(iModelDb: IModelDb) {
        super();
        this.iModelExporter = new IModelExporter(iModelDb);
        this.iModelExporter.registerHandler(this);
      }
      public override async onExportModel(
        _model: Model,
        _isUpdate: boolean | undefined
      ): Promise<void> {
        ++this.modelCount;
      }
      public override async onExportElement(
        _element: Element,
        _isUpdate: boolean | undefined
      ): Promise<void> {
        assert.fail("Should not visit element when visitElements=false");
      }
      public override async onExportRelationships(
        _relationships: ReadonlyArray<ExportedRelationship>
      ): Promise<void> {
        assert.fail(
          "Should not visit relationship when visitRelationship=false"
        );
      }
    }
    const sourceFileName = TestUtils.IModelTestUtils.resolveAssetFile(
      "CompatibilityTestSeed.bim"
    );
    const sourceDb: SnapshotDb = SnapshotDb.openFile(sourceFileName);
    const exporter = new TestExporter(sourceDb);
    exporter.iModelExporter.visitElements = false;
    exporter.iModelExporter.visitRelationships = false;
    // call various methods to make sure the onExport* callbacks don't assert
    await exporter.iModelExporter.exportAll();
    await exporter.iModelExporter.exportElement(IModel.rootSubjectId);
    await exporter.iModelExporter.exportChildElements(IModel.rootSubjectId);
    await exporter.iModelExporter.exportModelContents(IModel.repositoryModelId);
    await exporter.iModelExporter.exportRelationships(
      ElementRefersToElements.classFullName
    );
    // make sure the exporter actually visited something
    assert.isAtLeast(exporter.modelCount, 4);
    sourceDb.close();
  });

  it("Should filter by ViewDefinition", async () => {
    const sourceDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "FilterByView-Source.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: { name: "FilterByView-Source" },
    });
    const categoryNames: string[] = ["C1", "C2", "C3", "C4", "C5"];
    categoryNames.forEach((categoryName) => {
      withEditTxn(sourceDb, "insert test data", (txn) => {
        const categoryId = SpatialCategory.insert(
          txn,
          IModel.dictionaryId,
          categoryName,
          {}
        );
        CategorySelector.insert(txn, IModel.dictionaryId, categoryName, [
          categoryId,
        ]);
      });
    });
    const modelNames: string[] = ["MA", "MB", "MC", "MD"];
    modelNames.forEach((modelName) => {
      withEditTxn(sourceDb, "insert test data", (txn) => {
        const modelId = PhysicalModel.insert(
          txn,
          IModel.rootSubjectId,
          modelName
        );
        ModelSelector.insert(txn, IModel.dictionaryId, modelName, [modelId]);
      });
    });
    const projectExtents = new Range3d();
    const displayStyleId = withEditTxn(sourceDb, "insert test data", (txn) =>
      DisplayStyle3d.insert(txn, IModel.dictionaryId, "DisplayStyle")
    );
    for (let x = 0; x < categoryNames.length; x++) {
      const categoryId = sourceDb.elements.queryElementIdByCode(
        SpatialCategory.createCode(
          sourceDb,
          IModel.dictionaryId,
          categoryNames[x]
        )
      )!;
      const categorySelectorId = sourceDb.elements.queryElementIdByCode(
        CategorySelector.createCode(
          sourceDb,
          IModel.dictionaryId,
          categoryNames[x]
        )
      )!;
      for (let y = 0; y < modelNames.length; y++) {
        const modelId = sourceDb.elements.queryElementIdByCode(
          PhysicalPartition.createCode(
            sourceDb,
            IModel.rootSubjectId,
            modelNames[y]
          )
        )!;
        const modelSelectorId = sourceDb.elements.queryElementIdByCode(
          ModelSelector.createCode(sourceDb, IModel.dictionaryId, modelNames[y])
        )!;
        const physicalObjectProps: PhysicalElementProps = {
          classFullName: PhysicalObject.classFullName,
          model: modelId,
          category: categoryId,
          code: Code.createEmpty(),
          userLabel: `${PhysicalObject.className}-${categoryNames[x]}-${modelNames[y]}`,
          geom: IModelTransformerTestUtils.createBox(
            Point3d.create(1, 1, 1),
            categoryId
          ),
          placement: {
            origin: Point3d.create(x * 2, y * 2, 0),
            angles: YawPitchRollAngles.createDegrees(0, 0, 0),
          },
        };
        const physicalObjectId = withEditTxn(sourceDb, "insertElement", (txn) =>
          txn.insertElement(physicalObjectProps)
        );
        const physicalObject = sourceDb.elements.getElement<PhysicalObject>(
          physicalObjectId,
          PhysicalObject
        );
        const viewExtents = physicalObject.placement.calculateRange();
        withEditTxn(sourceDb, "insert test data", (txn) =>
          OrthographicViewDefinition.insert(
            txn,
            IModel.dictionaryId,
            `View-${categoryNames[x]}-${modelNames[y]}`,
            modelSelectorId,
            categorySelectorId,
            displayStyleId,
            viewExtents,
            StandardViewIndex.Iso
          )
        );
        projectExtents.extendRange(viewExtents);
      }
    }
    let exportViewId!: Id64String;
    withEditTxn(sourceDb, "insert test data", (txn) => {
      txn.updateProjectExtents(projectExtents);
      const exportCategorySelectorId = CategorySelector.insert(
        txn,
        IModel.dictionaryId,
        "Export",
        [
          sourceDb.elements.queryElementIdByCode(
            SpatialCategory.createCode(
              sourceDb,
              IModel.dictionaryId,
              categoryNames[0]
            )
          )!,
          sourceDb.elements.queryElementIdByCode(
            SpatialCategory.createCode(
              sourceDb,
              IModel.dictionaryId,
              categoryNames[2]
            )
          )!,
          sourceDb.elements.queryElementIdByCode(
            SpatialCategory.createCode(
              sourceDb,
              IModel.dictionaryId,
              categoryNames[4]
            )
          )!,
        ]
      );
      const exportModelSelectorId = ModelSelector.insert(
        txn,
        IModel.dictionaryId,
        "Export",
        [
          sourceDb.elements.queryElementIdByCode(
            PhysicalPartition.createCode(
              sourceDb,
              IModel.rootSubjectId,
              modelNames[1]
            )
          )!,
          sourceDb.elements.queryElementIdByCode(
            PhysicalPartition.createCode(
              sourceDb,
              IModel.rootSubjectId,
              modelNames[3]
            )
          )!,
        ]
      );
      exportViewId = OrthographicViewDefinition.insert(
        txn,
        IModel.dictionaryId,
        "Export",
        exportModelSelectorId,
        exportCategorySelectorId,
        displayStyleId,
        projectExtents,
        StandardViewIndex.Iso
      );

      txn.updateProjectExtents(sourceDb.projectExtents);
    });

    const targetDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "FilterByView-Target.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbFile, {
      rootSubject: { name: "FilterByView-Target" },
    });

    const transformer = await FilterByViewTransformer.create(
      sourceDb,
      targetDb,
      exportViewId
    );
    await transformer.processSchemas();
    await transformer.process();
    transformer.dispose();
    transformer.editTxn.saveChanges("save changes");
    transformer.editTxn.end();
    targetDb.close();
    sourceDb.close();
  });

  it("handles definition element scoped by non-definitional element", async () => {
    const sourceDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "BadReferencesExampleSource.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbPath, {
      rootSubject: { name: "BadReferenceExampleSource" },
    });

    // create a document partition in our iModel's root
    const documentListModelId = DocumentListModel.insert(
      sourceDb,
      IModelDb.rootSubjectId,
      "DocumentList"
    );

    // add a drawing to the document partition's model
    // submodel our drawing with a DrawingModel
    // insert a definition element which is scoped by a non-definition element (the drawing)
    let drawingId!: Id64String;
    withEditTxn(sourceDb, "insert test data", (txn) => {
      drawingId = txn.insertElement({
        classFullName: Drawing.classFullName,
        model: documentListModelId,
        code: Drawing.createCode(sourceDb, documentListModelId, "Drawing"),
      });
      const model = sourceDb.models.createModel({
        classFullName: DrawingModel.classFullName,
        modeledElement: { id: drawingId },
      });
      txn.insertModel(model.toJSON());
      const myCodeSpecId = sourceDb.codeSpecs.insert(
        txn,
        CodeSpec.create(
          sourceDb,
          "MyCodeSpec",
          CodeScopeSpec.Type.RelatedElement
        )
      );

      txn.insertElement({
        classFullName: GenericPhysicalMaterial.classFullName,
        model: IModel.dictionaryId,
        code: new Code({
          spec: myCodeSpecId,
          scope: drawingId,
          value: "physical material",
        }),
      });
    });
    expect(Id64.isValidId64(drawingId)).to.be.true;

    const targetDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "BadReferenceExampleTarget.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbPath, {
      rootSubject: { name: sourceDb.rootSubject.name },
    });
    const editTxn = new EditTxn(targetDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer({
      source: sourceDb,
      target: editTxn,
    });

    await transformer.processSchemas();
    await transformer.process();

    // check if target imodel has the elements that source imodel had
    expect(targetDb.codeSpecs.hasName("MyCodeSpec")).to.be.true;
    const myCodeSpecIdTarget = targetDb.codeSpecs.getByName("MyCodeSpec").id;
    expect(myCodeSpecIdTarget).to.not.be.undefined;
    const drawingIdTarget = targetDb.elements.queryElementIdByCode(
      Drawing.createCode(targetDb, documentListModelId, "Drawing")
    ) as string;
    expect(Id64.isValidId64(drawingIdTarget)).to.be.true;
    const physicalMaterialIdTarget = targetDb.elements.queryElementIdByCode(
      new Code({
        spec: myCodeSpecIdTarget,
        scope: drawingIdTarget,
        value: "physical material",
      })
    );
    expect(physicalMaterialIdTarget).to.not.be.undefined;
    expect(Id64.isValidId64(physicalMaterialIdTarget as string)).to.be.true;

    sourceDb.close();
    targetDb.close();
  });

  it("handle backwards related-instance code in model", async () => {
    const sourceDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "BadReferencesExampleSource.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbPath, {
      rootSubject: { name: "BadReferenceExampleSource" },
    });

    // create a document partition in our iModel's root
    const documentListModelId = DocumentListModel.insert(
      sourceDb,
      IModelDb.rootSubjectId,
      "DocumentList"
    );

    // add a drawing to the document partition's model
    let drawingGraphic2Id!: Id64String;
    let _drawingGraphic1Id!: Id64String;
    withEditTxn(sourceDb, "insert test data", (txn) => {
      const drawing1Id = txn.insertElement({
        classFullName: Drawing.classFullName,
        model: documentListModelId,
        code: Drawing.createCode(sourceDb, documentListModelId, "Drawing1"),
      });
      const drawing2Id = txn.insertElement({
        classFullName: Drawing.classFullName,
        model: documentListModelId,
        code: Drawing.createCode(sourceDb, documentListModelId, "Drawing2"),
      });

      const drawingModel1 = sourceDb.models.createModel({
        classFullName: DrawingModel.classFullName,
        modeledElement: { id: drawing1Id },
      });
      const drawingModel1Id = txn.insertModel(drawingModel1.toJSON());

      const drawingModel2 = sourceDb.models.createModel({
        classFullName: DrawingModel.classFullName,
        modeledElement: { id: drawing2Id },
      });
      const drawingModel2Id = txn.insertModel(drawingModel2.toJSON());
      const modelCodeSpec = sourceDb.codeSpecs.insert(
        txn,
        CodeSpec.create(sourceDb, "ModelCodeSpec", CodeScopeSpec.Type.Model)
      );
      const relatedCodeSpecId = sourceDb.codeSpecs.insert(
        txn,
        CodeSpec.create(
          sourceDb,
          "RelatedCodeSpec",
          CodeScopeSpec.Type.RelatedElement
        )
      );
      const categoryId = DrawingCategory.insert(
        txn,
        IModel.dictionaryId,
        "DrawingCategory",
        {
          color: ColorDef.green.toJSON(),
        }
      );

      // we make drawingGraphic2 in drawingModel2 first
      drawingGraphic2Id = txn.insertElement({
        classFullName: DrawingGraphic.classFullName,
        model: drawingModel2Id,
        code: new Code({
          spec: modelCodeSpec,
          scope: drawingModel2Id,
          value: "drawing graphic 2",
        }),
        category: categoryId,
      } as GeometricElement2dProps);
      _drawingGraphic1Id = txn.insertElement({
        classFullName: DrawingGraphic.classFullName,
        model: drawingModel1Id,
        code: new Code({
          spec: relatedCodeSpecId,
          scope: drawingGraphic2Id,
          value: "drawing graphic 1",
        }),
        category: categoryId,
      } as GeometricElement2dProps);
    });

    const targetDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "BadReferenceExampleTarget.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbPath, {
      rootSubject: { name: sourceDb.rootSubject.name },
    });
    const editTxn = new EditTxn(targetDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer({
      source: sourceDb,
      target: editTxn,
    });

    await transformer.processSchemas();
    await transformer.process();

    // check if target imodel has the elements that source imodel had
    expect(targetDb.codeSpecs.hasName("ModelCodeSpec")).to.be.true;
    expect(targetDb.codeSpecs.hasName("RelatedCodeSpec")).to.be.true;
    const drawingIdTarget1 = targetDb.elements.queryElementIdByCode(
      Drawing.createCode(targetDb, documentListModelId, "Drawing1")
    );
    expect(drawingIdTarget1).to.not.be.undefined;
    expect(Id64.isValidId64(drawingIdTarget1 as string)).to.be.true;

    const drawingIdTarget2 = targetDb.elements.queryElementIdByCode(
      Drawing.createCode(targetDb, documentListModelId, "Drawing2")
    );
    expect(drawingIdTarget2).to.not.be.undefined;
    expect(Id64.isValidId64(drawingIdTarget2 as string)).to.be.true;

    const drawingGraphicIdTarget2Props =
      targetDb.elements.getElementProps(drawingGraphic2Id);
    expect(
      targetDb.elements.queryElementIdByCode(
        new Code(drawingGraphicIdTarget2Props.code)
      )
    ).to.not.be.undefined;
    expect(
      Id64.isValidId64(
        targetDb.elements.queryElementIdByCode(
          new Code(drawingGraphicIdTarget2Props.code)
        ) as string
      )
    ).to.be.true;

    const drawingGraphicIdTarget1Props =
      targetDb.elements.getElementProps(_drawingGraphic1Id);
    expect(
      targetDb.elements.queryElementIdByCode(
        new Code(drawingGraphicIdTarget1Props.code)
      )
    ).to.not.be.undefined;
    expect(
      Id64.isValidId64(
        targetDb.elements.queryElementIdByCode(
          new Code(drawingGraphicIdTarget1Props.code)
        ) as string
      )
    ).to.be.true;
    sourceDb.close();
    targetDb.close();
  });

  // for testing purposes only, based on SetToStandalone.ts, force a snapshot to mimic a standalone iModel
  function setToStandalone(iModelName: string) {
    StandaloneDb.convertToStandalone(iModelName);
  }

  it("biscore update is valid", async () => {
    const sourceDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "BisCoreUpdateSource.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbPath, {
      rootSubject: { name: "BisCoreUpdate" },
    });

    // this seed has an old biscore, so we know that transforming an empty source (which starts with a fresh, updated biscore)
    // will cause an update to the old biscore in this target
    const targetDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "BisCoreUpdateTarget.bim"
    );
    const seedDb = SnapshotDb.openFile(
      TestUtils.IModelTestUtils.resolveAssetFile("CompatibilityTestSeed.bim")
    );
    const targetDbTestCopy = SnapshotDb.createFrom(seedDb, targetDbPath);
    targetDbTestCopy.close();
    seedDb.close();
    setToStandalone(targetDbPath);
    // StandaloneDb.upgradeStandaloneSchemas is the suggested method to handle a profile upgrade but that will also upgrade
    // the BisCore schema.  This test is explicitly testing that the BisCore schema will be updated from the source iModel
    const nativeDb = StandaloneDb.openDgnDb(
      { path: targetDbPath },
      OpenMode.ReadWrite,
      { profile: ProfileOptions.Upgrade, schemaLockHeld: true }
    );
    nativeDb.closeFile();
    const targetDb = StandaloneDb.openFile(targetDbPath);

    assert(
      Semver.lt(
        Schema.toSemverString(targetDb.querySchemaVersion("BisCore")!),
        Schema.toSemverString(sourceDb.querySchemaVersion("BisCore")!)
      ),
      "The targetDb must have a less up-to-date version of the BisCore schema than the source"
    );

    const editTxn = new EditTxn(targetDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer({
      source: sourceDb,
      target: editTxn,
    });
    await transformer.processSchemas();
    editTxn.saveChanges();

    assert(
      Semver.eq(
        Schema.toSemverString(targetDb.querySchemaVersion("BisCore")!),
        Schema.toSemverString(sourceDb.querySchemaVersion("BisCore")!)
      ),
      "The targetDb must now have an equivalent BisCore schema because it was updated"
    );

    sourceDb.close();
    targetDb.close();
  });

  /** gets a mapping of element ids to their content ignoring or removing variance that is expected when transforming */
  async function getAllElementsInvariants(
    db: IModelDb,
    filterPredicate?: (element: Element) => boolean
  ) {
    // The set of element Ids where the fed guid should be ignored (since it can change between transforms).
    const ignoreFedGuidElementIds = new Set<Id64String>([
      IModel.rootSubjectId,
      IModel.dictionaryId,
      "0xe", // id of realityDataSourcesModel
    ]);
    const result: Record<Id64String, any> = {};
    for await (const row of db.createQueryReader(
      "SELECT * FROM bis.Element",
      undefined,
      {
        // eslint-disable-next-line @typescript-eslint/no-deprecated -- UseJsPropertyNames deprecated in core 5.10, migration tracked separately
        rowFormat: QueryRowFormat.UseJsPropertyNames,
      }
    )) {
      if (!filterPredicate || filterPredicate(db.elements.getElement(row.id))) {
        const { lastMod: _lastMod, ...invariantPortion } = row;
        if (ignoreFedGuidElementIds.has(row.id))
          delete invariantPortion.federationGuid;
        result[row.id] = invariantPortion;
      }
    }
    return result;
  }

  /** gets the ordered list of the relationships inserted earlier */
  async function getInvariantRelationsContent(
    db: IModelDb,
    filterPredicate?: (rel: { sourceId: string; targetId: string }) => boolean
  ): Promise<{ sourceId: Id64String; targetId: Id64String }[]> {
    const result = [];
    for await (const row of db.createQueryReader(
      "SELECT * FROM bis.ElementRefersToElements",
      undefined,
      // eslint-disable-next-line @typescript-eslint/no-deprecated -- UseJsPropertyNames deprecated in core 5.10, migration tracked separately
      { rowFormat: QueryRowFormat.UseJsPropertyNames }
    )) {
      const { sourceId, targetId } = row;
      if (!filterPredicate || filterPredicate({ sourceId, targetId })) {
        result.push({ sourceId, targetId });
      }
    }
    return result;
  }

  it("preserveId option preserves element ids, not other entity ids", async () => {
    const sourceDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "PreserveIdSource.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbPath, {
      rootSubject: { name: "PreserveId" },
    });
    let spatialCateg2Id!: Id64String;
    let physicalPartitions!: Array<{
      modelId: Id64String;
      partitionId: Id64String;
    }>;
    let linksIds!: Id64String[];
    withEditTxn(sourceDb, "insert test data", (txn) => {
      const spatialCateg1Id = SpatialCategory.insert(
        txn,
        IModelDb.dictionaryId,
        "spatial-category1",
        { color: ColorDef.blue.toJSON() }
      );
      spatialCateg2Id = SpatialCategory.insert(
        txn,
        IModelDb.dictionaryId,
        "spatial-category2",
        { color: ColorDef.red.toJSON() }
      );
      const myPhysModelId = PhysicalModel.insert(
        txn,
        IModelDb.rootSubjectId,
        "myPhysicalModel"
      );

      [
        spatialCateg1Id,
        spatialCateg2Id,
        spatialCateg2Id,
        spatialCateg2Id,
        spatialCateg2Id,
      ].forEach((categoryId, x) => {
        txn.insertElement({
          classFullName: PhysicalObject.classFullName,
          model: myPhysModelId,
          category: categoryId,
          code: Code.createEmpty(),
          userLabel: `PhysicalObject(${x})`,
          geom: IModelTransformerTestUtils.createBox(Point3d.create(1, 1, 1)),
          placement: Placement3d.fromJSON({ origin: { x }, angles: {} }),
        } as PhysicalElementProps);
      });

      // these link table relationships (ElementRefersToElements > PartitionOriginatesFromRepository) are examples of non-element entities
      physicalPartitions = new Array(3).fill(null).map((_, index) => {
        const partitionId = txn.insertElement({
          classFullName: PhysicalPartition.classFullName,
          model: IModelDb.rootSubjectId,
          parent: {
            id: IModelDb.rootSubjectId,
            relClassName: ElementOwnsChildElements.classFullName,
          },
          code: PhysicalPartition.createCode(
            sourceDb,
            IModelDb.rootSubjectId,
            `physical-partition-${index}`
          ),
        });
        const modelId = txn.insertModel({
          classFullName: PhysicalModel.classFullName,
          modeledElement: { id: partitionId },
        });
        return { modelId, partitionId }; // these are the same id because of submodeling
      });

      linksIds = new Array(2).fill(null).map((_, index) =>
        txn.insertElement({
          classFullName: RepositoryLink.classFullName,
          code: RepositoryLink.createCode(
            sourceDb,
            IModelDb.rootSubjectId,
            `repo-link-${index}`
          ),
          model: IModelDb.rootSubjectId,
          repositoryGuid: `2fd0e5ed-a4d7-40cd-be8a-57552f5736b${index}`, // random, doesn't matter, works for up to 10 of course
          format: "my-format",
        } as RepositoryLinkProps)
      );

      [
        [physicalPartitions[1].partitionId, linksIds[0]],
        [physicalPartitions[1].partitionId, linksIds[1]],
        [physicalPartitions[2].partitionId, linksIds[0]],
        [physicalPartitions[2].partitionId, linksIds[1]],
      ].forEach(([sourceId, targetId]) =>
        txn.insertRelationship({
          classFullName: "BisCore:PartitionOriginatesFromRepository",
          sourceId,
          targetId,
        })
      );
    });

    const targetDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "PreserveIdTarget.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbPath, {
      rootSubject: { name: "PreserveId" },
    });

    const spatialCateg2 =
      sourceDb.elements.getElement<SpatialCategory>(spatialCateg2Id);

    /** filter the category and all related elements from the source for transformation */
    function filterCategoryTransformationPredicate(elem: Element): boolean {
      // if we don't filter out the elements, the transformer will see that the category is a reference
      // and re-add it to the transformation.
      if (elem instanceof GeometricElement && elem.category === spatialCateg2Id)
        return false;
      if (elem.id === spatialCateg2Id) return false;
      return true;
    }

    /** filter the category and all related elements from the source for transformation */
    function filterRelationshipsToChangeIds({
      sourceId,
      targetId,
    }: {
      sourceId: Id64String;
      targetId: Id64String;
    }): boolean {
      // matches first relationship inserted above (physicalPartitions[1] -> linksIds[0])
      if (
        sourceId === physicalPartitions[1].partitionId &&
        targetId === linksIds[0]
      )
        return false;
      return true;
    }

    /** filter the category and all related and child elements from the source for comparison, not transformation */
    function filterCategoryContentsPredicate(elem: Element): boolean {
      if (elem instanceof GeometricElement && elem.category === spatialCateg2Id)
        return false;
      if (elem.id === spatialCateg2Id) return false;
      if (elem.id === spatialCateg2.myDefaultSubCategoryId()) return false;
      return true;
    }

    class FilterCategoryTransformer extends IModelTransformer {
      public override async shouldExportElement(
        elem: Element
      ): Promise<boolean> {
        if (!filterCategoryTransformationPredicate(elem)) return false;
        return super.shouldExportElement(elem);
      }
      public override async shouldExportRelationship(
        rel: Relationship
      ): Promise<boolean> {
        if (!filterRelationshipsToChangeIds(rel)) return false;
        return super.shouldExportRelationship(rel);
      }
    }

    const filterEditTxn = new EditTxn(targetDb, "IModelTransformer");
    filterEditTxn.start();
    const transformer = new FilterCategoryTransformer(
      { source: sourceDb, target: filterEditTxn },
      { preserveElementIdsForFiltering: true }
    );
    await transformer.process();
    filterEditTxn.saveChanges();

    const sourceContent = await getAllElementsInvariants(
      sourceDb,
      filterCategoryContentsPredicate
    );
    const targetContent = await getAllElementsInvariants(targetDb);
    expect(targetContent).to.deep.equal(sourceContent);

    const sourceRelations = await getInvariantRelationsContent(
      sourceDb,
      filterRelationshipsToChangeIds
    );
    const targetRelations = await getInvariantRelationsContent(targetDb);
    expect(sourceRelations).to.deep.equal(targetRelations);

    // now try inserting both an element and a relationship into the target to check the two entity id sequences are fine
    const spatialCateg3Id = SpatialCategory.insert(
      filterEditTxn,
      IModelDb.dictionaryId,
      "spatial-category3",
      { color: ColorDef.black.toJSON() }
    );
    expect(Id64.isValid(spatialCateg3Id)).to.be.true;
    const spatialCateg3Subcateg1Id = SubCategory.insert(
      filterEditTxn,
      spatialCateg3Id,
      "spatial-categ-subcateg-1",
      { color: ColorDef.white.toJSON() }
    );
    expect(Id64.isValid(spatialCateg3Subcateg1Id)).to.be.true;
    const insertedInstance = filterEditTxn.insertRelationship({
      classFullName: "BisCore:PartitionOriginatesFromRepository",
      sourceId: physicalPartitions[1].partitionId,
      targetId: linksIds[0],
    });
    expect(Id64.isValid(insertedInstance)).to.be.true;

    sourceDb.close();
    targetDb.close();
  });

  it("preserveId on test model", async () => {
    const seedDb = SnapshotDb.openFile(
      TestUtils.IModelTestUtils.resolveAssetFile("CompatibilityTestSeed.bim")
    );
    const sourceDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "PreserveIdOnTestModel-Source.bim"
    );
    // transforming the seed to an empty will update it to the latest bis from the new target
    // which minimizes differences we'd otherwise need to filter later
    const sourceDb = SnapshotDb.createEmpty(sourceDbPath, {
      rootSubject: seedDb.rootSubject,
    });
    const seedEditTxn = new EditTxn(sourceDb, "IModelTransformer");
    seedEditTxn.start();
    const seedTransformer = new IModelTransformer({
      source: seedDb,
      target: seedEditTxn,
    });
    await seedTransformer.process();
    seedEditTxn.saveChanges();

    const targetDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "PreserveIdOnTestModel-Target.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbPath, {
      rootSubject: sourceDb.rootSubject,
    });

    const editTxn = new EditTxn(targetDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer(
      { source: sourceDb, target: editTxn },
      {
        preserveElementIdsForFiltering: true,
      }
    );
    await transformer.process();
    editTxn.saveChanges();

    const sourceContent = await getAllElementsInvariants(sourceDb);
    const targetContent = await getAllElementsInvariants(targetDb);
    expect(targetContent).to.deep.equal(sourceContent);

    seedEditTxn.end();
    editTxn.end();
    sourceDb.close();
    targetDb.close();
  });

  function createIModelWithDanglingReference(opts: {
    name: string;
    path: string;
  }) {
    const sourceDb = SnapshotDb.createEmpty(opts.path, {
      rootSubject: { name: opts.name },
    });
    let sourceCategoryId!: Id64String;
    let sourceModelId!: Id64String;
    let myPhysObjCodeSpecId!: Id64String;
    withEditTxn(sourceDb, "insert test data", (txn) => {
      sourceCategoryId = SpatialCategory.insert(
        txn,
        IModel.dictionaryId,
        "SpatialCategory",
        {
          color: ColorDef.green.toJSON(),
        }
      );
      sourceModelId = PhysicalModel.insert(
        txn,
        IModel.rootSubjectId,
        "Physical"
      );
      const myPhysObjCodeSpecDefinition = CodeSpec.create(
        sourceDb,
        "myPhysicalObjects",
        CodeScopeSpec.Type.ParentElement
      );
      myPhysObjCodeSpecId = sourceDb.codeSpecs.insert(
        txn,
        myPhysObjCodeSpecDefinition
      );
    });
    const myPhysObjCodeSpec = sourceDb.codeSpecs.getById(myPhysObjCodeSpecId);
    const physicalObjects = [1, 2].map((x) => {
      const code = new Code({
        spec: myPhysObjCodeSpecId,
        scope: sourceModelId,
        value: `PhysicalObject(${x})`,
      });
      const props: PhysicalElementProps = {
        classFullName: PhysicalObject.classFullName,
        model: sourceModelId,
        category: sourceCategoryId,
        code,
        userLabel: `PhysicalObject(${x})`,
        geom: IModelTransformerTestUtils.createBox(Point3d.create(1, 1, 1)),
        placement: Placement3d.fromJSON({ origin: { x }, angles: {} }),
      };
      const id = withEditTxn(sourceDb, "insertElement", (txn) =>
        txn.insertElement(props)
      );
      return { code, id };
    });
    const physObjId2 = physicalObjects[1].id;
    // this deletion makes the display style have an reference to a now-gone element
    let displayStyleId!: Id64String;
    withEditTxn(sourceDb, "insert test data", (txn) => {
      displayStyleId = DisplayStyle3d.insert(
        txn,
        IModel.dictionaryId,
        "MyDisplayStyle",
        {
          excludedElements: physicalObjects.map((o) => o.id),
        }
      );
      txn.deleteElement(physObjId2);
    });
    const displayStyleCode = sourceDb.elements.getElement(displayStyleId).code;

    return [
      sourceDb,
      {
        sourceCategoryId,
        sourceModelId,
        physicalObjects,
        displayStyleId,
        displayStyleCode,
        myPhysObjCodeSpec,
      },
    ] as const;
  }

  function createEmptyTargetWithIdsStartingAfterSource(
    sourceDb: IModelDb,
    createTarget: () => StandaloneDb
  ): StandaloneDb {
    const nextId = (db: IModelDb) =>
      db.withSqliteStatement(
        "SELECT Val FROM be_Local WHERE Name='bis_elementidsequence'",
        (s) => [...s]
      )[0].val;
    const sourceNextId = nextId(sourceDb);
    const targetDb = createTarget();
    const pathName = targetDb.pathName;
    targetDb.withSqliteStatement(
      "UPDATE be_Local SET Val=? WHERE Name='bis_elementidsequence'",
      (s) => {
        s.bindInteger(1, sourceNextId + 1);
        assert(s.step() === DbResult.BE_SQLITE_DONE);
      }
    );
    targetDb.close();
    return StandaloneDb.openFile(pathName);
  }

  /**
   * A transformer that resets the target's id sequence to ensure the target doesn't end up with the same ids as the source.
   * Useful if you need to check that some source/target element references match and want to be sure it isn't a coincidence.
   * @note it modifies the target so there are side effects
   */
  class ShiftedIdsEmptyTargetTransformer extends IModelTransformer {
    public readonly editTxn: EditTxn;

    constructor(
      source: IModelDb,
      createTarget: () => StandaloneDb,
      options?: IModelTransformOptions
    ) {
      const target = createEmptyTargetWithIdsStartingAfterSource(
        source,
        createTarget
      );
      const editTxn = new EditTxn(target, "IModelTransformer");
      editTxn.start();
      super({ source, target: editTxn }, options);
      this.editTxn = editTxn;
    }
  }

  /** combination of @see AssertOrderTransformer and @see ShiftedIdsEmptyTargetTransformer */
  class AssertOrderAndShiftIdsTransformer extends AssertOrderTransformer {
    constructor(
      order: Id64String[],
      source: IModelDb,
      createTarget: () => StandaloneDb,
      options?: IModelTransformOptions
    ) {
      const target = createEmptyTargetWithIdsStartingAfterSource(
        source,
        createTarget
      );
      const editTxn = new EditTxn(target, "IModelTransformer");
      editTxn.start();
      super(order, { source, target: editTxn }, options);
    }
  }

  it("process() with preserveElementIdsForFiltering set to true should re-add deleted element with same id", async () => {
    const sourceDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "PreserveIdOnTestModel-Source.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbPath, {
      rootSubject: { name: "iModelA" },
    });
    const sourceTxn = new EditTxn(sourceDb, "setup source");
    sourceTxn.start();
    Subject.insert(sourceTxn, IModel.rootSubjectId, "Subject1");
    sourceTxn.end("save");

    const targetDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "PreserveIdOnTestModel-Target.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbPath, {
      rootSubject: sourceDb.rootSubject,
    });
    const targetTxn = new EditTxn(targetDb, "target edits");
    targetTxn.start();

    // Execute process() so that elements from source are copied to target
    const transformer = new IModelTransformer(
      { source: sourceDb, target: targetTxn },
      {
        preserveElementIdsForFiltering: true,
      }
    );
    await transformer.process();
    targetTxn.saveChanges();

    let sourceContent = await getAllElementsInvariants(sourceDb);
    let targetContent = await getAllElementsInvariants(targetDb);
    expect(targetContent).to.deep.equal(sourceContent);

    // Delete subject 1 from target
    const code1 = Subject.createCode(
      targetDb,
      IModel.rootSubjectId,
      "Subject1"
    );
    const targetSubjectId1 = targetDb.elements.queryElementIdByCode(code1);
    expect(targetSubjectId1).to.not.be.undefined;
    targetTxn.deleteElement(targetSubjectId1!);
    targetTxn.saveChanges();

    // Calling process() for second time with option to preserve elements in hopes of restoring deleted element
    const secondTransformer = new IModelTransformer(
      { source: sourceDb, target: targetTxn },
      { preserveElementIdsForFiltering: true }
    );
    await secondTransformer.process(); // should not throw error: duplicate code (65547) and should re-add deleted element
    targetTxn.saveChanges();

    // verify that deleted element in target is added back - redundant check for explicitness
    const sourceElementJSON = sourceDb.elements
      .getElement<Subject>(targetSubjectId1!)
      .toJSON();
    const deletedElementInTargetJSON = targetDb.elements
      .getElement<Subject>(targetSubjectId1!)
      .toJSON();
    expect(sourceElementJSON).to.be.deep.equal(deletedElementInTargetJSON);

    sourceContent = await getAllElementsInvariants(sourceDb);
    targetContent = await getAllElementsInvariants(targetDb);
    expect(targetContent).to.deep.equal(sourceContent);

    targetTxn.end();
    sourceDb.close();
    targetDb.close();
  });

  it("process() with preserveElementIdsForFiltering set to true should update the element properties if element exists with desired id in target", async () => {
    const sourceDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "PreserveIdOnTestModel-Source.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbPath, {
      rootSubject: { name: "iModelA" },
    });
    const sourceTxn = new EditTxn(sourceDb, "setup source");
    sourceTxn.start();
    const sourceSubjectId = Subject.insert(
      sourceTxn,
      IModel.rootSubjectId,
      "Subject1"
    );
    sourceTxn.saveChanges();

    const targetDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "PreserveIdOnTestModel-Target.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbPath, {
      rootSubject: sourceDb.rootSubject,
    });
    const targetTxn = new EditTxn(targetDb, "target edits");
    targetTxn.start();

    // Execute process() so that elements from source are copied to target
    const transformer = new IModelTransformer(
      { source: sourceDb, target: targetTxn },
      {
        preserveElementIdsForFiltering: true,
      }
    );
    await transformer.process();
    targetTxn.saveChanges();

    let sourceContent = await getAllElementsInvariants(sourceDb);
    let targetContent = await getAllElementsInvariants(targetDb);
    expect(targetContent).to.deep.equal(sourceContent);

    // update subject in source
    const sourceSubject =
      sourceDb.elements.getElement<Subject>(sourceSubjectId);
    const updatedDescription = "Subject1 Updated Description";
    sourceSubject.description = updatedDescription;
    sourceTxn.updateElement(sourceSubject.toJSON());
    sourceTxn.saveChanges();

    // Calling process() for second time with option to preserve elements in hopes of updating element with desired id
    const secondTransformer = new IModelTransformer(
      { source: sourceDb, target: targetTxn },
      { preserveElementIdsForFiltering: true }
    );
    await secondTransformer.process(); // should update description for subject element
    targetTxn.saveChanges();

    // target subject should have updated description
    const targetSubjectDescription =
      targetDb.elements.getElement<Subject>(sourceSubjectId).description;
    expect(targetSubjectDescription).to.equal(updatedDescription);

    sourceContent = await getAllElementsInvariants(sourceDb);
    targetContent = await getAllElementsInvariants(targetDb);
    expect(targetContent).to.deep.equal(sourceContent);

    targetTxn.end();
    sourceTxn.end();
    sourceDb.close();
    targetDb.close();
  });

  it("process() with preserveElementIdsForFiltering set to true should not throw when called on 2 identical iModels", async () => {
    const seedDb = SnapshotDb.openFile(
      TestUtils.IModelTestUtils.resolveAssetFile("CompatibilityTestSeed.bim")
    );
    const sourceDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "PreserveIdOnTestModel-Source.bim"
    );
    // transforming the seed to an empty will update it to the latest bis from the new target
    // which minimizes differences we'd otherwise need to filter later
    const sourceDb = SnapshotDb.createEmpty(sourceDbPath, {
      rootSubject: seedDb.rootSubject,
    });
    const sourceTxn = new EditTxn(sourceDb, "seed to source");
    sourceTxn.start();
    const seedTransformer = new IModelTransformer({
      source: seedDb,
      target: sourceTxn,
    });
    await seedTransformer.process();
    sourceTxn.end("save");

    const targetDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "PreserveIdOnTestModel-Target.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbPath, {
      rootSubject: sourceDb.rootSubject,
    });
    const targetTxn = new EditTxn(targetDb, "target edits");
    targetTxn.start();

    // Calling process() for first time will add all elements from source to target
    const transformer = new IModelTransformer(
      { source: sourceDb, target: targetTxn },
      {
        preserveElementIdsForFiltering: true,
      }
    );
    await transformer.process();
    targetTxn.saveChanges();

    // should not throw error: duplicate code (65547)
    const thirdTransformer = new IModelTransformer(
      { source: sourceDb, target: targetTxn },
      { preserveElementIdsForFiltering: true }
    );
    await thirdTransformer.process();
    targetTxn.saveChanges();

    const sourceContent = await getAllElementsInvariants(sourceDb);
    const targetContent = await getAllElementsInvariants(targetDb);
    expect(targetContent).to.deep.equal(sourceContent);

    targetTxn.end();
    sourceDb.close();
    targetDb.close();
  });

  it("process() with preserveElementIdsForFiltering set to true should throw error if element exists but has different id in target", async () => {
    const sourceDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "PreserveIdOnTestModel-Source.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbPath, {
      rootSubject: { name: "iModelA" },
    });
    const sourceTxn = new EditTxn(sourceDb, "setup source");
    sourceTxn.start();
    Subject.insert(sourceTxn, IModel.rootSubjectId, "Subject1");
    sourceTxn.end("save");

    const targetDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "PreserveIdOnTestModel-Target.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbPath, {
      rootSubject: sourceDb.rootSubject,
    });
    const targetTxn = new EditTxn(targetDb, "target edits");
    targetTxn.start();

    // Execute process() so that elements from source are copied to target
    const transformer = new IModelTransformer(
      { source: sourceDb, target: targetTxn },
      {
        preserveElementIdsForFiltering: true,
      }
    );
    await transformer.process();
    targetTxn.saveChanges();

    const sourceContent = await getAllElementsInvariants(sourceDb);
    const targetContent = await getAllElementsInvariants(targetDb);
    expect(targetContent).to.deep.equal(sourceContent);

    // Delete subject 1 from target
    const code = Subject.createCode(targetDb, IModel.rootSubjectId, "Subject1");
    const targetSubjectId = targetDb.elements.queryElementIdByCode(code);
    expect(targetSubjectId).to.not.be.undefined;

    targetTxn.deleteElement(targetSubjectId!);
    targetTxn.saveChanges();

    // save subject 1 element properties for new subject(it should have same fed guid and code)
    const targetSubjectProps: ElementProps = sourceDb.elements.getElementProps(
      targetSubjectId!
    );
    targetSubjectProps.id = undefined;
    assert.isDefined(targetSubjectProps);

    // create new subject that is the same as subject 1 but has a different Id
    const newSubjectId = targetTxn.insertElement(targetSubjectProps);
    expect(newSubjectId).to.not.be.undefined;
    targetTxn.saveChanges();

    // Calling process() for second time with option to preserve elements in hopes of throwing expected error
    const secondTransformer = new IModelTransformer(
      { source: sourceDb, target: targetTxn },
      { preserveElementIdsForFiltering: true }
    );

    await expectTransformerError(
      secondTransformer.process(),
      IModelTransformerError.ElementIdNotPreservable,
      `Element id(${targetSubjectId}) cannot be preserved. Found a different mapping(${newSubjectId}) from source element`
    );

    targetTxn.end();
    sourceDb.close();
    targetDb.close();
  });

  it("process() with preserveElementIdsForFiltering set to true should throw error if an unrelated element in the target already uses id", async () => {
    const sourceDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "PreserveIdOnTestModel-Source.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbPath, {
      rootSubject: { name: "iModelA" },
    });
    const sourceTxn = new EditTxn(sourceDb, "setup source");
    sourceTxn.start();
    Subject.insert(sourceTxn, IModel.rootSubjectId, "Subject1");
    sourceTxn.end("save");

    const targetDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "PreserveIdOnTestModel-Target.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbPath, {
      rootSubject: sourceDb.rootSubject,
    });
    const targetTxn = new EditTxn(targetDb, "target edits");
    targetTxn.start();

    // Execute process() so that elements from source are copied to target
    const transformer = new IModelTransformer(
      { source: sourceDb, target: targetTxn },
      {
        preserveElementIdsForFiltering: true,
      }
    );
    await transformer.process();
    targetTxn.saveChanges();

    const sourceContent = await getAllElementsInvariants(sourceDb);
    const targetContent = await getAllElementsInvariants(targetDb);
    expect(targetContent).to.deep.equal(sourceContent);

    // Delete subject 1 from target
    const code1 = Subject.createCode(
      targetDb,
      IModel.rootSubjectId,
      "Subject1"
    );
    const targetSubjectId1 = targetDb.elements.queryElementIdByCode(code1);
    expect(targetSubjectId1).to.not.be.undefined;

    targetTxn.deleteElement(targetSubjectId1!);
    targetTxn.saveChanges();

    // save subject 1 element properties but only use the same id
    const newPropsForSubject3 = sourceDb.elements.getElementProps(
      targetSubjectId1!
    );
    newPropsForSubject3.federationGuid = undefined;
    const code3 = Subject.createCode(
      targetDb,
      IModel.rootSubjectId,
      "Subject3"
    );
    newPropsForSubject3.code = code3;

    // insert an unrelated element that uses same id as subject1
    const targetSubjectId3 = targetTxn.insertElement(newPropsForSubject3, {
      forceUseId: true,
    });
    expect(targetSubjectId3).to.not.be.undefined;
    targetTxn.saveChanges();

    // Calling process() for second time with option to preserve elements in hopes of of throwing expected error
    const secondTransformer = new IModelTransformer(
      { source: sourceDb, target: targetTxn },
      { preserveElementIdsForFiltering: true }
    );

    await expectTransformerError(
      secondTransformer.process(),
      IModelTransformerError.ElementIdNotPreservable,
      `Element id(${targetSubjectId1}) cannot be preserved. An unrelated element in the target already uses id: ${targetSubjectId1}`
    );

    targetTxn.end();
    sourceDb.close();
    targetDb.close();
  });

  it("reference deletion is considered invalid when danglingReferencesBehavior='reject' and ignored by default", async () => {
    const sourceDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "DanglingReferenceSource.bim"
    );
    const [sourceDb, { displayStyleId, physicalObjects }] =
      createIModelWithDanglingReference({
        name: "DanglingReferences",
        path: sourceDbPath,
      });

    const targetDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "DanglingReferenceTarget-reject.bim"
    );
    const targetDbForRejected = StandaloneDb.createEmpty(targetDbPath, {
      rootSubject: sourceDb.rootSubject,
    });
    const targetDbForRejectedPath = targetDbForRejected.pathName;
    targetDbForRejected.close();

    const rejectDanglingReferencesTransformer =
      new ShiftedIdsEmptyTargetTransformer(
        sourceDb,
        () => StandaloneDb.openFile(targetDbForRejectedPath),
        { danglingReferencesBehavior: "reject" }
      );
    await expectTransformerError(
      rejectDanglingReferencesTransformer.process(),
      IModelTransformerError.DanglingReference,
      /Found a reference to an element "[^"]*" that doesn't exist/
    );
    rejectDanglingReferencesTransformer.targetDb.close();

    const runTransform = async (
      opts: Pick<IModelTransformOptions, "danglingReferencesBehavior">
    ) => {
      const thisTransformTargetPath =
        IModelTransformerTestUtils.prepareOutputFile(
          "IModelTransformer",
          `DanglingReferenceTarget-${opts.danglingReferencesBehavior ?? "default"}.bim`
        );
      const createTargetDb = () =>
        StandaloneDb.createEmpty(thisTransformTargetPath, {
          rootSubject: sourceDb.rootSubject,
        });
      const transformer = new ShiftedIdsEmptyTargetTransformer(
        sourceDb,
        createTargetDb,
        opts
      );
      await transformer.process();
      transformer.editTxn.saveChanges("save changes");
      transformer.editTxn.end();

      expect(sourceDb.elements.tryGetElement(physicalObjects[1].id)).to.be
        .undefined;
      const displayStyleInSource =
        sourceDb.elements.getElement<DisplayStyle3d>(displayStyleId);
      expect([...displayStyleInSource.settings.excludedElementIds]).to.include(
        physicalObjects[1].id
      );

      const displayStyleInTargetId =
        transformer.context.findTargetElementId(displayStyleId);
      const displayStyleInTarget =
        transformer.targetDb.elements.getElement<DisplayStyle3d>(
          displayStyleInTargetId
        );

      const physObjsInTarget = physicalObjects.map((physObjInSource) => {
        const physObjInTargetId = transformer.context.findTargetElementId(
          physObjInSource.id
        );
        return { ...physObjInSource, id: physObjInTargetId };
      });

      expect(Id64.isValidId64(physObjsInTarget[0].id)).to.be.true;
      expect(Id64.isValidId64(physObjsInTarget[1].id)).not.to.be.true;

      return { displayStyleInTarget, physObjsInTarget };
    };

    for (const opts of [
      {},
      { danglingReferencesBehavior: "ignore" as const },
    ]) {
      const ignoreResult = await runTransform(opts);

      expect([
        ...ignoreResult.displayStyleInTarget.settings.excludedElementIds,
      ]).to.deep.equal(
        ignoreResult.physObjsInTarget
          .filter(({ id }) => Id64.isValidId64(id))
          .map(({ id }) => id)
      );
    }

    sourceDb.close();
    targetDbForRejected.close();
  });

  it("exports aspects of deferred elements", async () => {
    const sourceDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "DeferredElementWithAspects-Source.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbPath, {
      rootSubject: { name: "deferred-element-with-aspects" },
    });

    const testSchemaPath =
      IModelTransformerTestUtils.getPathToSchemaWithUniqueAspect();
    await sourceDb.importSchemas([testSchemaPath]);

    const sourceTxn = new EditTxn(sourceDb, "setup source");
    sourceTxn.start();
    const myPhysicalModelId = PhysicalModel.insert(
      sourceTxn,
      IModelDb.rootSubjectId,
      "MyPhysicalModel"
    );
    const mySpatialCategId = SpatialCategory.insert(
      sourceTxn,
      IModelDb.dictionaryId,
      "MySpatialCateg",
      { color: ColorDef.black.toJSON() }
    );
    const myPhysicalObjId = sourceTxn.insertElement({
      classFullName: PhysicalObject.classFullName,
      model: myPhysicalModelId,
      category: mySpatialCategId,
      code: Code.createEmpty(),
      userLabel: "MyPhysicalObject",
      geom: IModelTransformerTestUtils.createBox(Point3d.create(1, 1, 1)),
      placement: Placement3d.fromJSON({ origin: { x: 1 }, angles: {} }),
    } as PhysicalElementProps);
    // because they are definition elements, display styles will be transformed first
    const myDisplayStyleId = DisplayStyle3d.insert(
      sourceTxn,
      IModelDb.dictionaryId,
      "MyDisplayStyle3d",
      {
        excludedElements: [myPhysicalObjId],
      }
    );
    const sourceRepositoryId = IModelTransformerTestUtils.insertRepositoryLink(
      sourceDb,
      "external.repo",
      "https://external.example.com/folder/external.repo",
      "TEST"
    );
    const sourceExternalSourceId =
      IModelTransformerTestUtils.insertExternalSource(
        sourceDb,
        sourceRepositoryId,
        "HypotheticalDisplayConfigurer"
      );
    // simulate provenance from a connector as an example of a copied over element multi aspect
    const multiAspectProps: ExternalSourceAspectProps = {
      classFullName: ExternalSourceAspect.classFullName,
      element: {
        id: myDisplayStyleId,
        relClassName: ElementOwnsExternalSourceAspects.classFullName,
      },
      scope: { id: sourceExternalSourceId },
      source: { id: sourceExternalSourceId },
      identifier: "ID",
      kind: ExternalSourceAspect.Kind.Element,
    };
    sourceTxn.insertAspect(multiAspectProps);
    const uniqueAspectProps = {
      classFullName: "TestSchema1:MyUniqueAspect",
      element: {
        id: myDisplayStyleId,
        relClassName: ElementOwnsUniqueAspect.classFullName,
      },
      myProp1: "prop_value",
    };
    sourceTxn.insertAspect(uniqueAspectProps);
    sourceTxn.end("save");

    const targetDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "PreserveIdOnTestModel-Target.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbPath, {
      rootSubject: sourceDb.rootSubject,
    });
    const targetTxn = new EditTxn(targetDb, "target edits");
    targetTxn.start();

    const transformer = new IModelTransformer(
      { source: sourceDb, target: targetTxn },
      {
        includeSourceProvenance: true,
        enableProvenance: false, // don't add transformer provenance aspects, makes querying for aspects later simpler
      }
    );

    await transformer.processSchemas();
    await transformer.process();

    targetTxn.saveChanges();

    const targetExternalSourceAspects: any[] = [];
    const targetMyUniqueAspects: any[] = [];
    for await (const row of targetDb.createQueryReader(
      "SELECT * FROM bis.ExternalSourceAspect"
    )) {
      targetExternalSourceAspects.push(row.toRow());
    }
    for await (const row of targetDb.createQueryReader(
      "SELECT * FROM TestSchema1.MyUniqueAspect"
    )) {
      targetMyUniqueAspects.push(row.toRow());
    }

    expect(targetMyUniqueAspects).to.have.lengthOf(1);
    expect(targetMyUniqueAspects[0].MyProp1).to.equal(
      uniqueAspectProps.myProp1
    );
    expect(targetExternalSourceAspects).to.have.lengthOf(1);
    expect(targetExternalSourceAspects[0].Identifier).to.equal(
      multiAspectProps.identifier
    );

    vi.restoreAllMocks();
    targetTxn.end();
    sourceDb.close();
    targetDb.close();
  });

  it("IModelTransformer processes nav property references even in generated classes", async () => {
    const sourceDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "GeneratedNavPropReferences-Source.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbPath, {
      rootSubject: { name: "GeneratedNavPropReferences" },
    });

    const testSchema1Path = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "TestSchema1.ecschema.xml"
    );
    IModelJsFs.writeFileSync(
      testSchema1Path,
      `<?xml version="1.0" encoding="UTF-8"?>
      <ECSchema schemaName="TestGeneratedClasses" alias="tgc" version="1.0.0" xmlns="http://www.bentley.com/schemas/Bentley.ECXML.3.1">
        <ECSchemaReference name="BisCore" version="01.00" alias="bis"/>
        <ECEntityClass typeName="TestEntity" description="a sample entity for the end of the test relationships">
          <BaseClass>bis:DefinitionElement</BaseClass>
          <ECProperty propertyName="prop" typeName="string" description="a sample property"/>
        </ECEntityClass>
        <ECRelationshipClass typeName="ElemRel" strength="referencing" description="elem rel 1" modifier="sealed">
          <Source multiplicity="(0..*)" roleLabel="refers to" polymorphic="false">
            <Class class="TestElementWithNavProp"/>
          </Source>
          <Target multiplicity="(0..1)" roleLabel="is referenced by" polymorphic="false">
            <Class class="TestEntity"/>
          </Target>
        </ECRelationshipClass>
        <ECEntityClass typeName="TestElementWithNavProp">
          <BaseClass>bis:DefinitionElement</BaseClass>
          <ECNavigationProperty propertyName="navProp" relationshipName="ElemRel" direction="Forward" />
        </ECEntityClass>
      </ECSchema>`
    );

    await sourceDb.importSchemas([testSchema1Path]);
    let navPropTargetId!: Id64String;
    let elemWithNavPropId!: Id64String;
    withEditTxn(sourceDb, "insertElement", (txn) => {
      navPropTargetId = txn.insertElement({
        classFullName: "TestGeneratedClasses:TestEntity",
        prop: "sample-value",
        model: IModelDb.dictionaryId,
        code: Code.createEmpty(),
      } as ElementProps);
      elemWithNavPropId = txn.insertElement({
        classFullName: "TestGeneratedClasses:TestElementWithNavProp",
        navProp: {
          id: navPropTargetId,
          relClassName: "TestGeneratedClasses:ElemRel",
        },
        model: IModelDb.dictionaryId,
        code: Code.createEmpty(),
      } as ElementProps);
    });

    const targetDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "GeneratedNavPropReferences-Target.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbPath, {
      rootSubject: sourceDb.rootSubject,
    });

    class ProcessTargetLastTransformer extends IModelTransformer {
      public readonly editTxn: EditTxn;

      public constructor(source: IModelDb, target: IModelDb) {
        const editTxn = new EditTxn(target, "IModelTransformer");
        editTxn.start();
        super({
          source: new (class extends IModelExporter {
            public override async exportElement(elementId: string) {
              if (elementId === navPropTargetId) {
                // don't export it, we'll export it later, after the holder
              } else if (elementId === elemWithNavPropId) {
                await super.exportElement(elemWithNavPropId);
                await super.exportElement(navPropTargetId);
              } else {
                await super.exportElement(elementId);
              }
            }
          })(source),
          target: editTxn,
        });
        this.editTxn = editTxn;
      }
    }

    const transformer = new ProcessTargetLastTransformer(sourceDb, targetDb);
    await transformer.processSchemas();
    await transformer.process();
    transformer.editTxn.saveChanges("save changes");
    transformer.editTxn.end();

    async function getNavPropContent(db: IModelDb) {
      const results: Array<{ id: Id64String; navProp: RelatedElement }> = [];
      for await (const row of db.createQueryReader(
        "SELECT ECInstanceId, navProp FROM TestGeneratedClasses.TestElementWithNavProp"
      )) {
        // eslint-disable-next-line @typescript-eslint/naming-convention
        const navPropRaw = row[1] as { Id: Id64String };
        results.push({
          id: row[0] as Id64String,
          navProp: RelatedElement.fromJSON({ id: navPropRaw.Id })!,
        });
      }
      return results;
    }

    for (const navPropHolderInSource of await getNavPropContent(sourceDb)) {
      const navPropHolderInTargetId = transformer.context.findTargetElementId(
        navPropHolderInSource.id
      );
      const navPropHolderInTarget = targetDb.elements.getElement(
        navPropHolderInTargetId
      );
      const navPropTargetInTarget = transformer.context.findTargetElementId(
        navPropHolderInSource.navProp.id
      );
      // cast to any to access untyped instance properties
      expect((navPropHolderInTarget as any)?.navProp?.id).to.equal(
        navPropTargetInTarget
      );
      expect((navPropHolderInTarget as any)?.navProp?.id).not.to.equal(
        Id64.invalid
      );
      expect((navPropHolderInTarget as any)?.navProp?.id).not.to.be.undefined;
    }

    expect(await getNavPropContent(sourceDb)).to.have.length(1);
    expect(await getNavPropContent(targetDb)).to.have.length(1);

    sourceDb.close();
    targetDb.close();
  });

  it("exhaustive identity transform", async () => {
    const seedDb = SnapshotDb.openFile(
      TestUtils.IModelTestUtils.resolveAssetFile("CompatibilityTestSeed.bim")
    );
    const sourceDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "ExhaustiveIdentityTransformSource.bim"
    );
    const sourceDb = SnapshotDb.createFrom(seedDb, sourceDbPath);

    // previously there was a bug where json display properties of models would not be transformed. This should expose that
    const [physicalModelId] = sourceDb.queryEntityIds({
      from: "BisCore.PhysicalModel",
      limit: 1,
    });
    const physicalModel = sourceDb.models.getModel(physicalModelId);
    physicalModel.jsonProperties.formatter.fmtFlags.linPrec = 100;
    withEditTxn(sourceDb, "update physical model", (txn) =>
      txn.updateModel(physicalModel.toJSON())
    );

    const targetDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "ExhaustiveIdentityTransformTarget.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbPath, {
      rootSubject: sourceDb.rootSubject,
    });

    const editTxn = new EditTxn(targetDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer({
      source: sourceDb,
      target: editTxn,
    });
    await transformer.processSchemas();
    await transformer.process();
    editTxn.saveChanges();

    await assertIdentityTransformation(sourceDb, targetDb, transformer, {
      compareElemGeom: true,
    });

    const physicalModelInTargetId =
      transformer.context.findTargetElementId(physicalModelId);
    const physicalModelInTarget = targetDb.models.getModel(
      physicalModelInTargetId
    );
    expect(
      physicalModelInTarget.jsonProperties.formatter.fmtFlags.linPrec
    ).to.equal(100);

    sourceDb.close();
    targetDb.close();
  });

  it("deferred element relationships get exported", async () => {
    const sourceDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "DeferredElementWithRelationships-Source.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbPath, {
      rootSubject: { name: "deferred-element-with-relationships" },
    });

    const testSchema1Path = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "TestSchema1.ecschema.xml"
    );
    // the only two ElementUniqueAspect's in bis are ignored by the transformer, so we add our own to test their export
    IModelJsFs.writeFileSync(
      testSchema1Path,
      `<?xml version="1.0" encoding="UTF-8"?>
      <ECSchema schemaName="TestSchema1" alias="ts1" version="01.00" xmlns="http://www.bentley.com/schemas/Bentley.ECXML.3.1">
        <ECSchemaReference name="BisCore" version="01.00" alias="bis"/>
        <ECRelationshipClass typeName="MyElemRefersToElem" strength="referencing" modifier="None">
          <BaseClass>bis:ElementRefersToElements</BaseClass>
          <ECProperty propertyName="prop" typeName="string" description="a sample property"/>
          <Source multiplicity="(0..*)" roleLabel="refers to" polymorphic="true">
            <Class class="bis:Element"/>
          </Source>
          <Target multiplicity="(0..*)" roleLabel="is referenced by" polymorphic="true">
            <Class class="bis:Element"/>
          </Target>
        </ECRelationshipClass>
      </ECSchema>`
    );

    await sourceDb.importSchemas([testSchema1Path]);
    const relPropValue = "prop";
    withEditTxn(sourceDb, "insert test data", (txn) => {
      const myPhysicalModelId = PhysicalModel.insert(
        txn,
        IModelDb.rootSubjectId,
        "MyPhysicalModel"
      );
      const mySpatialCategId = SpatialCategory.insert(
        txn,
        IModelDb.dictionaryId,
        "MySpatialCateg",
        {
          color: ColorDef.black.toJSON(),
        }
      );
      const myPhysicalObjId = txn.insertElement({
        classFullName: PhysicalObject.classFullName,
        model: myPhysicalModelId,
        category: mySpatialCategId,
        code: Code.createEmpty(),
        userLabel: "MyPhysicalObject",
        geom: IModelTransformerTestUtils.createBox(Point3d.create(1, 1, 1)),
        placement: Placement3d.fromJSON({ origin: { x: 1 }, angles: {} }),
      } as PhysicalElementProps);
      // because they are definition elements, display styles will be transformed first
      const myDisplayStyleId = DisplayStyle3d.insert(
        txn,
        IModelDb.dictionaryId,
        "MyDisplayStyle3d",
        {
          excludedElements: [myPhysicalObjId],
        }
      );
      txn.insertRelationship({
        sourceId: myDisplayStyleId,
        targetId: myPhysicalObjId,
        classFullName: "TestSchema1:MyElemRefersToElem",
        prop: relPropValue,
      } as RelationshipProps);
    });
    const targetDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "DeferredElementWithRelationships-Target.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbPath, {
      rootSubject: sourceDb.rootSubject,
    });

    const editTxn = new EditTxn(targetDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer({
      source: sourceDb,
      target: editTxn,
    });

    await transformer.processSchemas();
    await transformer.process();
    editTxn.saveChanges();

    const targetRelationships: any[] = [];
    for await (const row of targetDb.createQueryReader(
      "SELECT * FROM ts1.MyElemRefersToElem"
    )) {
      targetRelationships.push(row.toRow());
    }

    expect(targetRelationships).to.have.lengthOf(1);
    expect(targetRelationships[0].prop).to.equal(relPropValue);

    vi.restoreAllMocks();
    sourceDb.close();
    targetDb.close();
  });

  describe("relationship endpoint FederationGuids", () => {
    class DroppedArgumentsTransformer extends IModelTransformer {
      public override async onExportRelationships(
        relationships: ReadonlyArray<ExportedRelationship>
      ): Promise<void> {
        return super.onExportRelationships(
          relationships.map(({ relationship, isUpdate }) => ({
            relationship,
            isUpdate,
          }))
        );
      }
    }

    async function transformRelationships(
      name: string,
      transformerClass: typeof IModelTransformer
    ): Promise<{
      aspectIdentifiers: string[];
      endpointIds: Set<Id64String>;
      endpointLookups: Set<Id64String>;
    }> {
      const sourceDb = SnapshotDb.createEmpty(
        IModelTransformerTestUtils.prepareOutputFile(
          "IModelTransformer",
          `${name}-Source.bim`
        ),
        { rootSubject: { name } }
      );
      const targetDb = SnapshotDb.createEmpty(
        IModelTransformerTestUtils.prepareOutputFile(
          "IModelTransformer",
          `${name}-Target.bim`
        ),
        { rootSubject: { name } }
      );
      try {
        const endpointIds = new Set<Id64String>();
        withEditTxn(sourceDb, "insert elements and relationships", (txn) => {
          const modelId = PhysicalModel.insert(
            txn,
            IModel.rootSubjectId,
            "PhysicalModel"
          );
          const categoryId = SpatialCategory.insert(
            txn,
            IModel.dictionaryId,
            "SpatialCategory",
            {}
          );
          const physicalObjectProps: PhysicalElementProps = {
            classFullName: PhysicalObject.classFullName,
            model: modelId,
            category: categoryId,
            code: Code.createEmpty(),
          };
          const sourceId = txn.insertElement(physicalObjectProps);
          const targetWithGuid = txn.insertElement(physicalObjectProps);
          const targetWithoutGuid = txn.insertElement({
            ...physicalObjectProps,
            federationGuid: Guid.empty,
          });
          endpointIds.add(sourceId);
          endpointIds.add(targetWithGuid);
          endpointIds.add(targetWithoutGuid);
          for (const targetId of [targetWithGuid, targetWithoutGuid]) {
            txn.insertRelationship({
              classFullName: GraphicalElement3dRepresentsElement.classFullName,
              sourceId,
              targetId,
            });
          }
        });

        const getFederationGuidFromId = vi.spyOn(
          sourceDb.elements,
          "getFederationGuidFromId"
        );
        const editTxn = createStartedEditTxn(targetDb);
        const transformer = new transformerClass({
          source: sourceDb,
          target: editTxn,
        });
        await transformer.process();
        transformer.dispose();
        editTxn.end();
        // Other transformer code may also look up FederationGuids, so only count lookups of these relationships' endpoints.
        const endpointLookups = new Set(
          getFederationGuidFromId.mock.calls
            .map(([id]) => id)
            .filter((id) => endpointIds.has(id))
        );
        getFederationGuidFromId.mockRestore();

        expect([
          ...targetDb.queryEntityIds({
            from: GraphicalElement3dRepresentsElement.classFullName,
          }),
        ]).to.have.lengthOf(2);
        const aspectIdentifiers: string[] = [];
        for await (const row of targetDb.createQueryReader(
          "SELECT Identifier FROM bis.ExternalSourceAspect WHERE Kind = 'Relationship' ORDER BY Identifier"
        )) {
          aspectIdentifiers.push(row[0]);
        }
        return { aspectIdentifiers, endpointIds, endpointLookups };
      } finally {
        sourceDb.close();
        targetDb.close();
      }
    }

    it("uses the exporter's FederationGuids without looking them up", async () => {
      const { aspectIdentifiers, endpointLookups } =
        await transformRelationships(
          "RelationshipFedGuidsPassed",
          IModelTransformer
        );
      expect(
        aspectIdentifiers,
        "only the relationship to the element without a FederationGuid needs provenance"
      ).to.have.lengthOf(1);
      expect([...endpointLookups]).to.be.empty;
    });

    it("looks up FederationGuids that an override does not pass to super", async () => {
      const passed = await transformRelationships(
        "RelationshipFedGuidsPassedForComparison",
        IModelTransformer
      );
      const dropped = await transformRelationships(
        "RelationshipFedGuidsDropped",
        DroppedArgumentsTransformer
      );
      expect(dropped.aspectIdentifiers).to.deep.equal(passed.aspectIdentifiers);
      expect(dropped.endpointLookups).to.deep.equal(dropped.endpointIds);
    });
  });

  for (const skipPropagateChangesToRootElements of [true, undefined, false]) {
    it(`should ${
      skipPropagateChangesToRootElements === false ? "update" : "not update"
    } root elements when skipPropagateChangesToRootElements is set to ${skipPropagateChangesToRootElements}`, async () => {
      const iModelShared: SnapshotDb =
        IModelTransformerTestUtils.createSharedIModel(outputDir, ["A", "B"]);
      const iModelA: SnapshotDb = IModelTransformerTestUtils.createTeamIModel(
        outputDir,
        "A",
        Point3d.create(0, 0, 0),
        ColorDef.green
      );
      IModelTransformerTestUtils.assertTeamIModelContents(iModelA, "A");
      const iModelExporterA = new IModelExporter(iModelA);

      const subjectId: Id64String = IModelTransformerTestUtils.querySubjectId(
        iModelShared,
        "A"
      );
      const transformerA2SEditTxn = new EditTxn(
        iModelShared,
        "IModelTransformer"
      );
      transformerA2SEditTxn.start();
      const transformerA2S = new IModelTransformer(
        { source: iModelExporterA, target: transformerA2SEditTxn },
        {
          targetScopeElementId: subjectId,
          danglingReferencesBehavior: "ignore",
          skipPropagateChangesToRootElements,
        }
      );
      transformerA2S.context.remapElement(IModel.rootSubjectId, subjectId);
      // Act
      await transformerA2S.process();
      // Assert
      const rootElements = ["0x10", "0xe"];
      rootElements.forEach((rootElementId) => {
        const rootElement = iModelShared.elements.getElement(rootElementId);
        if (
          skipPropagateChangesToRootElements === undefined ||
          skipPropagateChangesToRootElements === true
        ) {
          assert.equal(
            rootElement.parent?.id,
            "0x1",
            `Root element '${rootElementId}' parent should not be remapped to '${rootElement.parent?.id}'.`
          );
        } else {
          assert.equal(
            rootElement.parent?.id,
            subjectId,
            `Root element '${rootElementId}' parent should be remapped to '${rootElement.parent?.id}'.`
          );
        }
      });

      transformerA2SEditTxn.end();
      transformerA2S.dispose();
      iModelA.close();
      iModelShared.close();
    });
  }

  it("IModelTransformer handles generated class nav property cycle", async () => {
    const sourceDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "NavPropCycleSource.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbPath, {
      rootSubject: { name: "GeneratedNavPropReferences" },
    });

    const testSchema1Path = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "TestSchema1.ecschema.xml"
    );
    IModelJsFs.writeFileSync(
      testSchema1Path,
      `<?xml version="1.0" encoding="UTF-8"?>
      <ECSchema schemaName="TestSchema" alias="ts" version="1.0.0" xmlns="http://www.bentley.com/schemas/Bentley.ECXML.3.1">
        <ECSchemaReference name="BisCore" version="01.00" alias="bis"/>
        <ECEntityClass typeName="A" description="an A">
          <BaseClass>bis:DefinitionElement</BaseClass>
          <ECNavigationProperty propertyName="anotherA" relationshipName="AtoA" direction="Forward" displayLabel="Horizontal Alignment" />
        </ECEntityClass>
        <ECRelationshipClass typeName="AtoA" strength="referencing" description="a to a" modifier="sealed">
          <Source multiplicity="(0..*)" roleLabel="refers to" polymorphic="false">
            <Class class="A"/>
          </Source>
          <Target multiplicity="(0..1)" roleLabel="is referenced by" polymorphic="false">
            <Class class="A"/>
          </Target>
        </ECRelationshipClass>
      </ECSchema>`
    );

    await sourceDb.importSchemas([testSchema1Path]);
    withEditTxn(sourceDb, "insertElement", (txn) => {
      const a1Id = txn.insertElement({
        classFullName: "TestSchema:A",
        // will be updated later to include this
        // anotherA: { id: a3Id, relClassName: "TestSchema:AtoA", },
        model: IModelDb.dictionaryId,
        code: Code.createEmpty(),
      });
      const a2Id = txn.insertElement({
        classFullName: "TestSchema:A",
        anotherA: { id: a1Id, relClassName: "TestSchema:AtoA" },
        model: IModelDb.dictionaryId,
        code: Code.createEmpty(),
      } as ElementProps);
      txn.updateElement({
        id: a1Id,
        anotherA: { id: a2Id, relClassName: "TestSchema:AtoA" },
      } as any);
      const a4Id = txn.insertElement({
        classFullName: "TestSchema:A",
        // will be updated later to include this
        // anotherA: { id: a4Id, relClassName: "TestSchema:AtoA", },
        model: IModelDb.dictionaryId,
        code: Code.createEmpty(),
      });
      txn.updateElement({
        id: a4Id,
        anotherA: { id: a4Id, relClassName: "TestSchema:AtoA" },
      } as any);
    });

    const targetDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "NavPropCycleTarget.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbPath, {
      rootSubject: sourceDb.rootSubject,
    });

    const editTxn = new EditTxn(targetDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer({
      source: sourceDb,
      target: editTxn,
    });
    await transformer.processSchemas();
    await transformer.process();
    editTxn.saveChanges();

    await assertIdentityTransformation(sourceDb, targetDb, transformer);

    sourceDb.close();
    targetDb.close();
  });

  it("handle out-of-order references in aspects during consolidations", async () => {
    const sourceDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "AspectCyclicRefs.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbPath, {
      rootSubject: { name: "aspect-cyclic-refs" },
    });

    // as a member of the repository model hierarchy, and not the root subject hierarchy, it will be exported after the element which is inserted later
    const sourceRepositoryId = IModelTransformerTestUtils.insertRepositoryLink(
      sourceDb,
      "anything.dgn",
      "https://test.bentley.com/folder/anything.dgn",
      "DGN"
    );
    const extSrcAspect1Identifier = Guid.empty;
    let elem1Id!: Id64String;
    withEditTxn(sourceDb, "insert test data", (txn) => {
      elem1Id = PhysicalModel.insert(
        txn,
        IModel.rootSubjectId,
        "phys-model-in-target"
      );
      const extSrcAspect1: ExternalSourceAspectProps = {
        classFullName: ExternalSourceAspect.classFullName,
        element: { id: elem1Id },
        kind: ExternalSourceAspect.Kind.Element,
        identifier: extSrcAspect1Identifier, // doesn't matter, any identifier in the hypothetical source
        scope: { id: sourceRepositoryId },
      };
      txn.insertAspect(extSrcAspect1);
    });

    const targetDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "AspectCyclicRefsTarget.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbPath, {
      rootSubject: sourceDb.rootSubject,
    });

    const assertEditTxn = new EditTxn(targetDb, "IModelTransformer");
    assertEditTxn.start();
    const transformer = new AssertOrderTransformer(
      [elem1Id, sourceRepositoryId],
      { source: sourceDb, target: assertEditTxn },
      { includeSourceProvenance: true }
    );

    await transformer.processSchemas();
    await transformer.process();

    const elem1InTargetId = transformer.context.findTargetElementId(elem1Id);
    const elem1AspectsInTarget = targetDb.elements.getAspects(elem1InTargetId);
    expect(elem1AspectsInTarget).to.have.lengthOf(1);

    const extSrcAspect1InTarget = elem1AspectsInTarget[0];
    assert(extSrcAspect1InTarget instanceof ExternalSourceAspect);
    expect(extSrcAspect1InTarget.identifier).to.equal(extSrcAspect1Identifier);

    const sourceRepositoryInTargetId =
      transformer.context.findTargetElementId(sourceRepositoryId);
    expect(extSrcAspect1InTarget?.scope?.id).to.equal(
      sourceRepositoryInTargetId
    );

    sourceDb.close();
    targetDb.close();
  });

  it("returns ids in order when exporting multiple ElementMultiAspect of multiple classes", async () => {
    const sourceDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "AspectIdOrderSrc.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: { name: "AspectIdOrderSource" },
    });
    await TransformerExtensiveTestScenario.prepareDb(sourceDb);
    let physicalObj1InSourceId!: Id64String;
    withEditTxn(sourceDb, "insert test data", (txn) => {
      const spatialCategoryId = SpatialCategory.insert(
        txn,
        IModel.dictionaryId,
        "SpatialCategory",
        {
          color: ColorDef.green.toJSON(),
        }
      );
      const physicalModelId = PhysicalModel.insert(
        txn,
        IModel.rootSubjectId,
        "phys-model"
      );
      physicalObj1InSourceId = txn.insertElement({
        classFullName: PhysicalObject.classFullName,
        model: physicalModelId,
        category: spatialCategoryId,
        code: Code.createEmpty(),
        userLabel: "PhysicalObject1",
        geom: TestUtils.IModelTestUtils.createBox(
          Point3d.create(1, 1, 1),
          spatialCategoryId
        ),
        placement: {
          origin: Point3d.create(1, 1, 1),
          angles: YawPitchRollAngles.createDegrees(0, 0, 0),
        },
      } as PhysicalElementProps);
      txn.insertAspect({
        classFullName: "ExtensiveTestScenario:AdditionalMultiAspect",
        element: new ElementOwnsMultiAspects(physicalObj1InSourceId),
        value: "1",
      } as ElementAspectProps);
      txn.insertAspect({
        classFullName: "ExtensiveTestScenario:SourceMultiAspect",
        element: new ElementOwnsMultiAspects(physicalObj1InSourceId),
        commonDouble: 2.2,
        commonString: "2",
        commonLong: physicalObj1InSourceId,
        sourceDouble: 22.2,
        sourceString: "2",
        sourceLong: physicalObj1InSourceId,
        sourceGuid: Guid.createValue(),
        extraString: "2",
      } as ElementAspectProps);
      txn.insertAspect({
        classFullName: "ExtensiveTestScenario:AdditionalMultiAspect",
        element: new ElementOwnsMultiAspects(physicalObj1InSourceId),
        value: "3",
      } as ElementAspectProps);
    });

    const targetDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "AspectIdOrderTarget.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbFile, {
      rootSubject: { name: "AspectIdOrderTarget" },
    });
    await TransformerExtensiveTestScenario.prepareDb(targetDb);

    const aspectEditTxn = new EditTxn(targetDb, "IModelTransformer");
    aspectEditTxn.start();
    const importer = new AspectTrackingImporter(aspectEditTxn);
    const transformer = new AspectTrackingTransformer({
      source: sourceDb,
      target: importer,
    });
    assert.isTrue(transformer.context.isBetweenIModels);
    await transformer.process();
    transformer.dispose();

    const physicalObj1InTargetId = IModelTransformerTestUtils.queryByUserLabel(
      targetDb,
      "PhysicalObject1"
    );
    assert(physicalObj1InSourceId !== Id64.invalid);
    assert(physicalObj1InTargetId !== Id64.invalid);

    const exportedAspectSources = transformer.exportedAspectIdsByElement.get(
      physicalObj1InSourceId
    );
    const importedAspectTargetIds = importer.importedAspectIdsByElement.get(
      physicalObj1InTargetId
    );
    assert(exportedAspectSources !== undefined);
    assert(importedAspectTargetIds !== undefined);
    assert(exportedAspectSources.length === importedAspectTargetIds.length);

    // confirm the assumption that there are multiple aspect classes and their instances are not consecutive
    expect(
      exportedAspectSources[0].classFullName !==
        exportedAspectSources[1].classFullName &&
        exportedAspectSources[1].classFullName !==
          exportedAspectSources[2].classFullName &&
        exportedAspectSources[0].classFullName ===
          exportedAspectSources[2].classFullName
    );

    for (let i = 0; i < exportedAspectSources.length; ++i) {
      const sourceId = exportedAspectSources[i].id;
      const targetId = importedAspectTargetIds[i];
      const mappedTarget = transformer.context.findTargetAspectId(sourceId);
      assert(mappedTarget !== Id64.invalid);
      const indexInResult = importedAspectTargetIds.findIndex(
        (id) => id === mappedTarget
      );
      assert(
        mappedTarget === targetId,
        `aspect ${i} (${sourceId} in source, ${mappedTarget} in target) but got ${targetId} and the expected id was at index ${indexInResult}`
      );
    }
  });

  it("handles nested schema references during schema export", async () => {
    const sourceDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "NestedSchemaOrderSrc.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: { name: "NestedSchemaOrderSrc" },
    });

    const testSchema1 = `
      <?xml version="1.0" encoding="UTF-8"?>
      <ECSchema schemaName="TestSchema1" alias="ts1" version="01.00" xmlns="http://www.bentley.com/schemas/Bentley.ECXML.3.1">
        <ECSchemaReference name="Units" version="01.00.05" alias="u"/>
      </ECSchema>`;

    const testSchema2 = `
      <?xml version="1.0" encoding="UTF-8"?>
      <ECSchema schemaName="TestSchema2" alias="ts2" version="01.00" xmlns="http://www.bentley.com/schemas/Bentley.ECXML.3.1">
          <ECSchemaReference name="TestSchema1" version="01.00" alias="ts1"/>
          <ECSchemaReference name="BisCore" version="01.00" alias="bis"/>
          <ECEntityClass typeName="TestElement">
            <BaseClass>bis:PhysicalElement</BaseClass>
            <ECProperty propertyName="MyProp1" typeName="string"/>
          </ECEntityClass>
      </ECSchema>`;

    await sourceDb.importSchemaStrings([testSchema1, testSchema2]);

    const targetDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "NestedSchemaRefs.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbFile, {
      rootSubject: { name: "NestedSchemaRefsTarget" },
    });

    const editTxn = new EditTxn(targetDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer({
      source: sourceDb,
      target: editTxn,
    });
    assert.isTrue(transformer.context.isBetweenIModels);
    // Let the operation throw directly so failures retain their full error messages.
    await transformer.processSchemas();
    transformer.dispose();
  });

  it("handles unknown new schema references in biscore", async () => {
    const sourceDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "UnknownBisCoreNewSchemaRef.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: { name: "UnknownBisCoreNewSchemaRef" },
    });

    const biscoreVersion = sourceDb.querySchemaVersion("BisCore");
    assert(biscoreVersion !== undefined);
    const fakeSchemaVersion = "1.0.99";
    expect(Semver.lt(biscoreVersion, fakeSchemaVersion)).to.be.true;

    const biscoreText = await SchemaTestUtils.schemaToXmlString(
      "BisCore",
      sourceDb
    );
    assert(biscoreText !== undefined);

    const fakeBisCoreUpdateText = biscoreText
      .replace(
        /(<ECSchema .*?>)/,
        '$1 <ECSchemaReference name="NewRef" version="01.00.00" alias="nr"/>'
      )
      .replace(/(?<=alias="bis" version=")[^"]*(?=")/, fakeSchemaVersion);
    // console.log(fakeBisCoreUpdateText.slice(0, 2000));

    const newReffedSchema = `<?xml version="1.0" encoding="UTF-8"?>
      <ECSchema schemaName="NewRef" alias="nr" version="01.00.00" xmlns="http://www.bentley.com/schemas/Bentley.ECXML.3.1">
        <ECSchemaReference name="units" version="01.00" alias="u"/>
      </ECSchema>
    `;

    await sourceDb.importSchemaStrings([
      newReffedSchema,
      fakeBisCoreUpdateText,
    ]);

    const targetDb1File = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "UnknownBisCoreNewSchemaRefTarget1.bim"
    );
    const targetDb1 = SnapshotDb.createEmpty(targetDb1File, {
      rootSubject: { name: "UnknownBisCoreNewSchemaRefTarget1" },
    });

    const editTxn = new EditTxn(targetDb1, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer({
      source: sourceDb,
      target: editTxn,
    });
    expect(transformer.exporter.wantSystemSchemas).to.be.true;
    await transformer.processSchemas();
    transformer.dispose();

    const targetDb2File = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "UnknownBisCoreNewSchemaRefTarget2.bim"
    );
    const targetDb2 = SnapshotDb.createEmpty(targetDb2File, {
      rootSubject: { name: "UnknownBisCoreNewSchemaRefTarget2" },
    });

    const noSystemSchemasExporter = new IModelExporter(sourceDb);
    noSystemSchemasExporter.wantSystemSchemas = false;
    const noSystemSchemasEditTxn = new EditTxn(targetDb2, "IModelTransformer");
    noSystemSchemasEditTxn.start();
    const noSystemSchemasTransformer = new IModelTransformer({
      source: noSystemSchemasExporter,
      target: noSystemSchemasEditTxn,
    });
    expect(noSystemSchemasExporter.wantSystemSchemas).to.be.false;
    expect(noSystemSchemasTransformer.exporter.wantSystemSchemas).to.be.false;
    await noSystemSchemasTransformer.processSchemas();
    noSystemSchemasTransformer.dispose();
  });

  it("transform iModels with profile upgrade", async () => {
    const oldDbPath = TestUtils.IModelTestUtils.resolveAssetFile(
      "CompatibilityTestSeed.bim"
    );
    const oldDb = SnapshotDb.openFile(oldDbPath);

    const newDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "ProfileTests-New.bim"
    );
    let newDb = SnapshotDb.createFrom(oldDb, newDbPath);
    newDb.close();
    setToStandalone(newDbPath);
    StandaloneDb.upgradeStandaloneSchemas(newDbPath);
    newDb = SnapshotDb.openFile(newDbPath);

    const bisCoreVersionInOld = oldDb.querySchemaVersion("BisCore")!;
    const bisCoreVersionInNew = newDb.querySchemaVersion("BisCore")!;
    assert(
      Semver.lt(
        Schema.toSemverString(bisCoreVersionInOld),
        Schema.toSemverString(bisCoreVersionInNew)
      ),
      `The 'old' database with biscore version ${bisCoreVersionInOld} was not less than the 'new' database biscore of ${bisCoreVersionInNew}`
    );

    const oldDbProfileIsOlder =
      cmpProfileVersion(getProfileVersion(oldDb), getProfileVersion(newDb)) ===
      -1;
    assert(
      oldDbProfileIsOlder,
      "The 'old' database unexpectedly did not have an older profile version"
    );

    const sourceDbs = [oldDb, newDb];
    const targetSeeds = [oldDb, newDb];
    const doUpgradeVariants = [true, false];

    const targetDbPath = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "ProfileTests-Target.bim"
    );

    const expectedFailureCases = [
      { sourceDb: newDb, targetSeed: oldDb, doUpgrade: false },
    ] as const;

    for (const sourceDb of sourceDbs)
      for (const targetSeed of targetSeeds)
        for (const doUpgrade of doUpgradeVariants) {
          if (IModelJsFs.existsSync(targetDbPath))
            IModelJsFs.unlinkSync(targetDbPath);

          let targetDb: IModelDb = SnapshotDb.createFrom(
            targetSeed,
            targetDbPath
          );
          targetDb.close();
          setToStandalone(targetDbPath);
          if (doUpgrade) StandaloneDb.upgradeStandaloneSchemas(targetDbPath);
          targetDb = StandaloneDb.openFile(targetDbPath);

          const editTxn = new EditTxn(targetDb, "IModelTransformer");
          editTxn.start();
          const transformer = new IModelTransformer({
            source: sourceDb,
            target: editTxn,
          });
          try {
            await transformer.processSchemas();
          } catch (err) {
            const wasExpected = expectedFailureCases.find(
              (c) =>
                c.sourceDb.pathName === sourceDb.pathName &&
                c.targetSeed.pathName === targetSeed.pathName &&
                c.doUpgrade === doUpgrade
            );
            if (!wasExpected) {
              // eslint-disable-next-line no-console
              console.log(
                [
                  "Unexpected failure:",
                  `sourceDb: ${sourceDb.pathName}`,
                  `targetSeed: ${targetSeed.pathName}`,
                  `doUpgrade: ${doUpgrade}`,
                ].join("\n")
              );
              throw err;
            }
          }

          transformer.dispose();
          targetDb.close();
        }

    oldDb.close();
    newDb.close();
  });

  it("transforms code values with non standard space characters", async () => {
    const sourceDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "CodeValNbspSrc.bim"
    );
    let sourceDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: { name: "CodeValNbspSrc" },
    });

    const nbsp = "\xa0";
    let spatialCategId!: Id64String;
    let physModelId!: Id64String;
    let physObjectId!: Id64String;
    withEditTxn(sourceDb, "insert test data", (txn) => {
      spatialCategId = SpatialCategory.insert(
        txn,
        IModelDb.dictionaryId,
        `SpatialCategory${nbsp}`,
        {}
      );
      physModelId = PhysicalModel.insert(
        txn,
        IModelDb.rootSubjectId,
        `PhysicalModel${nbsp}`
      );

      const physObjectProps: PhysicalElementProps = {
        classFullName: PhysicalObject.classFullName,
        model: physModelId,
        category: spatialCategId,
        code: new Code({
          scope: "0x1",
          spec: "0x1",
          value: `PhysicalObject${nbsp}`,
        }),
        userLabel: `PhysicalObject${nbsp}`,
        geom: IModelTransformerTestUtils.createBox(Point3d.create(1, 1, 1)),
        placement: Placement3d.fromJSON({ origin: { x: 0 }, angles: {} }),
      };
      physObjectId = txn.insertElement(physObjectProps);
    });
    const subCategId = Id64.fromUint32Pair(parseInt(spatialCategId, 16) + 1, 0);

    expect(sourceDb.elements.getElement(spatialCategId).code.value).to.equal(
      "SpatialCategory"
    );
    expect(sourceDb.elements.getElement(subCategId).code.value).to.equal(
      "SpatialCategory"
    );
    expect(sourceDb.elements.getElement(physModelId).code.value).to.equal(
      "PhysicalModel"
    );
    expect(sourceDb.elements.getElement(physObjectId).code.value).to.equal(
      "PhysicalObject"
    );

    const addNonBreakingSpaceToCodeValue = (
      db: IModelDb,
      initialCodeValue: string
    ) =>
      db.withSqliteStatement(
        `UPDATE bis_Element SET CodeValue='${initialCodeValue}${nbsp}' WHERE CodeValue='${initialCodeValue}'`,
        (s) => {
          let result: DbResult;
          while ((result = s.step()) === DbResult.BE_SQLITE_ROW) {}
          assert(result === DbResult.BE_SQLITE_DONE);
        }
      );

    withEditTxn(sourceDb, "add nbsp to code values", () => {
      for (const label of [
        "SpatialCategory",
        "PhysicalModel",
        "PhysicalObject",
      ])
        addNonBreakingSpaceToCodeValue(sourceDb, label);
    });

    const getCodeValRawSqlite = (
      db: IModelDb,
      args: { initialVal: string; expected: string; expectedMatchCount: number }
    ) => {
      db.withSqliteStatement(
        `SELECT CodeValue FROM bis_Element WHERE CodeValue LIKE '${args.initialVal}%'`,
        (stmt) => {
          let rows = 0;
          for (const { codeValue } of stmt) {
            rows++;
            expect(codeValue).to.equal(args.expected);
          }
          expect(rows).to.equal(args.expectedMatchCount);
        }
      );
    };

    const getCodeValEcSql = async (
      db: IModelDb,
      args: { initialVal: string; expected: string; expectedMatchCount: number }
    ) => {
      let rows = 0;
      for await (const row of db.createQueryReader(
        `SELECT CodeValue FROM bis.Element WHERE CodeValue LIKE '${args.initialVal}%'`,
        undefined,
        { usePrimaryConn: true }
      )) {
        rows++;
        expect(row.codeValue).to.equal(args.expected);
      }
      expect(rows).to.equal(args.expectedMatchCount);
    };

    for (const [initialVal, expectedMatchCount] of [
      ["SpatialCategory", 2],
      ["PhysicalModel", 1],
      ["PhysicalObject", 1],
    ] as const) {
      getCodeValRawSqlite(sourceDb, {
        initialVal,
        expected: `${initialVal}${nbsp}`,
        expectedMatchCount,
      });
      await getCodeValEcSql(sourceDb, {
        initialVal,
        expected: `${initialVal}${nbsp}`,
        expectedMatchCount,
      });
    }
    sourceDb.close();
    sourceDb = SnapshotDb.openFile(sourceDbFile);

    for (const [initialVal, expectedMatchCount] of [
      ["SpatialCategory", 2],
      ["PhysicalModel", 1],
      ["PhysicalObject", 1],
    ] as const) {
      getCodeValRawSqlite(sourceDb, {
        initialVal,
        expected: `${initialVal}${nbsp}`,
        expectedMatchCount,
      });
      await getCodeValEcSql(sourceDb, {
        initialVal,
        expected: `${initialVal}${nbsp}`,
        expectedMatchCount,
      });
    }

    const targetDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "CoreNewSchemaRefTarget.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbFile, {
      rootSubject: { name: "CodeValNbspTarget" },
    });

    const editTxn = new EditTxn(targetDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer({
      source: sourceDb,
      target: editTxn,
    });
    await transformer.process();

    const spatialCategoryInTargetId =
      transformer.context.findTargetElementId(spatialCategId);
    const subCategoryInTargetId =
      transformer.context.findTargetElementId(subCategId);
    const physModelInTargetId =
      transformer.context.findTargetElementId(physModelId);
    const physObjectInTargetId =
      transformer.context.findTargetElementId(physObjectId);

    expect(
      targetDb.elements.getElement(spatialCategoryInTargetId).code.value
    ).to.equal("SpatialCategory");
    expect(
      targetDb.elements.getElement(subCategoryInTargetId).code.value
    ).to.equal("SpatialCategory");
    expect(
      targetDb.elements.getElement(physModelInTargetId).code.value
    ).to.equal("PhysicalModel");
    expect(
      targetDb.elements.getElement(physObjectInTargetId).code.value
    ).to.equal("PhysicalObject");

    for (const [initialVal, expectedMatchCount] of [
      ["SpatialCategory", 2],
      ["PhysicalModel", 1],
      ["PhysicalObject", 1],
    ] as const) {
      const expected = `${initialVal}${nbsp}`;
      getCodeValRawSqlite(targetDb, {
        initialVal,
        expected,
        expectedMatchCount,
      });
      await getCodeValEcSql(targetDb, {
        initialVal,
        expected,
        expectedMatchCount,
      });
    }

    transformer.dispose();
    sourceDb.close();
    targetDb.close();
  });

  it("should not change code scope to root subject when code spec type is Repository", async () => {
    const sourceDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "source-with-bad-CodeScopes.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: { name: "Separate Models" },
    });
    let element11!: Id64String;
    let element12!: Id64String;
    let element21!: Id64String;
    let element22!: Id64String;
    withEditTxn(sourceDb, "insert test data", (txn) => {
      const codeSpec = CodeSpec.create(
        sourceDb,
        "Test CodeSpec",
        CodeScopeSpec.Type.Repository,
        CodeScopeSpec.ScopeRequirement.ElementId
      );
      const codeSpecId = sourceDb.codeSpecs.insert(txn, codeSpec);
      const category = SpatialCategory.insert(
        txn,
        IModel.dictionaryId,
        "TestCategory",
        {}
      );
      const subject = Subject.insert(
        txn,
        IModel.rootSubjectId,
        "Clashing Codes Container"
      );
      const model1 = PhysicalModel.insert(txn, subject, "Model 1");
      const model2 = PhysicalModel.insert(txn, subject, "Model 2");
      element11 = txn.insertElement({
        category,
        classFullName: PhysicalObject.classFullName,
        code: new Code({
          scope: model1,
          spec: codeSpecId,
          value: "Clashing code",
        }),
        model: model1,
      } as PhysicalElementProps);
      element12 = txn.insertElement({
        category,
        classFullName: PhysicalObject.classFullName,
        code: new Code({
          scope: model1,
          spec: codeSpecId,
          value: "Element 1.2",
        }),
        model: model1,
        parent: new ElementOwnsChildElements(element11),
      } as PhysicalElementProps);
      element21 = txn.insertElement({
        category,
        classFullName: PhysicalObject.classFullName,
        code: new Code({
          scope: model2,
          spec: codeSpecId,
          value: "Clashing code",
        }),
        model: model2,
      } as PhysicalElementProps);
      element22 = txn.insertElement({
        category,
        classFullName: PhysicalObject.classFullName,
        code: new Code({
          scope: model2,
          spec: codeSpecId,
          value: "Element 2.2",
        }),
        model: model2,
        parent: new ElementOwnsChildElements(element21),
      } as PhysicalElementProps);
    });

    const targetDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "target-combined-model.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbFile, {
      rootSubject: { name: "Combined Model" },
    });

    const editTxn = new EditTxn(targetDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer({
      source: sourceDb,
      target: editTxn,
    });
    await transformer.process();
    editTxn.saveChanges();

    const targetElement11 = targetDb.elements.getElement(
      transformer.context.findTargetElementId(element11)
    );
    const targetElement12 = targetDb.elements.getElement(
      transformer.context.findTargetElementId(element12)
    );
    const targetElement21 = targetDb.elements.getElement(
      transformer.context.findTargetElementId(element21)
    );
    const targetElement22 = targetDb.elements.getElement(
      transformer.context.findTargetElementId(element22)
    );

    assert.notEqual(targetElement11.code.scope, IModel.rootSubjectId);
    assert.notEqual(targetElement12.code.scope, IModel.rootSubjectId);
    assert.notEqual(targetElement21.code.scope, IModel.rootSubjectId);
    assert.notEqual(targetElement22.code.scope, IModel.rootSubjectId);

    transformer.dispose();
    sourceDb.close();
    targetDb.close();
  });

  it("handles long schema names and references to them", async function () {
    const longSchema1Name = `ThisSchemaIs${"Long".repeat(100)}`;
    assert(Buffer.from(longSchema1Name).byteLength > 255);
    const longSchema2Name = `${longSchema1Name}ButEndsDifferently`;

    if (process.platform !== "win32") {
      // windows has no bound on path segment (file name) length, (it does have a bound on total path length),
      // so we don't expect this to throw only on Mac/Linux where 255 byte limit is common
      expect(() => fs.writeFileSync(longSchema1Name, "")).to.throw(/too long/);
    }

    const sourceDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "LongSchemaRef.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: { name: "UnknownBisCoreNewSchemaRef" },
    });

    const longSchema1 = `<?xml version="1.0" encoding="UTF-8"?>
      <ECSchema schemaName="${longSchema1Name}" alias="ls" version="01.00.00" xmlns="http://www.bentley.com/schemas/Bentley.ECXML.3.1">
        <ECSchemaReference name="units" version="01.00" alias="u"/>
      </ECSchema>
    `;

    const longSchema2 = `<?xml version="1.0" encoding="UTF-8"?>
      <ECSchema schemaName="${longSchema2Name}" alias="ls2" version="01.00.00" xmlns="http://www.bentley.com/schemas/Bentley.ECXML.3.1">
        <ECSchemaReference name="units" version="01.00" alias="u"/>
      </ECSchema>
    `;

    const reffingSchemaName = "Reffing";
    const reffingSchema = `<?xml version="1.0" encoding="UTF-8"?>
      <ECSchema schemaName="${reffingSchemaName}" alias="refg" version="01.00.00" xmlns="http://www.bentley.com/schemas/Bentley.ECXML.3.1">
        <ECSchemaReference name="${longSchema1Name}" version="01.00" alias="ls" />
        <ECSchemaReference name="${longSchema2Name}" version="01.00" alias="ls2" />
      </ECSchema>
    `;

    await sourceDb.importSchemaStrings([
      longSchema1,
      longSchema2,
      reffingSchema,
    ]);

    const targetDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "LongSchemaRefTarget.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbFile, {
      rootSubject: { name: "LongSchemaRefTarget" },
    });

    const exportedSchemaPaths: string[] = [];
    let outOfOrderExportedSchemas: string[];

    class TrackSchemaExportsTransformer extends IModelTransformer {
      public constructor(source: IModelDb, target: IModelDb) {
        const editTxn = new EditTxn(target, "IModelTransformer");
        editTxn.start();
        super({
          source: new IModelExporter(source),
          target: editTxn,
        });
      }
      public override async onExportSchema(schema: ECSchemaMetaData.Schema) {
        const exportResult = await super.onExportSchema(schema);
        assert(exportResult?.schemaPath); // IModelTransformer guarantees that it returns a valid schemaPath, the type is wide for subclasses
        exportedSchemaPaths.push(exportResult.schemaPath);
        if (exportedSchemaPaths.length === 4) {
          const reffingSchemaFile = path.join(
            this["_schemaExportDir"],
            `${reffingSchemaName}.ecschema.xml`
          );
          assert(
            exportedSchemaPaths.includes(reffingSchemaFile),
            `Expected ${reffingSchemaFile} in ${exportedSchemaPaths}`
          );
          // Force import references out of order so the schema locator must find references that have not been imported yet.
          outOfOrderExportedSchemas = [
            reffingSchemaFile,
            ...exportedSchemaPaths.filter((s) => s !== reffingSchemaFile),
          ];
        }
        return exportResult;
      }
    }

    const transformer = new TrackSchemaExportsTransformer(sourceDb, targetDb);

    try {
      // force import references out of order to make sure we hit an issue if schema locator can't find things
      vi.spyOn(IModelJsFs, "readdirSync").mockImplementation(() =>
        outOfOrderExportedSchemas.map((s) => path.basename(s))
      );
      await transformer.processSchemas();
      expect(targetDb.querySchemaVersion(longSchema1Name)).not.to.be.undefined;
      expect(targetDb.querySchemaVersion(longSchema2Name)).not.to.be.undefined;
    } finally {
      sourceDb.close();
      targetDb.close();
      transformer.dispose();
      vi.restoreAllMocks();
    }
  });

  it("should transform correctly when some elements are not exported", async () => {
    // create source iModel
    const sourceDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "TransformWithSkippedElements-Source.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: { name: "TransformWithSkippedElements-Source" },
    });
    const customSchema = `<?xml version="1.0" encoding="UTF-8"?>
    <ECSchema schemaName="CustomSchema" alias="cs" version="01.00.00" xmlns="http://www.bentley.com/schemas/Bentley.ECXML.3.1" description="Custom schema to test optional reference handling when referenced elements are not exported">
      <ECSchemaReference name="BisCore" version="01.00.04" alias="bis"/>
      <ECEntityClass typeName="CustomPhysicalElement" modifier="Sealed" description="For testing optional navigational properties to skipped elements">
        <BaseClass>bis:PhysicalElement</BaseClass>
        <ECNavigationProperty propertyName="ReferencedElement" relationshipName="CustomNavigationalPropertyRelationship" direction="Forward" description="Navigational property to other CustomPhysicalElement"/>
      </ECEntityClass>
      <ECRelationshipClass typeName="CustomNavigationalPropertyRelationship" strength="referencing" modifier="None">
        <Source multiplicity="(0..*)" roleLabel="uses" polymorphic="true">
            <Class class="CustomPhysicalElement" />
        </Source>
        <Target multiplicity="(0..1)" roleLabel="is used by" polymorphic="true">
            <Class class="CustomPhysicalElement"/>
        </Target>
      </ECRelationshipClass>
    </ECSchema>
    `;
    await sourceDb.importSchemaStrings([customSchema]);
    let sourceCategoryId!: Id64String;
    let sourceModelId!: Id64String;
    let sourceReferencedElementId!: Id64String;
    withEditTxn(sourceDb, "insert test data", (txn) => {
      sourceCategoryId = SpatialCategory.insert(
        txn,
        IModel.dictionaryId,
        "SpatialCategory",
        {
          color: ColorDef.blue.toJSON(),
        }
      );
      sourceModelId = PhysicalModel.insert(
        txn,
        IModel.rootSubjectId,
        "PhysicalModel"
      );
      sourceReferencedElementId = txn.insertElement({
        classFullName: "CustomSchema:CustomPhysicalElement",
        category: sourceCategoryId,
        code: Code.createEmpty(),
        userLabel: "Referenced Element",
        model: sourceModelId,
      } as PhysicalElementProps);
    });
    const defaultSourceReferencerElementProps = {
      classFullName: "CustomSchema:CustomPhysicalElement",
      category: sourceCategoryId,
      code: Code.createEmpty(),
      model: sourceModelId,
      referencedElement: {
        id: sourceReferencedElementId,
        relClassName: "CustomSchema:CustomNavigationalPropertyRelationship",
      },
    };

    withEditTxn(sourceDb, "insertElement", (txn) => {
      for (let i = 0; i < 10; ++i) {
        txn.insertElement({
          ...defaultSourceReferencerElementProps,
          userLabel: `Referencer ${i}`,
        });
      }
    });

    // create target iModel
    const targetDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "TransformWithSkippedElements-Target.bim"
    );
    const targetDb = StandaloneDb.createEmpty(targetDbFile, {
      rootSubject: { name: "TransformWithSkippedElements-Target" },
    });

    class SkipElementTransformer extends IModelTransformer {
      public skippedElement = Id64.invalid;

      public override async shouldExportElement(
        sourceElement: Element
      ): Promise<boolean> {
        return this.skippedElement !== sourceElement.id;
      }
    }

    const skipEditTxn = new EditTxn(targetDb, "IModelTransformer");
    skipEditTxn.start();
    const transformer = new SkipElementTransformer({
      source: sourceDb,
      target: skipEditTxn,
    });
    transformer.skippedElement = sourceReferencedElementId;
    await transformer.processSchemas();
    await transformer.process();
    skipEditTxn.saveChanges();
    const sql =
      "SELECT ReferencedElement.Id FROM CustomSchema:CustomPhysicalElement WHERE UserLabel LIKE '%Referencer%'";
    for await (const row of targetDb.createQueryReader(sql)) {
      assert(row[0] === null || row[0] === undefined);
    }
  });

  it("should transform all aspects", async () => {
    // arrange
    // prepare source
    const sourceDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "ElementAspectProcessing.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: { name: "ElementAspectProcessing" },
    });
    const elements = withEditTxn(sourceDb, "insert test data", (txn) => [
      Subject.insert(txn, IModel.rootSubjectId, "Subject1"),
      Subject.insert(txn, IModel.rootSubjectId, "Subject2"),
    ]);

    // 10 aspects in total (5 per element)
    withEditTxn(sourceDb, "insertAspect", (txn) => {
      elements.forEach((element) => {
        for (let i = 0; i < 5; ++i) {
          const aspectProps: ExternalSourceAspectProps = {
            classFullName: ExternalSourceAspect.classFullName,
            element: new ElementOwnsExternalSourceAspects(element),
            identifier: `${i}`,
            kind: "Element",
            scope: {
              id: IModel.rootSubjectId,
              relClassName: "BisCore:ElementScopesExternalSourceIdentifier",
            },
          };
          txn.insertAspect(aspectProps);
        }
      });
    });

    // create target iModel
    const targetDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "ElementAspectProcessing-Target.bim"
    );
    const targetDb = StandaloneDb.createEmpty(targetDbFile, {
      rootSubject: { name: "ElementAspectProcessing-Target" },
    });

    const exporter = new IModelExporter(sourceDb);
    const editTxn = new EditTxn(targetDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer(
      { source: exporter, target: editTxn },
      {
        includeSourceProvenance: true,
      }
    );

    // act
    await transformer.process();
    editTxn.saveChanges();

    // assert
    const numSourceSubjectIds = await count(sourceDb, Subject.classFullName);
    const elementIds = targetDb.queryEntityIds({ from: Subject.classFullName });

    expect(elementIds.size).to.be.equal(numSourceSubjectIds);
    elementIds.forEach((elementId) => {
      if (elementId === IModel.rootSubjectId) {
        return;
      }
      const targetAspects = targetDb.elements.getAspects(
        elementId,
        ExternalSourceAspect.classFullName
      );
      const sourceAspects = sourceDb.elements.getAspects(
        elementId,
        ExternalSourceAspect.classFullName
      );
      expect(targetAspects.length).to.be.equal(sourceAspects.length);
    });
  });

  it("should export all aspects when schema and aspect class names use SQLite reserved keywords", async (ctx) => {
    // Before 5.16, the native aspect insert doesn't escape reserved-keyword class names, so the source aspects can't be created.
    if (Semver.lt(coreBackendPkgJson.version, "5.16.0")) ctx.skip();
    // arrange
    // prepare source
    const sourceDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "ElementAspectProcessingWithReservedSQLiteKeyword.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: {
        name: "ElementAspectProcessingWithReservedSQLiteKeyword",
      },
    });
    const elements = withEditTxn(sourceDb, "insert test data", (txn) => [
      Subject.insert(txn, IModel.rootSubjectId, "Subject1"),
      Subject.insert(txn, IModel.rootSubjectId, "Subject2"),
    ]);
    const customSchema = `<?xml version="1.0" encoding="UTF-8"?>
    <ECSchema schemaName="SELECT" alias="cs" version="01.00.00" xmlns="http://www.bentley.com/schemas/Bentley.ECXML.3.1" description="Custom schema to test aspect class which has SQLite reserved keyword as its name">
      <ECSchemaReference name="BisCore" version="01.00.04" alias="bis"/>
      <ECEntityClass typeName="JOIN" modifier="Sealed" description="Aspect class with SQLite reserved keyword">
        <BaseClass>bis:ElementMultiAspect</BaseClass>
      </ECEntityClass>
    </ECSchema>
    `;
    await sourceDb.importSchemaStrings([customSchema]);

    // 10 aspects in total (5 per element)
    withEditTxn(sourceDb, "insertAspect", (txn) => {
      elements.forEach((element) => {
        for (let i = 0; i < 5; ++i) {
          const aspectProps: ElementAspectProps = {
            classFullName: "SELECT:JOIN",
            element: new ElementOwnsMultiAspects(element),
          };
          txn.insertAspect(aspectProps);
        }
      });
    });

    // Core reads aspects by unescaped class name, so the importer can't yet read these aspects from a target that has the class.
    const exportedCounts = new Map<Id64String, number>();
    const exporter = new IModelExporter(sourceDb);
    exporter.registerHandler(
      new (class extends IModelExportHandler {
        public override async onExportElementMultiAspects(
          aspects: ElementMultiAspect[]
        ): Promise<void> {
          for (const aspect of aspects) {
            if (aspect.classFullName !== "SELECT:JOIN") continue;
            const ownerId = aspect.element.id;
            exportedCounts.set(ownerId, (exportedCounts.get(ownerId) ?? 0) + 1);
          }
        }
      })()
    );

    // act
    await exporter.exportAll();

    // assert
    expect(Object.fromEntries(exportedCounts)).to.deep.equal(
      Object.fromEntries(elements.map((id) => [id, 5]))
    );
    sourceDb.close();
  });

  it("should remap textures in target iModel", async (ctx) => {
    const atleastInItjs4x = Semver.gte(coreBackendPkgJson.version, "4.0.0");
    if (!atleastInItjs4x) ctx.skip();

    // create source iModel
    const sourceDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "Transform3d-Source.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: { name: "Transform3d-Source" },
    });
    let categoryId!: Id64String;
    let sourceModelId!: Id64String;
    let renderMaterialBothImgsId!: Id64String;
    let texture1Id!: Id64String;
    let texture2Id!: Id64String;
    withEditTxn(sourceDb, "insert test data", (txn) => {
      categoryId = SpatialCategory.insert(
        txn,
        IModel.dictionaryId,
        "SpatialCategory",
        {
          color: ColorDef.green.toJSON(),
        }
      );
      sourceModelId = PhysicalModel.insert(
        txn,
        IModel.rootSubjectId,
        "Physical"
      );
      renderMaterialBothImgsId = RenderMaterialElement.insert(
        txn,
        IModel.dictionaryId,
        "TextureMaterialBothImgs",
        {
          paletteName: "something",
        }
      );
      texture1Id = Texture.insertTexture(
        txn,
        IModel.dictionaryId,
        "Texture1",
        ImageSourceFormat.Png,
        TestUtils.samplePngTexture.base64,
        "texture 1"
      );
      texture2Id = Texture.insertTexture(
        txn,
        IModel.dictionaryId,
        "Texture2",
        ImageSourceFormat.Png,
        TestUtils.samplePngTexture.base64,
        "texture 2"
      );
    });
    const category = sourceDb.elements.getElement<SpatialCategory>(categoryId);

    const renderMaterialBothImgs =
      sourceDb.elements.getElement<RenderMaterialElement>(
        renderMaterialBothImgsId
      );
    // update the texture id into the model so that they are processed out of order (material exported before texture)
    if (
      renderMaterialBothImgs.jsonProperties.materialAssets.renderMaterial
        .Map === undefined
    )
      renderMaterialBothImgs.jsonProperties.materialAssets.renderMaterial.Map =
        {};
    if (
      renderMaterialBothImgs.jsonProperties.materialAssets.renderMaterial.Map
        .Pattern === undefined
    )
      renderMaterialBothImgs.jsonProperties.materialAssets.renderMaterial.Map.Pattern =
        {};
    if (
      renderMaterialBothImgs.jsonProperties.materialAssets.renderMaterial.Map
        .Normal === undefined
    )
      renderMaterialBothImgs.jsonProperties.materialAssets.renderMaterial.Map.Normal =
        {};
    renderMaterialBothImgs.jsonProperties.materialAssets.renderMaterial.Map.TextureId =
      texture1Id;
    renderMaterialBothImgs.jsonProperties.materialAssets.renderMaterial.Map.Pattern.TextureId =
      texture1Id;
    renderMaterialBothImgs.jsonProperties.materialAssets.renderMaterial.Map.Normal.TextureId =
      texture2Id;
    withEditTxn(sourceDb, "update render material", (txn) =>
      txn.updateElement(renderMaterialBothImgs.toJSON())
    );
    const renderMaterialOnlyPatternId = withEditTxn(
      sourceDb,
      "insert test data",
      (txn) =>
        RenderMaterialElement.insert(
          txn,
          IModel.dictionaryId,
          "TextureMaterialOnlyPattern",
          {
            paletteName: "something",
            patternMap: {
              TextureId: texture1Id,
            },
          }
        )
    );
    const renderMaterialOnlyNormalId = withEditTxn(
      sourceDb,
      "insert test data",
      (txn) =>
        RenderMaterialElement.insert(
          txn,
          IModel.dictionaryId,
          "TextureMaterialOnlyNormal",
          {
            paletteName: "something",
            normalMap: {
              TextureId: texture2Id,
            },
          }
        )
    );

    const physObjs = [
      renderMaterialBothImgsId,
      renderMaterialOnlyNormalId,
      renderMaterialOnlyPatternId,
    ].map((renderMaterialId) => {
      const physicalObjectProps1: PhysicalElementProps = {
        classFullName: PhysicalObject.classFullName,
        model: sourceModelId,
        category: categoryId,
        code: Code.createEmpty(),
        userLabel: "PhysicalObject",
        geom: IModelTransformerTestUtils.createBox(
          Point3d.create(1, 1, 1),
          categoryId,
          category.myDefaultSubCategoryId(),
          renderMaterialId
        ),
        placement: Placement3d.fromJSON({ origin: { x: 0, y: 0 }, angles: {} }),
      };
      return withEditTxn(sourceDb, "insertElement", (txn) =>
        txn.insertElement(physicalObjectProps1)
      );
    });

    // create target iModel
    const targetDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "Transform3d-Target.bim"
    );
    const createTargetDb = () =>
      StandaloneDb.createEmpty(targetDbFile, {
        rootSubject: { name: "Transform3d-Target" },
      });

    // transform
    const transformer = new AssertOrderAndShiftIdsTransformer(
      [renderMaterialBothImgsId, texture1Id],
      sourceDb,
      createTargetDb
    );
    await transformer.process();

    const texture1IdInTarget =
      transformer.context.findTargetElementId(texture1Id);
    const texture2IdInTarget =
      transformer.context.findTargetElementId(texture2Id);
    assert(Id64.isValidId64(texture1IdInTarget));
    assert(Id64.isValidId64(texture2IdInTarget));

    for (const objId of physObjs) {
      const objInTargetId = transformer.context.findTargetElementId(objId);
      const objInTarget =
        transformer.targetDb.elements.getElement<PhysicalObject>({
          id: objInTargetId,
          wantGeometry: true,
        });
      assert(objInTarget.geom);
      const materialOfObjInTargetId = objInTarget.geom.find(
        (g) => g.material?.materialId
      )?.material?.materialId;
      assert(materialOfObjInTargetId);

      const materialOfObjInTarget =
        transformer.targetDb.elements.getElement<RenderMaterialElement>(
          materialOfObjInTargetId
        );
      if (
        materialOfObjInTarget.jsonProperties.materialAssets.renderMaterial.Map
          .Pattern
      )
        expect(
          materialOfObjInTarget.jsonProperties.materialAssets.renderMaterial.Map
            .Pattern.TextureId
        ).to.equal(texture1IdInTarget);
      if (
        materialOfObjInTarget.jsonProperties.materialAssets.renderMaterial.Map
          .Normal
      )
        expect(
          materialOfObjInTarget.jsonProperties.materialAssets.renderMaterial.Map
            .Normal.TextureId
        ).to.equal(texture2IdInTarget);
    }

    // clean up
    transformer.dispose();
    sourceDb.close();
    transformer.targetDb.close();
  });

  it("handle same name dynamic schemas", async function () {
    const makeDynamicSchema = (
      version: string
    ) => `<?xml version="1.0" encoding="UTF-8"?>
        <ECSchema schemaName="Dynamic" alias="d1" version="${version}" displayLabel="dyn" xmlns="http://www.bentley.com/schemas/Bentley.ECXML.3.2">
            <ECCustomAttributes>
                <DynamicSchema xmlns="CoreCustomAttributes.01.00.03"/>
            </ECCustomAttributes>
        </ECSchema>
    `;

    const sourceDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "DynSchemas-Source.bim"
    );
    const sourceDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: { name: "DynSchemaSource" },
    });
    await sourceDb.importSchemaStrings([makeDynamicSchema("01.07.00")]);

    const targetDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "DynSchemas-Target.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbFile, {
      rootSubject: { name: "DynSchemasTarget" },
    });
    await targetDb.importSchemaStrings([makeDynamicSchema("01.05.02")]);

    const editTxn = new EditTxn(targetDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer({
      source: sourceDb,
      target: editTxn,
    });
    // expect this to not reject, adding chai as promised makes the error less readable
    await transformer.processSchemas();

    expect(targetDb.querySchemaVersion("Dynamic")).to.equal("1.7.0");

    // clean up
    transformer.dispose();
    sourceDb.close();
    targetDb.close();
  });

  /** unskip to generate a javascript CPU profile on just the processAll portion of an iModel */
  it.skip("should profile an IModel transformation", async (ctx) => {
    const sourceDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "ProfileTransformation.bim"
    );
    const sourceDb = SnapshotDb.createFrom(
      await ReusedSnapshots.extensiveTestScenario,
      sourceDbFile
    );
    const targetDbFile = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "ProfileTransformationTarget.bim"
    );
    const targetDb = SnapshotDb.createEmpty(targetDbFile, {
      rootSubject: { name: "ProfileTransformationTarget" },
    });
    const editTxn = new EditTxn(targetDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer({
      source: sourceDb,
      target: editTxn,
    });
    // force initialize to not profile the schema reference cache hydration that will happen the first time an IModelCloneContext is created
    await transformer.initialize();
    await transformer.processSchemas();
    await runWithCpuProfiler(
      async () => {
        await transformer.process();
      },
      {
        profileName: `newbranch_${ctx.task.name.replace(/ /g, "_")}`,
        timestamp: true,
        sampleIntervalMicroSec: 30, // this is a quick transformation, let's get more resolution
      }
    );
    transformer.dispose();
    sourceDb.close();
    targetDb.close();
  });

  it("should transform iModel with ECView successfully", async function () {
    if (!Semver.gte(coreBackendPkgJson.version, "4.6.0")) {
      return; // Pre 4.6.0 does not have QueryView support. https://www.itwinjs.org/bis/domains/ecdbmap.ecschema/#queryview
    }
    const createSnapshot = (name: string): SnapshotDb => {
      return SnapshotDb.createEmpty(
        IModelTransformerTestUtils.prepareOutputFile(
          "IModelTransformer",
          `${name}.bim`
        ),
        { rootSubject: { name } }
      );
    };
    const sourceDb = createSnapshot("ECView-Source");
    const targetDb = createSnapshot("ECView-Target");
    await sourceDb.importSchemas([
      path.join(KnownTestLocations.assetsDir, "TestQueryView.ecschema.xml"),
    ]);
    withEditTxn(sourceDb, "insert test data", (txn) => {
      const modelId = PhysicalModel.insert(
        txn,
        IModel.rootSubjectId,
        "PhysicalModel"
      );
      const categoryId = SpatialCategory.insert(
        txn,
        IModel.dictionaryId,
        "SpatialCategory",
        {}
      );
      const elementProps1: GeometricElement3dProps = {
        category: categoryId,
        model: modelId,
        code: PhysicalType.createCode(sourceDb, modelId, "PhysicalObject1"),
        classFullName: PhysicalObject.classFullName,
        placement: {
          origin: { x: 0, y: 0, z: 0 },
          angles: { yaw: { degrees: 45 } },
        },
      };
      const sourceElement1Id = txn.insertElement(elementProps1);
      const elementProps2: GeometricElement3dProps = {
        category: categoryId,
        model: modelId,
        code: PhysicalType.createCode(sourceDb, modelId, "PhysicalObject2"),
        classFullName: PhysicalObject.classFullName,
        parent: {
          id: sourceElement1Id,
          relClassName: ElementOwnsChildElements.classFullName,
        },
        placement: {
          origin: { x: 0, y: 0, z: 0 },
          angles: { yaw: { degrees: 90 } },
        },
      };
      txn.insertElement(elementProps2);
    });

    const editTxn = new EditTxn(targetDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer({
      source: sourceDb,
      target: editTxn,
    });
    await transformer.processSchemas();
    await transformer.process();
    editTxn.saveChanges();

    const getTestViewElements = async (imodelDb: IModelDb) => {
      const viewElements = [];
      for await (const row of imodelDb.createQueryReader(
        "SELECT * FROM TestGeneratedClassesNew.TestView"
      )) {
        viewElements.push(row.toRow());
      }
      return viewElements;
    };
    const sourceViews = await getTestViewElements(sourceDb);
    const targetViews = await getTestViewElements(targetDb);

    expect(sourceViews.length).to.equal(targetViews.length).and.to.equal(2);
    expect(sourceViews[0]).to.deep.equal(targetViews[0]);
    expect(sourceViews[1]).to.deep.equal(targetViews[1]);

    // clean up
    transformer.dispose();
    sourceDb.close();
    targetDb.close();
  });
  it("should import line style from geometry stream", async function () {
    if (!Semver.gte(coreBackendPkgJson.version, "4.10.12")) {
      return; // Pre 4.10.12 does not properly import line styles, so test will fail in older versions
    }
    const sourceDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "LineStyle.bim"
    );
    const iModelDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: { name: "LineStyle" },
    });
    const subjectId = withEditTxn(iModelDb, "insert test data", (txn) =>
      Subject.insert(txn, IModel.rootSubjectId, "My objects")
    );
    const defModelId = DefinitionModel.insert(
      iModelDb,
      subjectId,
      "DefinitionModel"
    );

    // Entires in be_Prop table:
    const lsStrokes1: LineStyleDefinition.Strokes = [];
    const lsStrokes2: LineStyleDefinition.Strokes = [];
    lsStrokes1.push({
      length: 4,
      strokeMode: LineStyleDefinition.StrokeMode.Dash,
    });
    lsStrokes1.push({ length: 2 });
    lsStrokes2.push({
      length: 1,
      strokeMode: LineStyleDefinition.StrokeMode.Dash,
    });
    lsStrokes2.push({ length: 1 });
    const styleProps1 = withEditTxn(iModelDb, "insert test data", (txn) =>
      LineStyleDefinition.Utils.createStrokePatternComponent(txn, {
        descr: "line1",
        strokes: lsStrokes1,
      })
    );
    const styleProps2 = withEditTxn(iModelDb, "insert test data", (txn) =>
      LineStyleDefinition.Utils.createStrokePatternComponent(txn, {
        descr: "line2",
        strokes: lsStrokes2,
      })
    );
    styleProps2.unitDef = 2;
    const lineStyle1Id = withEditTxn(iModelDb, "insert test data", (txn) =>
      LineStyleDefinition.Utils.createStyle(
        txn,
        defModelId,
        "LineStyle1",
        styleProps1
      )
    );
    const lineStyle2Id = withEditTxn(iModelDb, "insert test data", (txn) =>
      LineStyleDefinition.Utils.createStyle(
        txn,
        defModelId,
        "LineStyle2",
        styleProps2
      )
    );
    const category1Id = withEditTxn(iModelDb, "insert test data", (txn) =>
      SpatialCategory.insert(txn, defModelId, "Red category", {
        color: ColorDef.red.toJSON(),
      })
    );
    const category2Id = withEditTxn(iModelDb, "insert test data", (txn) =>
      SpatialCategory.insert(txn, defModelId, "Green category", {
        color: ColorDef.green.toJSON(),
      })
    );
    const modelId = withEditTxn(iModelDb, "insert test data", (txn) =>
      GenericGraphicalModel3d.insert(txn, subjectId, "lines")
    );

    // Insert Line1
    const code1 = Code.createEmpty();
    code1.value = "line1";
    const geometryBuilder1 = new GeometryStreamBuilder();
    const geometryParams1 = new GeometryParams(category1Id);
    geometryParams1.styleInfo = new LineStyle.Info(lineStyle1Id);
    geometryBuilder1.appendGeometryParamsChange(geometryParams1);
    geometryBuilder1.appendGeometry(LineSegment3d.createXYXY(0, 0, 0, 50));
    const graphicElement1Props: GeometricElement3dProps = {
      category: category1Id,
      model: modelId,
      code: code1,
      classFullName: Graphic3d.classFullName,
      geom: geometryBuilder1.geometryStream,
    };
    withEditTxn(iModelDb, "insertElement", (txn) =>
      txn.insertElement(graphicElement1Props)
    );

    // Insert Line2
    const code2 = Code.createEmpty();
    code2.value = "line2";
    const geometryBuilder2 = new GeometryStreamBuilder();
    const geometryParams2 = new GeometryParams(category2Id);
    geometryParams2.styleInfo = new LineStyle.Info(lineStyle2Id);
    geometryBuilder2.appendGeometryParamsChange(geometryParams2);
    geometryBuilder2.appendGeometry(LineSegment3d.createXYXY(10, 0, 10, 50));
    const graphicElement2Props: GeometricElement3dProps = {
      category: category2Id,
      model: modelId,
      code: code2,
      classFullName: Graphic3d.classFullName,
      geom: geometryBuilder2.geometryStream,
    };
    withEditTxn(iModelDb, "insertElement", (txn) =>
      txn.insertElement(graphicElement2Props)
    );

    // create target iModel
    const targetDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "LineStyle-Target.bim"
    );
    const targetDb = StandaloneDb.createEmpty(targetDbFile, {
      rootSubject: { name: "LineStyle-Target" },
    });
    const editTxn = new EditTxn(targetDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer({
      source: iModelDb,
      target: editTxn,
    });
    await transformer.process();

    const fedGuid = iModelDb.elements.getElement(lineStyle1Id).federationGuid;
    const fedGuid2 = iModelDb.elements.getElement(lineStyle2Id).federationGuid;
    const srcCode1 = iModelDb.elements.getElement(lineStyle1Id).toJSON().code;
    const srcCode2 = iModelDb.elements.getElement(lineStyle2Id).toJSON().code;

    const copiedElement = targetDb.elements.getElement(fedGuid!);
    const copiedElement2 = targetDb.elements.getElement(fedGuid2!);

    // verify that line style value matches copied elements with same fed guids
    assert(srcCode1.value! === copiedElement.toJSON().code.value);
    assert(srcCode2.value! === copiedElement2.toJSON().code.value);

    const compIds = [JSON.parse(copiedElement.asAny.toJSON().data).compId];
    compIds.push(JSON.parse(copiedElement2.asAny.toJSON().data).compId);

    // Verify comp Id's are correctly mapped between bis_Element and be_Prop tables
    targetDb.withPreparedSqliteStatement(
      "SELECT Name,Id,StrData FROM be_Prop WHERE Namespace='dgn_LStyle'",
      (stmt: SqliteStatement) => {
        let rowCount: number = 0;
        while (stmt.step() === DbResult.BE_SQLITE_ROW) {
          const row = stmt.getRow();
          assert.equal(compIds[rowCount], row.id);
          assert.equal(row.name, "LineCodeV1");
          rowCount++;
        }
        assert.equal(rowCount, 2);
      }
    );

    transformer.dispose();
    iModelDb.close();
    targetDb.close();
    IModelJsFs.removeSync(targetDbFile);
    IModelJsFs.removeSync(sourceDbFile);
  });

  it("should import compound line style from geometry stream", async function () {
    if (!Semver.gte(coreBackendPkgJson.version, "4.10.12")) {
      return; // Pre 4.10.12 does not properly import line styles, so test will fail in older versions
    }
    const sourceDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "CompoundLineStyle.bim"
    );
    const iModelDb = SnapshotDb.createEmpty(sourceDbFile, {
      rootSubject: { name: "LineStyle" },
    });
    const subjectId = withEditTxn(iModelDb, "insert test data", (txn) =>
      Subject.insert(txn, IModel.rootSubjectId, "My objects")
    );
    const defModelId = DefinitionModel.insert(
      iModelDb,
      subjectId,
      "DefinitionModel"
    );

    const lsStrokes: LineStyleDefinition.Strokes = [];
    lsStrokes.push({
      length: 0.25,
      orgWidth: 0.0,
      endWidth: 0.025,
      strokeMode: LineStyleDefinition.StrokeMode.Dash,
      widthMode: LineStyleDefinition.StrokeWidth.Left,
    });
    lsStrokes.push({ length: 0.1 });
    lsStrokes.push({
      length: 0.1,
      orgWidth: 0.025,
      endWidth: 0.025,
      strokeMode: LineStyleDefinition.StrokeMode.Dash,
      widthMode: LineStyleDefinition.StrokeWidth.Full,
    });
    lsStrokes.push({ length: 0.1 });
    lsStrokes.push({
      length: 0.25,
      orgWidth: 0.025,
      endWidth: 0.0,
      strokeMode: LineStyleDefinition.StrokeMode.Dash,
      widthMode: LineStyleDefinition.StrokeWidth.Right,
    });
    lsStrokes.push({ length: 0.1 });

    const strokePatternData = withEditTxn(iModelDb, "insert test data", (txn) =>
      LineStyleDefinition.Utils.createStrokePatternComponent(txn, {
        descr: "TestDashDotDashLineCode",
        strokes: lsStrokes,
      })
    );
    assert.isTrue(undefined !== strokePatternData);

    const partBuilder = new GeometryStreamBuilder();
    partBuilder.appendGeometry(Arc3d.createXY(Point3d.createZero(), 0.05));

    const partProps: GeometryPartProps = {
      classFullName: GeometryPart.classFullName,
      model: IModel.dictionaryId,
      code: Code.createEmpty(),
      geom: partBuilder.geometryStream,
    };
    const partId = withEditTxn(iModelDb, "insertElement", (txn) =>
      txn.insertElement(partProps)
    );
    assert.isTrue(Id64.isValidId64(partId));

    const pointSymbolData = withEditTxn(iModelDb, "insert test data", (txn) =>
      LineStyleDefinition.Utils.createPointSymbolComponent(txn, {
        geomPartId: partId,
      })
    ); // base and size will be set automatically...
    assert.isTrue(undefined !== pointSymbolData);

    const lsSymbols: LineStyleDefinition.Symbols = [];
    lsSymbols.push({
      symId: pointSymbolData!.compId,
      strokeNum: 1,
      mod1: LineStyleDefinition.SymbolOptions.Center,
    });
    lsSymbols.push({
      symId: pointSymbolData!.compId,
      strokeNum: 3,
      mod1: LineStyleDefinition.SymbolOptions.Center,
    });

    const strokePointData = withEditTxn(iModelDb, "insert test data", (txn) =>
      LineStyleDefinition.Utils.createStrokePointComponent(txn, {
        descr: "TestGapSymbolsLinePoint",
        lcId: strokePatternData.compId,
        symbols: lsSymbols,
      })
    );
    assert.isTrue(undefined !== strokePointData);

    const lsComponents: LineStyleDefinition.Components = [];
    lsComponents.push({
      id: strokePointData.compId,
      type: strokePointData.compType,
    });
    lsComponents.push({
      id: strokePatternData.compId,
      type: strokePatternData.compType,
    });
    const compoundData = withEditTxn(iModelDb, "insert test data", (txn) =>
      LineStyleDefinition.Utils.createCompoundComponent(txn, {
        comps: lsComponents,
      })
    );
    assert.isTrue(undefined !== compoundData);
    const styleId = withEditTxn(iModelDb, "insert test data", (txn) =>
      LineStyleDefinition.Utils.createStyle(
        txn,
        IModel.dictionaryId,
        "TestDashCircleDotCircleDashStyle",
        compoundData
      )
    );
    assert.isTrue(Id64.isValidId64(styleId));
    const category1Id = withEditTxn(iModelDb, "insert test data", (txn) =>
      SpatialCategory.insert(txn, defModelId, "Red category", {
        color: ColorDef.red.toJSON(),
      })
    );
    const modelId = withEditTxn(iModelDb, "insert test data", (txn) =>
      GenericGraphicalModel3d.insert(txn, subjectId, "lines")
    );
    // Insert Line1
    const code1 = Code.createEmpty();
    code1.value = "line1";
    const geometryBuilder1 = new GeometryStreamBuilder();
    const geometryParams1 = new GeometryParams(category1Id);
    geometryParams1.styleInfo = new LineStyle.Info(styleId);
    geometryBuilder1.appendGeometryParamsChange(geometryParams1);
    geometryBuilder1.appendGeometry(LineSegment3d.createXYXY(0, 0, 0, 50));
    const graphicElement1Props: GeometricElement3dProps = {
      category: category1Id,
      model: modelId,
      code: code1,
      classFullName: Graphic3d.classFullName,
      geom: geometryBuilder1.geometryStream,
    };
    withEditTxn(iModelDb, "insertElement", (txn) =>
      txn.insertElement(graphicElement1Props)
    );

    const targetDbFile: string = IModelTransformerTestUtils.prepareOutputFile(
      "IModelTransformer",
      "CompoundLineStyle-Target.bim"
    );
    const targetDb = StandaloneDb.createEmpty(targetDbFile, {
      rootSubject: { name: "LineStyle-Target" },
    });
    const editTxn = new EditTxn(targetDb, "IModelTransformer");
    editTxn.start();
    const transformer = new IModelTransformer({
      source: iModelDb,
      target: editTxn,
    });
    await transformer.process();

    const fedGuid = iModelDb.elements.getElement(styleId).federationGuid;
    const srcCode1 = iModelDb.elements.getElement(styleId).toJSON().code;

    const copiedElement = targetDb.elements.getElement(fedGuid!);

    // verify that line style value matches copied element with same fed guids
    assert(srcCode1.value! === copiedElement.toJSON().code.value);

    const compId = JSON.parse(copiedElement.asAny.toJSON().data).compId;

    let rowCount: number = 0;
    const styleTypes: string[] = [];
    iModelDb.withPreparedSqliteStatement(
      "SELECT Name,Id,StrData FROM be_Prop WHERE Namespace='dgn_LStyle'",
      (stmt: SqliteStatement) => {
        while (stmt.step() === DbResult.BE_SQLITE_ROW) {
          styleTypes.push(stmt.getRow().name);
          rowCount++;
        }
      }
    );

    // Verify comp Id is correctly mapped between bis_Element and be_Prop tables
    targetDb.withPreparedSqliteStatement(
      "SELECT Name,Id,StrData FROM be_Prop WHERE Namespace='dgn_LStyle'",
      (stmt: SqliteStatement) => {
        let i: number = 0;
        while (stmt.step() === DbResult.BE_SQLITE_ROW) {
          const row = stmt.getRow();
          assert.equal(compId, row.id);
          assert(styleTypes.includes(row.name), "style type not found");
          i++;
        }
        assert.equal(rowCount, i, "row counts do not match");
      }
    );

    transformer.dispose();
    iModelDb.close();
    targetDb.close();
    IModelJsFs.removeSync(targetDbFile);
    IModelJsFs.removeSync(sourceDbFile);
  });

  describe("EditTxn validation", () => {
    it("should throw when reverse sync process is called without sourceEditTxn", async () => {
      const sourceDbFile = IModelTransformerTestUtils.prepareOutputFile(
        "IModelTransformer",
        "ReverseSyncNoSourceEditTxn-source.bim"
      );
      const targetDbFile = IModelTransformerTestUtils.prepareOutputFile(
        "IModelTransformer",
        "ReverseSyncNoSourceEditTxn-target.bim"
      );
      const sourceDb = SnapshotDb.createEmpty(sourceDbFile, {
        rootSubject: { name: "ReverseSyncNoSourceEditTxn-source" },
      });
      const targetDb = SnapshotDb.createEmpty(targetDbFile, {
        rootSubject: { name: "ReverseSyncNoSourceEditTxn-target" },
      });
      try {
        // First establish provenance so sync direction can be determined
        await initializeBranchProvenance({
          master: sourceDb,
          branch: targetDb,
          targetScopeElementId: IModel.rootSubjectId,
        });

        // Now attempt reverse sync without sourceEditTxn
        const editTxn = createStartedEditTxn(sourceDb);
        const transformer = new IModelTransformer(
          { source: targetDb, target: editTxn },
          { argsForProcessChanges: {} }
        ); // no sourceEditTxn
        await expectTransformerError(
          transformer.process(),
          IModelTransformerError.SourceEditTxnRequired,
          /sourceEditTxn/
        );
        transformer.dispose();
        editTxn.end();
      } finally {
        sourceDb.close();
        targetDb.close();
      }
    });
  });
});
