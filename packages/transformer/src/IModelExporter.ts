/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/
/** @packageDocumentation
 * @module iModels
 */

import {
  BriefcaseDb,
  BriefcaseManager,
  ChangeInstance,
  DefinitionModel,
  // eslint-disable-next-line @typescript-eslint/no-redeclare
  Element,
  ElementAspect,
  ElementMultiAspect,
  ElementRefersToElements,
  ElementUniqueAspect,
  GeometricElement,
  IModelDb,
  IModelJsNative,
  Model,
  RecipeDefinitionElement,
  Relationship,
  SqliteChangeOp,
} from "@itwin/core-backend";
import {
  assert,
  GuidString,
  Id64,
  Id64Arg,
  Id64Set,
  Id64String,
  IModelStatus,
  ITwinError,
  JsonUtils,
  Logger,
  YieldManager,
} from "@itwin/core-bentley";
import {
  Base64EncodedString,
  ChangesetFileProps,
  CodeSpec,
  ECJsNames,
  FontFamilyDescriptor,
  FontId,
  FontProps,
  IModel,
  IModelError,
  QueryBinder,
  RelationshipProps,
} from "@itwin/core-common";
import { ECVersion, Schema, SchemaKey } from "@itwin/ecschema-metadata";
import { TransformerLoggerCategory } from "./TransformerLoggerCategory.js";
import { strict as nodeAssert } from "node:assert";
import { ElementAspectExportProcessor } from "./ElementAspectExportProcessor.js";
import { ElementAspectExportCoordinator } from "./ElementAspectExportCoordinator.js";
import {
  IModelTransformerError,
  IModelTransformerErrorScope,
} from "./IModelTransformerError.js";
import { ChangesetScanner } from "./ChangesetScanner.js";
import { SourceClassKinds } from "./SourceClassKinds.js";
import { ChangedElementForest } from "./ChangedElementForest.js";

const loggerCategory = TransformerLoggerCategory.IModelExporter;

interface AspectElementFact {
  id: Id64String;
  parentId?: Id64String;
  modelId: Id64String;
  classFullName: string;
  categoryId?: Id64String;
}

interface AspectModelFact {
  id: Id64String;
  parentModelId?: Id64String;
  isTemplate: boolean;
}

/**
 * @beta
 * The (optional) result of [[IModelExportHandler.onExportSchema]]
 */
export interface ExportSchemaResult {
  /** set this property to notify subclasses where you wrote a schema for later import */
  schemaPath?: string;
}

/**
 * Arguments for [[IModelExporter.initialize]], usually in case you want to query changedata early
 * such as in the case of the IModelTransformer
 * @beta
 */
export type ExporterInitOptions = ExportChangesOptions;

/**
 * Arguments for [[IModelExporter.exportChanges]]
 * @public
 */
export type ExportChangesOptions = {
  skipPropagateChangesToRootElements?: boolean;
} /**
 * an array of ChangesetFileProps which are used to read the changesets and populate the ChangedInstanceIds using [[ChangedInstanceIds.initialize]] in [[IModelExporter.exportChanges]]
 * @note mutually exclusive with @see changesetRanges, @see startChangeset and @see changedInstanceIds, so define one of the four, never more
 */ & (
  | { csFileProps: ChangesetFileProps[] }
  /**
   * Class instance that contains modified elements between 2 versions of an iModel.
   * If this parameter is not provided, then [[ChangedInstanceIds.initialize]] in [[IModelExporter.exportChanges]]
   * will be called to discover changed elements.
   * @note mutually exclusive with @see changesetRanges, @see csFileProps and @see startChangeset, so define one of the four, never more
   */
  | { changedInstanceIds: ChangedInstanceIds }
  /**
   * An ordered array of changeset index ranges, e.g. [[2,2], [4,5]] is [2,4,5]
   * @note mutually exclusive with @see changedInstanceIds, @see csFileProps and @see startChangeset, so define one of the four, never more
   */
  | { changesetRanges: [number, number][] }
  /**
   * Include changes from this changeset up through and including the current changeset.
   * @note To form a range of versions to process, set `startChangeset` for the start (inclusive)
   * of the desired range and open the source iModel as of the end (inclusive) of the desired range.
   * @default the current changeset of the sourceDb, if undefined
   */
  | { startChangeset: { id?: string; index?: number } }
  // eslint-disable-next-line @typescript-eslint/no-empty-object-type
  | {}
);

/** The FederationGuids of a relationship's source and target elements, read by [[IModelExporter]] while it reads the relationship.
 * A missing property means that endpoint element has no FederationGuid.
 * @see [[IModelExportHandler.onExportRelationships]]
 * @beta
 */
export interface RelationshipEndpointFederationGuids {
  /** The FederationGuid of the relationship's source element. */
  source?: GuidString;
  /** The FederationGuid of the relationship's target element. */
  target?: GuidString;
}

/** A relationship that [[IModelExporter]] passes to [[IModelExportHandler.onExportRelationships]].
 * @beta
 */
export interface ExportedRelationship {
  /** The Relationship to export. */
  relationship: Relationship;
  /** If defined, then `true` indicates an UPDATE operation while `false` indicates an INSERT operation. If not defined, then INSERT vs. UPDATE is not known. */
  isUpdate: boolean | undefined;
  /** The FederationGuids of the relationship's source and target elements. [[IModelExporter]] always supplies them. `undefined` means the caller did not supply them. */
  endpointFedGuids?: RelationshipEndpointFederationGuids;
}

/** Handles the events generated by IModelExporter.
 * @note Change information is available when `IModelExportHandler` methods are invoked via [IModelExporter.exportChanges]($transformer), but not available when invoked via [IModelExporter.exportAll]($transformer).
 * @note The handler is intended to be owned by (registered with) and called from the IModelExporter exclusively
 * @see [iModel Transformation and Data Exchange]($docs/learning/transformer/index.md), [IModelExporter]($transformer)
 * @beta
 */
export abstract class IModelExportHandler {
  /** If `true` is returned, then the CodeSpec will be exported.
   * @note This method can optionally be overridden to exclude an individual CodeSpec from the export. The base implementation always returns `true`.
   */
  public async shouldExportCodeSpec(_codeSpec: CodeSpec): Promise<boolean> {
    return true;
  }

  /** Called when a CodeSpec should be exported.
   * @param codeSpec The CodeSpec to export
   * @param isUpdate If defined, then `true` indicates an UPDATE operation while `false` indicates an INSERT operation. If not defined, then INSERT vs. UPDATE is not known.
   * @note This should be overridden to actually do the export.
   */
  public async onExportCodeSpec(
    _codeSpec: CodeSpec,
    _isUpdate: boolean | undefined
  ): Promise<void> {}

  /** Called when a font should be exported.
   * @param font The font to export
   * @param isUpdate If defined, then `true` indicates an UPDATE operation while `false` indicates an INSERT operation. If not defined, then INSERT vs. UPDATE is not known.
   * @note This should be overridden to actually do the export.
   */
  public async onExportFont(
    _font: FontProps,
    _isUpdate: boolean | undefined
  ): Promise<void> {}

  /** Called when a model should be exported.
   * @param model The model to export
   * @param isUpdate If defined, then `true` indicates an UPDATE operation while `false` indicates an INSERT operation. If not defined, then INSERT vs. UPDATE is not known.
   * @note This should be overridden to actually do the export.
   */
  public async onExportModel(
    _model: Model,
    _isUpdate: boolean | undefined
  ): Promise<void> {}

  /** Called when a model should be deleted. */
  public async onDeleteModel(_modelId: Id64String): Promise<void> {}

  /** If `true` is returned, then the element will be exported.
   * @note This method can optionally be overridden to exclude an individual Element (and its children and ElementAspects) from the export. The base implementation always returns `true`.
   * @note During [IModelExporter.exportChanges]($transformer), this method is also called once for each unchanged ancestor of a changed element, so that a rejected ancestor excludes its changed descendants.
   */
  public async shouldExportElement(_element: Element): Promise<boolean> {
    return true;
  }

  /** Called when element is skipped instead of exported.
   * @note When an element is skipped, exporter will not export any of its child elements. Because of this, [[onSkipElement]] will not be invoked for any children of a "skipped" element.
   * @note During [IModelExporter.exportChanges]($transformer), an unchanged ancestor is filtered only when a changed descendant is reached. An element excluded by ID below it may therefore receive [[onSkipElement]] before the ancestor is rejected.
   */
  public async onSkipElement(_elementId: Id64String): Promise<void> {}

  /** Called when an element should be exported.
   * @param element The element to export
   * @param isUpdate If defined, then `true` indicates an UPDATE operation while `false` indicates an INSERT operation. If not defined, then INSERT vs. UPDATE is not known.
   * @note This should be overridden to actually do the export.
   */
  public async onExportElement(
    _element: Element,
    _isUpdate: boolean | undefined
  ): Promise<void> {}

  /** Called once with the source IDs of all elements deleted by the exported changes. */
  public async onDeleteElements(
    _elementIds: ReadonlySet<Id64String>
  ): Promise<void> {}

  /** If `true` is returned, then the ElementAspect will be exported.
   * @note This method can optionally be overridden to exclude an individual ElementAspect from the export. The base implementation always returns `true`.
   */
  public async shouldExportElementAspect(
    _aspect: ElementAspect
  ): Promise<boolean> {
    return true;
  }

  /** Called when an ElementUniqueAspect should be exported.
   * @param aspect The ElementUniqueAspect to export
   * @param isUpdate If defined, then `true` indicates an UPDATE operation while `false` indicates an INSERT operation. If not defined, then INSERT vs. UPDATE is not known.
   * @note This should be overridden to actually do the export.
   */
  public async onExportElementUniqueAspect(
    _aspect: ElementUniqueAspect,
    _isUpdate: boolean | undefined
  ): Promise<void> {}

  /** Called when ElementMultiAspects should be exported.
   * @note This should be overridden to actually do the export.
   */
  public async onExportElementMultiAspects(
    _aspects: ElementMultiAspect[]
  ): Promise<void> {}

  /** If `true` is returned, then the relationship will be exported.
   * @note This method can optionally be overridden to exclude an individual CodeSpec from the export. The base implementation always returns `true`.
   */
  public async shouldExportRelationship(
    _relationship: Relationship
  ): Promise<boolean> {
    return true;
  }

  /** Called with a batch of relationships that passed the exclusion rules and [[shouldExportRelationship]].
   * [[IModelExporter.exportRelationships]] calls this once for each page of relationships it reads. [[IModelExporter.exportRelationship]] calls it with one relationship.
   * @param relationships The relationships to export, in source ECInstanceId order.
   * @note This should be overridden to actually do the export.
   */
  public async onExportRelationships(
    _relationships: ReadonlyArray<ExportedRelationship>
  ): Promise<void> {}

  /** Called once with the source IDs of all relationships deleted by the exported changes.
   * [[IModelExporter.exportChanges]] calls this after all relationship inserts and updates have been exported.
   */
  public async onDeleteRelationships(
    _relInstanceIds: ReadonlySet<Id64String>
  ): Promise<void> {}

  /** If `true` is returned, then the schema will be exported.
   * @note This method can optionally be overridden to exclude an individual schema from the export. The base implementation always returns `true`.
   */
  public async shouldExportSchema(_schemaKey: SchemaKey): Promise<boolean> {
    return true;
  }

  /** Called when a schema should be exported.
   * @param schema The schema to export
   * @note This should be overridden to actually do the export.
   * @note return an [[ExportSchemaResult]] with a `schemaPath` property to notify overrides that call `super`
   *       where a schema was written for import.
   */
  public async onExportSchema(
    _schema: Schema
  ): Promise<void | ExportSchemaResult> {}

  /** This method is called when IModelExporter has made incremental progress based on the [[IModelExporter.progressInterval]] setting.
   * This method is `async` to make it easier to integrate with asynchronous status and health reporting services.
   * @note A subclass may override this method to report custom progress. The base implementation does nothing.
   */
  public async onProgress(): Promise<void> {}
}

/** Base class for exporting data from an iModel.
 * @note Most uses cases will not require a custom subclass of `IModelExporter`. Instead, it is more typical to subclass/customize [IModelExportHandler]($transformer).
 * ElementAspects are exported separately from element callbacks in bounded,
 * owner-scoped groups. Aspect callbacks are not guaranteed to be adjacent to
 * callbacks for their owners.
 * @see [iModel Transformation and Data Exchange]($docs/learning/transformer/index.md), [[registerHandler]], [IModelTransformer]($transformer), [IModelImporter]($transformer)
 * @beta
 */
export class IModelExporter {
  private static readonly _elementAspectOwnerBatchSize = 1000;
  /** The read-only source iModel. */
  public readonly sourceDb: IModelDb;
  /** A flag that indicates whether element GeometryStreams are loaded or not.
   * @note As an optimization, exporters that don't need geometry can set this flag to `false`. The default is `true`.
   * @note The transformer by default sets this to `false` as an optimization.
   * @note This implies the `wantBRepData` option when loading elements.
   * @see [ElementLoadProps.wantGeometry]($common)
   */
  public wantGeometry: boolean = true;
  /** A flag that indicates whether template models should be exported or not. The default is `true`.
   * @note If only exporting *instances* then template models can be skipped since they are just definitions that are cloned to create new instances.
   * @see [Model.isTemplate]($backend)
   */
  public wantTemplateModels: boolean = true;
  /** A flag that indicates whether *system* schemas should be exported or not. The default is `true` (previously false).
   * This can be set to false for the legacy default behavior, but it may cause errors during schema processing in some cases.
   * @see [[exportSchemas]]
   */
  public wantSystemSchemas: boolean = true;
  /** A flag that determines whether this IModelExporter should visit Elements or not. The default is `true`.
   * @note This flag is available as an optimization when the exporter doesn't need to visit elements, so can skip loading them.
   */
  public visitElements: boolean = true;
  /** A flag that determines whether this IModelExporter should visit Relationships or not. The default is `true`.
   * @note This flag is available as an optimization when the exporter doesn't need to visit relationships, so can skip loading them.
   */
  public visitRelationships: boolean = true;
  /** The number of entities exported before incremental progress should be reported via the [[onProgress]] callback. */
  public progressInterval: number = 1000;
  /** Tracks the current total number of entities exported. */
  private _progressCounter: number = 0;
  /** Optionally cached entity change information */
  private _sourceDbChanges?: ChangedInstanceIds;
  /** State shared by nested calls in one change-processing element traversal. */
  private _changedElementTraversal?: {
    forest?: Promise<ChangedElementForest | undefined>;
    useForest: boolean;
  };
  /** Unchanged elements on the current change-processing path. Each is filtered only when a changed descendant is reached. */
  private readonly _unchangedAncestors: {
    elementId: Id64String;
    accepted?: boolean;
  }[] = [];
  /** Bounds the additional hierarchy retained by the sparse changed-element path. */
  private readonly _changedElementForestElementLimit = 100_000;

  /**
   * Retrieve the cached entity change information.
   * @note This will only be initialized after [IModelExporter.exportChanges] is invoked or [IModelExporter.initialize] is called.
   */
  public get sourceDbChanges(): ChangedInstanceIds | undefined {
    return this._sourceDbChanges;
  }
  /** The handler called by this IModelExporter. */
  private _handler: IModelExportHandler | undefined;
  /** The handler called by this IModelExporter. */
  protected get handler(): IModelExportHandler {
    if (undefined === this._handler) {
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.ExportHandlerNotRegistered,
        },
        message: "IModelExportHandler not registered",
      });
    }

    return this._handler;
  }

  /** The set of CodeSpecs to exclude from the export. */
  private _excludedCodeSpecNames = new Set<string>();
  /** The set of specific Elements to exclude from the export. */
  private _excludedElementIds = new Set<Id64String>();
  /** The set of Categories where Elements in that Category will be excluded from transformation to the target iModel. */
  private _excludedElementCategoryIds = new Set<Id64String>();
  /** The set of classes of Elements that will be excluded (polymorphically) from transformation to the target iModel. */
  private _excludedElementClasses = new Set<typeof Element>();
  /** The set of classes of Relationships that will be excluded (polymorphically) from transformation to the target iModel. */
  private _excludedRelationshipClasses = new Set<typeof Relationship>();

  /** Exports ElementAspects for accepted owner groups. */
  private _elementAspectExportProcessor: ElementAspectExportProcessor;
  /** Coordinates accepted-owner scopes and bounded group processing. */
  private readonly _elementAspectExportCoordinator: ElementAspectExportCoordinator;

  /** Coordinates accepted ElementAspect owners and bounded group processing.
   * @internal
   */
  public get elementAspectExportCoordinator(): ElementAspectExportCoordinator {
    return this._elementAspectExportCoordinator;
  }
  /** Whether change traversal skips root-owned entities. */
  private _skipPropagateChangesToRootElements = false;
  private readonly _rootElementIds = new Set<Id64String>([
    IModel.rootSubjectId,
    IModel.repositoryModelId,
    IModel.dictionaryId,
    "0xe", // The reality-data-sources modelId, skipped with root propagation.
  ]);

  /** Construct a new IModelExporter
   * @param sourceDb The source IModelDb
   * @see registerHandler
   */
  public constructor(sourceDb: IModelDb) {
    this.sourceDb = sourceDb;
    this._elementAspectExportProcessor = new ElementAspectExportProcessor(
      this.sourceDb,
      {
        onExportElementMultiAspects: async (aspects) =>
          this.handler.onExportElementMultiAspects(aspects),
        onExportElementUniqueAspect: async (aspect, isUpdate) =>
          this.handler.onExportElementUniqueAspect(aspect, isUpdate),
        shouldExportElementAspect: async (aspect) =>
          this.handler.shouldExportElementAspect(aspect),
        trackProgress: async () => this.trackProgress(),
      }
    );
    this._elementAspectExportCoordinator = new ElementAspectExportCoordinator(
      IModelExporter._elementAspectOwnerBatchSize,
      () =>
        this._elementAspectExportProcessor.excludedElementAspectClassFullNames,
      async (elementIds) =>
        this._elementAspectExportProcessor.exportAllElementAspects(elementIds),
      () => this._elementAspectExportProcessor.resetCaches()
    );
  }

  /**
   * Initialize prerequisites of exporting. This is implicitly done by any `export*` calls that need initialization
   * which is currently just `exportChanges`.
   * Prefer to not call this explicitly (e.g. just call [[IModelExporter.exportChanges]])
   * @note that if you do call this explicitly, you must do so with the same options that
   * you pass to [[IModelExporter.exportChanges]]
   */
  public async initialize(options: ExporterInitOptions): Promise<void> {
    if (!this.sourceDb.isBriefcaseDb() || this._sourceDbChanges) return;

    this._sourceDbChanges = await ChangedInstanceIds.initialize({
      iModel: this.sourceDb,
      ...options,
    });
    if (this._sourceDbChanges === undefined) return;

    this._elementAspectExportProcessor.setAspectChanges(
      this._sourceDbChanges.aspect
    );
  }

  /** Register the handler that will be called by IModelExporter. */
  public registerHandler(handler: IModelExportHandler): void {
    this._handler = handler;
  }

  /** Add a rule to exclude a CodeSpec */
  public excludeCodeSpec(codeSpecName: string): void {
    this._excludedCodeSpecNames.add(codeSpecName);
  }

  /** Add a rule to exclude a specific Element.
   * @note Configure exclusions before starting an export operation. Changing exclusions while an export is in progress is unsupported.
   */
  public excludeElement(elementId: Id64String): void {
    this._excludedElementIds.add(elementId);
  }

  /** Add a rule to exclude all Elements in a specified Category. */
  public excludeElementsInCategory(categoryId: Id64String): void {
    this._excludedElementCategoryIds.add(categoryId);
  }

  /** Add a rule to exclude all Elements of a specified class. */
  public excludeElementClass(classFullName: string): void {
    this._excludedElementClasses.add(
      this.sourceDb.getJsClass<typeof Element>(classFullName)
    );
  }

  /** Add a rule to exclude all ElementAspects of a specified class. */
  public excludeElementAspectClass(classFullName: string): void {
    this._elementAspectExportProcessor.excludeElementAspectClass(classFullName);
  }

  /** Add a rule to exclude all Relationships of a specified class. */
  public excludeRelationshipClass(classFullName: string): void {
    this._excludedRelationshipClasses.add(
      this.sourceDb.getJsClass<typeof Relationship>(classFullName)
    );
  }

  /** Export all entity instance types from the source iModel.
   * @note [[exportSchemas]] must be called separately.
   */
  public async exportAll(): Promise<void> {
    await this.initialize({});

    await this.exportCodeSpecs();
    await this.exportFonts();
    await this._elementAspectExportCoordinator.run(async () =>
      this.exportModel(IModel.repositoryModelId)
    );
    await this.exportRelationships(ElementRefersToElements.classFullName);
  }

  /** Export changes from the source iModel.
   * Inserts, updates, and deletes are determined by inspecting the changeset(s).
   * @throws [[ITwinError]] with scope `@itwin/imodel-transformer` and key `no-changesets` if the source iModel has no changesets and no custom changes. Call [[exportAll]] to export all content.
   * @note To form a range of versions to process, set `startChangesetId` for the start (inclusive) of the desired
   *       range and open the source iModel as of the end (inclusive) of the desired range.
   * @note the changedInstanceIds are just for this call to exportChanges, so you must continue to pass it in
   *       for consecutive calls
   */
  public async exportChanges(args?: ExportChangesOptions): Promise<void> {
    if (!this.sourceDb.isBriefcaseDb())
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.ExportChangesRequiresBriefcase,
        },
        message: "Must be a briefcase to export changes",
      });

    let initOpts: ExporterInitOptions = args ?? {};
    const hasExplicitChangeSource =
      "csFileProps" in initOpts ||
      "changedInstanceIds" in initOpts ||
      "changesetRanges" in initOpts ||
      "startChangeset" in initOpts;
    const currentChangesetId = this.sourceDb.changeset.id;

    if (!hasExplicitChangeSource && currentChangesetId !== "") {
      initOpts = {
        ...initOpts,
        startChangeset: { id: currentChangesetId },
      };
    }

    await this.initialize(initOpts);

    if (currentChangesetId === "" && !this.sourceDbChanges?.hasChanges) {
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.NoChangesets,
        },
        message:
          "Cannot export changes because the source iModel has no changesets or custom changes. Call exportAll() to export all content.",
      });
    }

    this._skipPropagateChangesToRootElements =
      initOpts.skipPropagateChangesToRootElements ?? false;
    // _sourceDbChanges are initialized in this.initialize
    nodeAssert(
      this._sourceDbChanges !== undefined,
      "sourceDbChanges must be initialized."
    );

    await this.exportCodeSpecs();
    await this.exportFonts();
    nodeAssert(
      this.beginChangedElementTraversalScope(),
      "exportChanges must own its changed-element traversal scope"
    );
    try {
      await this._elementAspectExportCoordinator.run(async () => {
        if (initOpts.skipPropagateChangesToRootElements) {
          // The root Subject is in the RepositoryModel. Traverse its children
          // separately, then export other top-level repository elements while
          // excluding the root so no element is visited twice.
          await this.exportChildElements(IModel.rootSubjectId);
          await this.exportModelContents(
            IModel.repositoryModelId,
            Element.classFullName,
            true
          );
          await this.exportSubModels(IModel.repositoryModelId);
        } else {
          await this.exportModel(IModel.repositoryModelId);
        }
      });

      const aspectOnlyOwnerElementIds = new Set(
        this._sourceDbChanges.aspectOwnerElementIds
      );
      for (const elementId of this._sourceDbChanges.element.insertIds) {
        aspectOnlyOwnerElementIds.delete(elementId);
      }
      for (const elementId of this._sourceDbChanges.element.updateIds) {
        aspectOnlyOwnerElementIds.delete(elementId);
      }
      await this.exportAspectsForOwners(
        await this.filterOwnerElementIdsForAspectExport(
          aspectOnlyOwnerElementIds
        )
      );
    } finally {
      this.endChangedElementTraversalScope();
    }
    await this.exportRelationships(ElementRefersToElements.classFullName);

    // handle deletes
    if (this.visitElements) {
      // must delete models first since they have a constraint on the submodeling element which may also be deleted
      for (const modelId of this._sourceDbChanges.model.deleteIds) {
        await this.handler.onDeleteModel(modelId);
      }
      if (this._sourceDbChanges.element.deleteIds.size > 0) {
        await this.handler.onDeleteElements(
          new Set(this._sourceDbChanges.element.deleteIds)
        );
      }
    }

    if (
      this.visitRelationships &&
      this._sourceDbChanges.relationship.deleteIds.size > 0
    ) {
      await this.handler.onDeleteRelationships(
        new Set(this._sourceDbChanges.relationship.deleteIds)
      );
    }

    // Enable consecutive exportChanges runs without the need to re-instantiate the exporter.
    // You can counteract the obvious impact of losing this expensive data by always calling
    // exportChanges with the [[ExportChangesOptions.changedInstanceIds]] option set to
    // whatever you want
    if (this._resetChangeDataOnExport) {
      this._sourceDbChanges = undefined;
      this._elementAspectExportProcessor.setAspectChanges(undefined);
    }
  }

  private _resetChangeDataOnExport = true;

  /** Enumerate schemas from the source iModel in database order.
   * @note Override this method to customize schema discovery for both direct exports and transformer schema processing.
   * @beta
   */
  public async *enumerateSchemas(): AsyncIterable<Schema> {
    const sql = `
      SELECT s.Name, s.VersionMajor, s.VersionWrite, s.VersionMinor
      FROM ECDbMeta.ECSchemaDef s
      ${
        this.wantSystemSchemas
          ? ""
          : `
      WHERE ECInstanceId >= (SELECT ECInstanceId FROM ECDbMeta.ECSchemaDef WHERE Name='BisCore')
      `
      }
      ORDER BY ECInstanceId
    `;
    for await (const row of this.sourceDb.createQueryReader(sql, undefined, {
      usePrimaryConn: true,
    })) {
      const schemaKey = new SchemaKey(
        row[0],
        new ECVersion(row[1], row[2], row[3])
      );
      const schema = await this.sourceDb.schemaContext.getSchema(schemaKey);
      if (!schema) {
        ITwinError.throwError({
          iTwinErrorId: {
            scope: IModelTransformerErrorScope,
            key: IModelTransformerError.SchemaLoadFailed,
          },
          message: `Failed to load schema: ${schemaKey.name}`,
        });
      }
      yield schema;
    }
  }

  /** Export schemas from the source iModel.
   * @note This must be called separately from [[exportAll]] or [[exportChanges]].
   */
  public async exportSchemas(): Promise<void> {
    const schemasToExport: Schema[] = [];
    for await (const schema of this.enumerateSchemas()) {
      if (await this.handler.shouldExportSchema(schema.schemaKey)) {
        schemasToExport.push(schema);
      }
    }

    await Promise.all(
      schemasToExport.map(async (schema) => {
        Logger.logTrace(loggerCategory, `exportSchema(${schema.name})`);
        return this.handler.onExportSchema(schema);
      })
    );
  }

  /** For logging, indicate the change type if known. */
  private getChangeOpSuffix(isUpdate: boolean | undefined): string {
    return isUpdate ? " UPDATE" : undefined === isUpdate ? "" : " INSERT";
  }

  /** Export all CodeSpecs from the source iModel.
   * @note This method is called from [[exportChanges]] and [[exportAll]], so it only needs to be called directly when exporting a subset of an iModel.
   */
  public async exportCodeSpecs(): Promise<void> {
    Logger.logTrace(loggerCategory, "exportCodeSpecs()");
    const sql = "SELECT Name FROM BisCore:CodeSpec ORDER BY ECInstanceId";
    for await (const row of this.sourceDb.createQueryReader(sql, undefined, {
      usePrimaryConn: true,
    })) {
      await this.exportCodeSpecByName(row[0]);
    }
  }

  /** Export a single CodeSpec from the source iModel.
   * @note This method is called from [[exportChanges]] and [[exportAll]], so it only needs to be called directly when exporting a subset of an iModel.
   */
  public async exportCodeSpecByName(codeSpecName: string): Promise<void> {
    const codeSpec: CodeSpec = this.sourceDb.codeSpecs.getByName(codeSpecName);
    let isUpdate: boolean | undefined;
    if (undefined !== this._sourceDbChanges) {
      // is changeset information available?
      if (this._sourceDbChanges.codeSpec.insertIds.has(codeSpec.id)) {
        isUpdate = false;
      } else if (this._sourceDbChanges.codeSpec.updateIds.has(codeSpec.id)) {
        isUpdate = true;
      } else {
        return; // not in changeset, don't export
      }
    }
    // passed changeset test, now apply standard exclusion rules
    if (this._excludedCodeSpecNames.has(codeSpec.name)) {
      Logger.logInfo(loggerCategory, `Excluding CodeSpec: ${codeSpec.name}`);
      return;
    }
    // CodeSpec has passed standard exclusion rules, now give handler a chance to accept/reject export
    if (await this.handler.shouldExportCodeSpec(codeSpec)) {
      Logger.logTrace(
        loggerCategory,
        `exportCodeSpec(${codeSpecName})${this.getChangeOpSuffix(isUpdate)}`
      );
      await this.handler.onExportCodeSpec(codeSpec, isUpdate);
      return this.trackProgress();
    }
  }

  /** Export a single CodeSpec from the source iModel.
   * @note This method is called from [[exportChanges]] and [[exportAll]], so it only needs to be called directly when exporting a subset of an iModel.
   */
  public async exportCodeSpecById(codeSpecId: Id64String): Promise<void> {
    const codeSpec: CodeSpec = this.sourceDb.codeSpecs.getById(codeSpecId);
    return this.exportCodeSpecByName(codeSpec.name);
  }

  /** Export all fonts from the source iModel.
   * @note This method is called from [[exportChanges]] and [[exportAll]], so it only needs to be called directly when exporting a subset of an iModel.
   */
  public async exportFonts(): Promise<void> {
    Logger.logTrace(loggerCategory, "exportFonts()");
    for (const font of this.sourceDb.fonts.queryMappedFamilies()) {
      await this.exportFontByFontProps(font);
    }
  }

  /** Export a single font from the source iModel.
   * @note multiple fonts can have the same font name, if a font with a specific type is needed use exportFontByFontFamilyDescriptor.
   * If not this will only export the first font with this type in the db.
   */
  public async exportFontByName(fontName: string): Promise<void> {
    Logger.logTrace(loggerCategory, `exportFontByName(${fontName})`);
    const fontId: FontId | undefined = this.sourceDb.fonts.findId({
      name: fontName,
    });
    if (undefined !== fontId) {
      await this.exportFontByNumber(fontId);
    }
  }

  /** Export a single font from the source iModel.
   * @note This method is called from [[exportChanges]] and [[exportAll]], so it only needs to be called directly when exporting a subset of an iModel.
   */
  public async exportFontByFontProps(fontProps: FontProps): Promise<void> {
    Logger.logTrace(
      loggerCategory,
      `exportFontByFamily(${fontProps.name}, ${fontProps.type})`
    );
    await this.handler.onExportFont(fontProps, true);
    return this.trackProgress();
  }

  /** Export a single font from the source iModel.
   * @note This method is called from [[exportChanges]] and [[exportAll]], so it only needs to be called directly when exporting a subset of an iModel.
   */
  public async exportFontByFontFamilyDescriptor(
    fontFamily: FontFamilyDescriptor
  ): Promise<void> {
    Logger.logTrace(
      loggerCategory,
      `exportFontByFamilyDescriptor(${fontFamily.name}, ${fontFamily.type})`
    );
    const fontId: FontId | undefined =
      await this.sourceDb.fonts.acquireId(fontFamily);
    if (undefined !== fontId) {
      await this.exportFontByFontProps({ ...fontFamily, id: fontId });
    }
  }

  /** Export a single font from the source iModel.
   * @note This method is called from [[exportChanges]] and [[exportAll]], so it only needs to be called directly when exporting a subset of an iModel.
   */
  public async exportFontByNumber(fontNumber: number): Promise<void> {
    /** ChangedInstanceIds contains EC-mapped changes, but the font table is not EC-mapped.
     * Always export fonts because their changes are therefore absent from sourceDbChanges.
     * It is very rare and even problematic for the font table to reach a large size, so it is not a bottleneck in transforming changes.
     * See https://github.com/iTwin/imodel-transformer/pull/135 for removed code.
     */
    Logger.logTrace(loggerCategory, `exportFontById(${fontNumber})`);
    const font: FontFamilyDescriptor | undefined =
      this.sourceDb.fonts.findDescriptor(fontNumber);
    if (undefined !== font) {
      await this.exportFontByFontFamilyDescriptor(font);
    }
  }

  /** Export the model container, contents, and sub-models from the source iModel.
   * @note This method is called from [[exportChanges]] and [[exportAll]], so it only needs to be called directly when exporting a subset of an iModel.
   */
  public async exportModel(modeledElementId: Id64String): Promise<void> {
    return this.runScopedElementExport(async () =>
      this.exportModelImpl(modeledElementId)
    );
  }

  private async exportModelImpl(modeledElementId: Id64String): Promise<void> {
    const model: Model = this.sourceDb.models.getModel(modeledElementId);
    if (model.isTemplate && !this.wantTemplateModels) {
      return;
    }
    const modeledElement: Element = this.sourceDb.elements.getElement({
      id: modeledElementId,
      wantGeometry: this.wantGeometry,
      wantBRepData: this.wantGeometry,
    });
    Logger.logTrace(loggerCategory, `exportModel(${modeledElementId})`);
    if (await this.shouldExportElement(modeledElement)) {
      await this.exportModelContainer(model);
      if (this.visitElements) {
        await this.exportModelContents(modeledElementId);
      }
      await this.exportSubModels(modeledElementId);
    }
  }

  /** Export the model (the container only) from the source iModel. */
  private async exportModelContainer(model: Model): Promise<void> {
    let isUpdate: boolean | undefined;
    if (undefined !== this._sourceDbChanges) {
      // is changeset information available?
      if (this._sourceDbChanges.model.insertIds.has(model.id)) {
        isUpdate = false;
      } else if (this._sourceDbChanges.model.updateIds.has(model.id)) {
        isUpdate = true;
      } else {
        return; // not in changeset, don't export
      }
    }
    await this._elementAspectExportCoordinator.runHandlerCallback(async () =>
      this.handler.onExportModel(model, isUpdate)
    );
    return this.trackProgress();
  }

  private _yieldManager = new YieldManager();

  /** Export the model contents.
   * @param modelId The only required parameter
   * @param elementClassFullName Can be optionally specified if the goal is to export a subset of the model contents
   * @param skipRootSubject Decides whether or not to export the root Subject. It is normally left undefined except for internal implementation purposes.
   * @note This method is called from [[exportChanges]] and [[exportAll]], so it only needs to be called directly when exporting a subset of an iModel.
   */
  public async exportModelContents(
    modelId: Id64String,
    elementClassFullName: string = Element.classFullName,
    skipRootSubject?: boolean
  ): Promise<void> {
    return this.runScopedElementExport(async () =>
      this.exportModelContentsImpl(
        modelId,
        elementClassFullName,
        skipRootSubject
      )
    );
  }

  private async exportModelContentsImpl(
    modelId: Id64String,
    elementClassFullName: string,
    skipRootSubject?: boolean
  ): Promise<void> {
    if (skipRootSubject) {
      // NOTE: IModelTransformer.processAll should skip the root Subject since it is specific to the individual iModel and is not part of the changes that need to be synchronized
      // NOTE: IModelExporter.exportAll should not skip the root Subject since the goal is to export everything
      assert(modelId === IModel.repositoryModelId); // flag is only relevant when processing the RepositoryModel
    }
    if (!this.visitElements) {
      Logger.logTrace(
        loggerCategory,
        `visitElements=false, skipping exportModelContents(${modelId})`
      );
      return;
    }
    if (undefined !== this._sourceDbChanges) {
      // is changeset information available?
      if (
        !this._sourceDbChanges.model.insertIds.has(modelId) &&
        !this._sourceDbChanges.model.updateIds.has(modelId)
      ) {
        return; // this optimization assumes that the Model changes (LastMod) any time an Element in the Model changes
      }
      if (
        this.canUseChangedElementForest() &&
        elementClassFullName === Element.classFullName
      ) {
        const forest = await this.getChangedElementForest();
        if (forest !== undefined) {
          Logger.logTrace(
            loggerCategory,
            `exportModelContents(${modelId}) via changed-element index`
          );
          for (const rootId of forest.getModelRoots(modelId)) {
            if (skipRootSubject && rootId === IModel.rootSubjectId) continue;
            await this.exportElement(rootId);
            await this._yieldManager.allowYield();
          }
          return;
        }
      }
    }
    Logger.logTrace(loggerCategory, `exportModelContents(${modelId})`);
    const rootFilter = skipRootSubject
      ? "e.Parent.Id IS NULL AND e.Model.Id=:modelId AND e.ECInstanceId!=:rootSubjectId"
      : "e.Parent.Id IS NULL AND e.Model.Id=:modelId";
    const params = new QueryBinder().bindId("modelId", modelId);
    if (skipRootSubject) {
      params.bindId("rootSubjectId", IModel.rootSubjectId);
    }
    if (this.canUseSetBasedTraversal()) {
      return this.exportElementTreesStreamed(
        `SELECT e.ECInstanceId, 0 FROM ${elementClassFullName} e WHERE ${rootFilter}`,
        params
      );
    }
    const sql = `SELECT e.ECInstanceId FROM ${elementClassFullName} e WHERE ${rootFilter} ORDER BY e.ECInstanceId`;
    for await (const row of this.sourceDb.createQueryReader(sql, params, {
      usePrimaryConn: true,
    })) {
      await this.exportElement(row.id);
      await this._yieldManager.allowYield();
    }
  }

  /** Whether the public element traversal methods still have their base implementations. */
  private hasDefaultElementTraversal(): boolean {
    // The optimized helpers bypass these public overridable methods. Compare function
    // identity so subclass, bound, wrapped, or instrumented methods retain legacy dispatch.
    return (
      this.exportElement === IModelExporter.prototype.exportElement &&
      this.exportChildElements === IModelExporter.prototype.exportChildElements
    );
  }

  /** Whether hierarchy traversal can use the streamed query.
   * Changes mode and overrides of the public traversal methods require legacy dispatch.
   */
  private canUseSetBasedTraversal(): boolean {
    return (
      this._sourceDbChanges === undefined && this.hasDefaultElementTraversal()
    );
  }

  /** Stream element trees in the legacy depth-first order with one recursive ECSQL query.
   * Rejected subtrees are skipped in the exporter without loading their descendants.
   * @param anchorSelect a SELECT producing `(ECInstanceId, 0)` rows for the tree roots
   */
  private async exportElementTreesStreamed(
    anchorSelect: string,
    params: QueryBinder
  ): Promise<void> {
    // The anchor seeds roots at depth 0; the recursive term follows parent links.
    // SQLite's documented recursive-CTE queue behavior makes this ORDER BY a
    // depth-first priority queue, with ascending IDs breaking ties. Supported
    // iModel databases use SQLite, so the outer SELECT intentionally consumes
    // the CTE rows in this queue order.
    const sql = `
      WITH RECURSIVE ElementTree (ECInstanceId, Depth) AS (
        ${anchorSelect}
        UNION ALL
        SELECT c.ECInstanceId, t.Depth + 1 FROM ${Element.classFullName} c
          JOIN ElementTree t ON c.Parent.Id = t.ECInstanceId
        ORDER BY 2 DESC, 1 ASC
      )
      SELECT ECInstanceId, Depth FROM ElementTree`;
    let pruneDepth: number | undefined;
    for await (const row of this.sourceDb.createQueryReader(sql, params, {
      usePrimaryConn: true,
    })) {
      const elementId: Id64String = row[0];
      const depth: number = row[1];
      const isPruned = pruneDepth !== undefined && depth > pruneDepth;
      if (!isPruned) {
        pruneDepth = undefined;
        if ((await this.exportElementShallow(elementId)) === "skip")
          pruneDepth = depth;
      }
      // Keep the streamed loop responsive, including while consuming a rejected subtree.
      await this._yieldManager.allowYield();
    }
  }

  /** Export the sub-models directly below the specified model.
   * @note This method is called from [[exportChanges]] and [[exportAll]], so it only needs to be called directly when exporting a subset of an iModel.
   */
  public async exportSubModels(parentModelId: Id64String): Promise<void> {
    return this.runScopedElementExport(async () =>
      this.exportSubModelsImpl(parentModelId)
    );
  }

  private async exportSubModelsImpl(parentModelId: Id64String): Promise<void> {
    Logger.logTrace(loggerCategory, `exportSubModels(${parentModelId})`);
    // Export DefinitionModels before other Models, each in ECInstanceId order.
    // Classifying in ECSQL avoids loading every sub-model here and again in exportModel.
    // Partition in JS: sorting on the classification in ECSQL raised peak native memory on many-model iModels.
    const sql = `
      SELECT ECInstanceId, IIF(ECClassId IS (${DefinitionModel.classFullName}), 1, 0) isDefinitionModel
      FROM ${Model.classFullName}
      WHERE ParentModel.Id=:parentModelId
      ORDER BY ECInstanceId`;
    const params = new QueryBinder().bindId("parentModelId", parentModelId);
    const definitionModelIds: Id64String[] = [];
    const otherModelIds: Id64String[] = [];
    for await (const row of this.sourceDb.createQueryReader(sql, params, {
      usePrimaryConn: true,
    })) {
      (row.isDefinitionModel ? definitionModelIds : otherModelIds).push(row.id);
    }
    for (const subModelId of [...definitionModelIds, ...otherModelIds]) {
      await this.exportModel(subModelId);
    }
  }

  /** Returns true if the specified element should be exported.
   * This considers the standard IModelExporter exclusion rules plus calls [IModelExportHandler.shouldExportElement]($transformer) for any custom exclusion rules.
   * @note This method is called from within [[exportChanges]] and [[exportAll]], so usually does not need to be called directly.
   */
  public async shouldExportElement(element: Element): Promise<boolean> {
    if (this._excludedElementIds.has(element.id)) {
      Logger.logInfo(loggerCategory, `Excluded element ${element.id} by Id`);
      return false;
    }
    if (
      element instanceof GeometricElement &&
      this._excludedElementCategoryIds.has(element.category)
    ) {
      Logger.logInfo(
        loggerCategory,
        `Excluded element ${element.id} by Category`
      );
      return false;
    }
    if (
      !this.wantTemplateModels &&
      element instanceof RecipeDefinitionElement
    ) {
      Logger.logInfo(
        loggerCategory,
        `Excluded RecipeDefinitionElement ${element.id} because wantTemplate=false`
      );
      return false;
    }
    for (const excludedElementClass of this._excludedElementClasses) {
      if (element instanceof excludedElementClass) {
        Logger.logInfo(
          loggerCategory,
          `Excluded element ${element.id} by class: ${excludedElementClass.classFullName}`
        );
        return false;
      }
    }
    // element has passed standard exclusion rules, now give handler a chance to accept/reject
    if (!(await this.handler.shouldExportElement(element))) {
      return false;
    }
    return true;
  }

  /** Export the specified element and its child elements (if applicable).
   * @note This method is called from [[exportChanges]] and [[exportAll]], so it only needs to be called directly when exporting a subset of an iModel.
   * @note ElementAspects are exported separately in owner-scoped groups, so their callbacks are not guaranteed to follow this element callback.
   */
  public async exportElement(elementId: Id64String): Promise<void> {
    return this.runScopedElementExport(async () =>
      this.exportElementImpl(elementId)
    );
  }

  private async exportElementImpl(elementId: Id64String): Promise<void> {
    if (!this.visitElements) {
      Logger.logTrace(
        loggerCategory,
        `visitElements=false, skipping exportElement(${elementId})`
      );
      return;
    }

    const childVisit = await this.exportElementShallow(elementId);
    if (childVisit === "visit") return this.exportChildElements(elementId);
    if (childVisit === "passThrough") {
      // The element's own filter result is decided later, if a changed descendant is reached.
      this._unchangedAncestors.push({ elementId });
      try {
        await this.exportChildElements(elementId);
      } finally {
        this._unchangedAncestors.pop();
      }
    }
  }

  /** Returns the filter result for an unchanged ancestor on the current change-processing path, or `undefined` if it has not been filtered.
   * @internal
   */
  public getUnchangedAncestorFilterResult(
    elementId: Id64String
  ): boolean | undefined {
    return this._unchangedAncestors.find(
      (ancestor) => ancestor.elementId === elementId
    )?.accepted;
  }

  /** Filters the unchanged ancestors of a changed element, top-down, once each.
   * @returns `false` if an ancestor is rejected.
   */
  private async acceptUnchangedAncestors(): Promise<boolean> {
    for (const ancestor of this._unchangedAncestors) {
      if (ancestor.accepted === undefined) {
        const element = this.sourceDb.elements.getElement({
          id: ancestor.elementId,
          wantGeometry: this.wantGeometry,
          wantBRepData: this.wantGeometry,
        });
        ancestor.accepted = await this.shouldExportElement(element);
        if (!ancestor.accepted)
          await this.handler.onSkipElement(ancestor.elementId);
      }
      if (!ancestor.accepted) return false;
    }
    return true;
  }

  /** Runs the export callbacks for a single element without visiting its children.
   * @returns how to continue with the element's children: skip them, visit them, or pass through an unchanged element to reach changed descendants.
   */
  private async exportElementShallow(
    elementId: Id64String
  ): Promise<"skip" | "visit" | "passThrough"> {
    // Descendants of a rejected unchanged ancestor are skipped, as in a full export.
    if (
      this._unchangedAncestors.some((ancestor) => ancestor.accepted === false)
    )
      return "skip";

    // Return early if the elementId is already excluded so it does not need to be loaded.
    if (this._excludedElementIds.has(elementId)) {
      Logger.logInfo(loggerCategory, `Excluded element ${elementId} by Id`);
      await this.handler.onSkipElement(elementId);
      return "skip";
    }

    const isUpdate = this._sourceDbChanges?.element.insertIds.has(elementId)
      ? false
      : this._sourceDbChanges?.element.updateIds.has(elementId)
        ? true
        : undefined;

    // An unchanged element may still connect a changed descendant to its model root.
    if (this._sourceDbChanges !== undefined && isUpdate === undefined)
      return "passThrough";

    if (!(await this.acceptUnchangedAncestors())) return "skip";

    const element = this.sourceDb.elements.getElement({
      id: elementId,
      wantGeometry: this.wantGeometry,
      wantBRepData: this.wantGeometry,
    });
    Logger.logTrace(
      loggerCategory,
      `exportElement(${
        element.id
      }, "${element.getDisplayLabel()}")${this.getChangeOpSuffix(isUpdate)}`
    );
    // the order and `await`ing of calls beyond here is depended upon by the IModelTransformer, which imports required references inside onExportElement
    if (await this.shouldExportElement(element)) {
      await this._elementAspectExportCoordinator.runHandlerCallback(
        async () => {
          await this.handler.onExportElement(element, isUpdate);
        }
      );
      await this.trackProgress();
      await this._elementAspectExportCoordinator.addAcceptedOwner(elementId);
      return "visit";
    }
    await this.handler.onSkipElement(element.id);
    return "skip";
  }

  /** Export the child elements of the specified element from the source iModel.
   * @note This method is called from [[exportChanges]] and [[exportAll]], so it only needs to be called directly when exporting a subset of an iModel.
   */
  public async exportChildElements(elementId: Id64String): Promise<void> {
    return this.runScopedElementExport(async () =>
      this.exportChildElementsImpl(elementId)
    );
  }

  private async exportChildElementsImpl(elementId: Id64String): Promise<void> {
    if (!this.visitElements) {
      Logger.logTrace(
        loggerCategory,
        `visitElements=false, skipping exportChildElements(${elementId})`
      );
      return;
    }
    if (this.canUseSetBasedTraversal()) {
      Logger.logTrace(loggerCategory, `exportChildElements(${elementId})`);
      // Seed the stream with direct children; the helper adds their descendants.
      return this.exportElementTreesStreamed(
        `SELECT e.ECInstanceId, 0 FROM ${Element.classFullName} e WHERE e.Parent.Id=:parentId`,
        new QueryBinder().bindId("parentId", elementId)
      );
    }

    let childElementIds: readonly Id64String[] | undefined;
    if (this.canUseChangedElementForest()) {
      const forest = await this.getChangedElementForest();
      if (forest !== undefined) {
        Logger.logTrace(
          loggerCategory,
          `exportChildElements(${elementId}) via changed-element index`
        );
        childElementIds = forest.getChildren(elementId);
      }
    }
    childElementIds ??= this.sourceDb.elements.queryChildren(elementId);

    if (childElementIds.length > 0) {
      Logger.logTrace(loggerCategory, `exportChildElements(${elementId})`);
      for (const childElementId of childElementIds) {
        await this.exportElement(childElementId);
      }
    }
  }

  /** Whether change processing may use the sparse hierarchy as the child-id source.
   * Custom traversal overrides retain the previous full element dispatch.
   */
  private canUseChangedElementForest(): boolean {
    return (
      this._sourceDbChanges !== undefined &&
      this._changedElementTraversal?.useForest === true &&
      this.hasDefaultElementTraversal()
    );
  }

  private getOverriddenElementTraversalMethods(): string[] {
    const methods: string[] = [];
    if (this.exportElement !== IModelExporter.prototype.exportElement)
      methods.push("exportElement");
    if (
      this.exportChildElements !== IModelExporter.prototype.exportChildElements
    )
      methods.push("exportChildElements");
    return methods;
  }

  private disableChangedElementForest(reason: string): void {
    if (!this._changedElementTraversal?.useForest) return;
    this._changedElementTraversal.useForest = false;
    Logger.logInfo(
      loggerCategory,
      `Using full element traversal for change processing because ${reason}.`
    );
  }

  private async createChangedElementForest(): Promise<
    ChangedElementForest | undefined
  > {
    nodeAssert(
      this._sourceDbChanges !== undefined,
      "changed-element traversal requires sourceDbChanges"
    );
    const excludedElementIds = this._excludedElementIds;
    const candidateCountUpperBound =
      this._sourceDbChanges.element.insertIds.size +
      this._sourceDbChanges.element.updateIds.size +
      excludedElementIds.size;
    if (candidateCountUpperBound > this._changedElementForestElementLimit) {
      this.disableChangedElementForest(
        `${candidateCountUpperBound} candidate element references exceed the ${this._changedElementForestElementLimit}-element in-memory index limit`
      );
      return undefined;
    }

    const forest = await ChangedElementForest.create(
      this.sourceDb,
      [
        ...this._sourceDbChanges.element.insertIds,
        ...this._sourceDbChanges.element.updateIds,
        ...excludedElementIds,
      ],
      this._changedElementForestElementLimit
    );
    if (forest === undefined) {
      this.disableChangedElementForest(
        `the required parent hierarchy exceeds the ${this._changedElementForestElementLimit}-element in-memory index limit`
      );
    }
    return forest;
  }

  private async getChangedElementForest(): Promise<
    ChangedElementForest | undefined
  > {
    const traversal = this._changedElementTraversal;
    nodeAssert(
      traversal !== undefined,
      "changed-element index requires an active traversal scope"
    );
    return (traversal.forest ??= this.createChangedElementForest());
  }

  /** Exports all aspects owned by the supplied elements. */
  private async exportAspectsForOwners(
    ownerElementIds: ReadonlySet<Id64String>
  ): Promise<void> {
    return this._elementAspectExportCoordinator.exportOwners(ownerElementIds);
  }

  private async filterOwnerElementIdsForAspectExport(
    ownerElementIds: ReadonlySet<Id64String>
  ): Promise<ReadonlySet<Id64String>> {
    if (ownerElementIds.size === 0) return new Set<Id64String>();

    const elementFacts =
      await this.queryAspectElementHierarchyFacts(ownerElementIds);
    const modelFacts = await this.queryAspectModelHierarchyFacts(
      new Set(
        [...elementFacts.values()].map((elementFact) => elementFact.modelId)
      )
    );
    await this.queryAspectElementFacts(
      new Set(modelFacts.keys()),
      elementFacts
    );

    const elementIds = new Set<Id64String>();
    for (const elementId of ownerElementIds) {
      if (
        this._skipPropagateChangesToRootElements &&
        this._rootElementIds.has(elementId)
      ) {
        continue;
      }
      if (
        await this.shouldExportElementHierarchyForAspect(
          elementId,
          elementFacts,
          modelFacts
        )
      ) {
        elementIds.add(elementId);
      }
    }
    return elementIds;
  }

  private async shouldExportElementHierarchyForAspect(
    elementId: Id64String,
    elementFacts: ReadonlyMap<Id64String, AspectElementFact>,
    modelFacts: ReadonlyMap<Id64String, AspectModelFact>
  ): Promise<boolean> {
    let elementFact = elementFacts.get(elementId);
    while (elementFact !== undefined) {
      if (
        !(await this.shouldExportElementForAspect(elementFact.id, elementFact))
      )
        return false;
      if (
        !(await this.shouldExportModelForAspect(
          elementFact.modelId,
          elementFacts,
          modelFacts
        ))
      ) {
        return false;
      }
      const parentId = elementFact.parentId;
      if (
        parentId === undefined ||
        (this._skipPropagateChangesToRootElements &&
          parentId === IModel.rootSubjectId)
      ) {
        return true;
      }
      elementFact = elementFacts.get(parentId);
    }
    return false;
  }

  private async shouldExportModelForAspect(
    modelId: Id64String,
    elementFacts: ReadonlyMap<Id64String, AspectElementFact>,
    modelFacts: ReadonlyMap<Id64String, AspectModelFact>
  ): Promise<boolean> {
    const modelFact = modelFacts.get(modelId);
    if (modelFact === undefined) {
      this.sourceDb.models.getModel(modelId);
      return false;
    }
    if (modelFact.isTemplate && !this.wantTemplateModels) return false;
    if (
      modelFact.id !== IModel.repositoryModelId &&
      modelFact.id !== IModel.dictionaryId &&
      modelFact.id !== "0xe" &&
      !(await this.shouldExportElementForAspect(
        modelFact.id,
        elementFacts.get(modelFact.id)
      ))
    ) {
      return false;
    }
    if (
      modelFact.parentModelId === undefined ||
      modelFact.parentModelId === modelFact.id
    ) {
      return true;
    }
    return this.shouldExportModelForAspect(
      modelFact.parentModelId,
      elementFacts,
      modelFacts
    );
  }

  private beginChangedElementTraversalScope(): boolean {
    if (
      this._sourceDbChanges === undefined ||
      this._changedElementTraversal !== undefined
    ) {
      return false;
    }

    this._changedElementTraversal = { useForest: true };

    const overriddenMethods = this.getOverriddenElementTraversalMethods();
    if (this.visitElements && overriddenMethods.length > 0) {
      this.disableChangedElementForest(
        `${overriddenMethods.join(" and ")} ${overriddenMethods.length === 1 ? "is" : "are"} overridden by the exporter subclass`
      );
    }
    return true;
  }

  private endChangedElementTraversalScope(): void {
    this._changedElementTraversal = undefined;
  }

  private async runScopedElementExport(
    exportElements: () => Promise<void>
  ): Promise<void> {
    const ownsChangedElementTraversal =
      this.beginChangedElementTraversalScope();
    try {
      await this._elementAspectExportCoordinator.run(exportElements);
    } finally {
      if (ownsChangedElementTraversal) this.endChangedElementTraversalScope();
    }
  }

  /** Apply the element export filter when deciding whether to process an aspect owner. @internal */
  private async shouldExportElementForAspect(
    elementId: Id64String,
    elementFact?: AspectElementFact
  ): Promise<boolean> {
    if (!this.visitElements) return false;

    if (
      this.shouldExportElement ===
        IModelExporter.prototype.shouldExportElement &&
      elementFact !== undefined &&
      !this.shouldExportElementFact(elementFact)
    ) {
      return false;
    }

    const element = this.sourceDb.elements.getElement({
      id: elementId,
      wantGeometry: false,
      wantBRepData: false,
    });
    return this.shouldExportElement(element);
  }

  private shouldExportElementFact(elementFact: AspectElementFact): boolean {
    if (this._excludedElementIds.has(elementFact.id)) {
      Logger.logInfo(
        loggerCategory,
        `Excluded element ${elementFact.id} by Id`
      );
      return false;
    }

    const elementClass = this.sourceDb.getJsClass<typeof Element>(
      elementFact.classFullName
    );
    if (
      (elementFact.classFullName === GeometricElement.classFullName ||
        elementClass.prototype instanceof GeometricElement) &&
      elementFact.categoryId !== undefined &&
      this._excludedElementCategoryIds.has(elementFact.categoryId)
    ) {
      Logger.logInfo(
        loggerCategory,
        `Excluded element ${elementFact.id} by Category`
      );
      return false;
    }
    if (
      !this.wantTemplateModels &&
      (elementFact.classFullName === RecipeDefinitionElement.classFullName ||
        elementClass.prototype instanceof RecipeDefinitionElement)
    ) {
      Logger.logInfo(
        loggerCategory,
        `Excluded RecipeDefinitionElement ${elementFact.id} because wantTemplate=false`
      );
      return false;
    }
    for (const excludedElementClass of this._excludedElementClasses) {
      if (
        elementFact.classFullName === excludedElementClass.classFullName ||
        elementClass.prototype instanceof excludedElementClass
      ) {
        Logger.logInfo(
          loggerCategory,
          `Excluded element ${elementFact.id} by class: ${excludedElementClass.classFullName}`
        );
        return false;
      }
    }
    return true;
  }

  private async queryAspectElementHierarchyFacts(
    elementIds: ReadonlySet<Id64String>
  ): Promise<Map<Id64String, AspectElementFact>> {
    const elementFacts = new Map<Id64String, AspectElementFact>();
    const queriedElementIds = new Set<Id64String>();
    let pendingElementIds = new Set(elementIds);
    while (pendingElementIds.size > 0) {
      const currentElementIds = pendingElementIds;
      pendingElementIds = new Set<Id64String>();
      await this.queryAspectElementFacts(currentElementIds, elementFacts);
      for (const elementId of currentElementIds)
        queriedElementIds.add(elementId);
      for (const elementId of currentElementIds) {
        const parentId = elementFacts.get(elementId)?.parentId;
        if (
          parentId !== undefined &&
          !queriedElementIds.has(parentId) &&
          !elementFacts.has(parentId)
        ) {
          pendingElementIds.add(parentId);
        }
      }
    }
    return elementFacts;
  }

  private async queryAspectElementFacts(
    elementIds: ReadonlySet<Id64String>,
    elementFacts: Map<Id64String, AspectElementFact>
  ): Promise<void> {
    const unqueriedElementIds = new Set(
      [...elementIds].filter((elementId) => !elementFacts.has(elementId))
    );
    if (unqueriedElementIds.size === 0) return;

    for (const elementIdBatch of this.getAspectOwnerIdBatches(
      unqueriedElementIds
    )) {
      const queryParams = new QueryBinder().bindIdSet(
        "elementIds",
        elementIdBatch
      );
      for await (const row of this.sourceDb.createQueryReader(
        `SELECT e.ECInstanceId id, e.Parent.Id parentId, e.Model.Id modelId,
                ec_className(e.ECClassId, 's') schemaName,
                ec_className(e.ECClassId, 'c') className
         FROM bis.Element e
         INNER JOIN IdSet(:elementIds) ids ON ids.id = e.ECInstanceId`,
        queryParams,
        { usePrimaryConn: true }
      )) {
        elementFacts.set(row.id, {
          id: row.id,
          parentId: row.parentId ?? undefined,
          modelId: row.modelId,
          classFullName: `${row.schemaName}:${row.className}`,
        });
      }
      if (this._excludedElementCategoryIds.size > 0) {
        const categoryQueryParams = new QueryBinder().bindIdSet(
          "elementIds",
          elementIdBatch
        );
        for await (const row of this.sourceDb.createQueryReader(
          `SELECT g.ECInstanceId id, g.Category.Id categoryId
           FROM bis.GeometricElement g
           INNER JOIN IdSet(:elementIds) ids ON ids.id = g.ECInstanceId`,
          categoryQueryParams,
          { usePrimaryConn: true }
        )) {
          const elementFact = elementFacts.get(row.id);
          if (elementFact !== undefined) {
            elementFact.categoryId = row.categoryId;
          }
        }
      }
    }
  }

  private async queryAspectModelHierarchyFacts(
    modelIds: ReadonlySet<Id64String>
  ): Promise<Map<Id64String, AspectModelFact>> {
    const modelFacts = new Map<Id64String, AspectModelFact>();
    const queriedModelIds = new Set<Id64String>();
    let pendingModelIds = new Set(modelIds);
    while (pendingModelIds.size > 0) {
      const currentModelIds = pendingModelIds;
      pendingModelIds = new Set<Id64String>();
      for (const modelIdBatch of this.getAspectOwnerIdBatches(
        currentModelIds
      )) {
        const queryParams = new QueryBinder().bindIdSet(
          "modelIds",
          modelIdBatch
        );
        for await (const row of this.sourceDb.createQueryReader(
          `SELECT model.ECInstanceId id, model.ParentModel.Id parentModelId, model.IsTemplate isTemplate
           FROM bis.Model model
           INNER JOIN IdSet(:modelIds) ids ON ids.id = model.ECInstanceId`,
          queryParams,
          { usePrimaryConn: true }
        )) {
          modelFacts.set(row.id, {
            id: row.id,
            parentModelId: row.parentModelId ?? undefined,
            isTemplate: row.isTemplate === true || row.isTemplate === 1,
          });
        }
      }
      for (const modelId of currentModelIds) queriedModelIds.add(modelId);
      for (const modelId of currentModelIds) {
        const parentModelId = modelFacts.get(modelId)?.parentModelId;
        if (
          parentModelId !== undefined &&
          !queriedModelIds.has(parentModelId) &&
          !modelFacts.has(parentModelId)
        ) {
          pendingModelIds.add(parentModelId);
        }
      }
    }
    return modelFacts;
  }

  private *getAspectOwnerIdBatches(
    ids: ReadonlySet<Id64String>
  ): Iterable<Id64Set> {
    let batch = new Set<Id64String>();
    for (const id of ids) {
      batch.add(id);
      if (batch.size === IModelExporter._elementAspectOwnerBatchSize) {
        yield batch;
        batch = new Set<Id64String>();
      }
    }
    if (batch.size > 0) yield batch;
  }

  /** Exports all relationships that subclass from the specified base class.
   * @note This method is called from [[exportChanges]] and [[exportAll]], so it only needs to be called directly when exporting a subset of an iModel.
   * @note This is the bulk traversal path. It hydrates relationships with one streaming query per page and calls [[exportRelationshipInstances]] once for each page; it does not call [[exportRelationship]] once per row.
   */
  public async exportRelationships(
    baseRelClassFullName: string
  ): Promise<void> {
    if (!this.visitRelationships) {
      Logger.logTrace(
        loggerCategory,
        "visitRelationships=false, skipping exportRelationships()"
      );
      return;
    }
    Logger.logTrace(
      loggerCategory,
      `exportRelationships(${baseRelClassFullName})`
    );

    const changedRelationshipIds =
      this._sourceDbChanges === undefined
        ? undefined
        : new Set<Id64String>([
            ...this._sourceDbChanges.relationship.insertIds,
            ...this._sourceDbChanges.relationship.updateIds,
          ]);
    if (changedRelationshipIds?.size === 0) {
      // Deleted relationships are handled by exportChanges after this traversal; they are no
      // longer present in the source iModel and must not cause a full relationship scan here.
      Logger.logTrace(
        loggerCategory,
        "No inserted or updated relationships, skipping exportRelationships()"
      );
      return;
    }

    const changedRelationshipJoin =
      changedRelationshipIds === undefined
        ? undefined
        : "INNER JOIN IdSet(:changedRelationshipIds) changed ON changed.id = r.ECInstanceId";
    const relationshipWhereClause =
      "s.ECInstanceId IS NOT NULL AND t.ECInstanceId IS NOT NULL";
    // Bound the async reader's retained raw rows while preserving batched query throughput.
    // Keyset pagination avoids rescanning rows returned by earlier batches.
    const relationshipQueryBatchSize = 1000;
    let lastRelationshipId: Id64String | undefined;
    while (true) {
      let rowsRead = 0;
      const whereClause =
        lastRelationshipId === undefined
          ? relationshipWhereClause
          : `${relationshipWhereClause} AND r.ECInstanceId > :lastRelationshipId`;
      // QueryBinder parameters are immutable after binding a name. Recreate the binder for each
      // keyset page so the changing boundary can be bound without redefining a property.
      const queryParams =
        changedRelationshipIds === undefined && lastRelationshipId === undefined
          ? undefined
          : new QueryBinder();
      if (queryParams !== undefined) {
        if (changedRelationshipIds !== undefined) {
          queryParams.bindIdSet(
            "changedRelationshipIds",
            changedRelationshipIds
          );
        }
        if (lastRelationshipId !== undefined) {
          queryParams.bindId("lastRelationshipId", lastRelationshipId);
        }
      }
      const reader = this.sourceDb.createQueryReader(
        this.getRelationshipQuery(
          baseRelClassFullName,
          "JOIN",
          whereClause,
          changedRelationshipJoin
        ),
        queryParams,
        {
          usePrimaryConn: true,
          limit: { count: relationshipQueryBatchSize },
        }
      );
      const page: ExportedRelationship[] = [];
      for await (const row of reader) {
        rowsRead++;
        const relInstanceId: Id64String = row.relInstanceId;
        lastRelationshipId = relInstanceId;
        const changesetFilter =
          this.checkRelationshipChangesetFilter(relInstanceId);
        if (!changesetFilter.skip) {
          page.push(
            this.hydrateRelationship(
              row.rawInstance,
              row.sourceFedGuid,
              row.targetFedGuid,
              changesetFilter.isUpdate
            )
          );
        }
        await this._yieldManager.allowYield();
      }
      // The page's reader is finished before the handler writes, so a handler can read or write the target freely.
      if (page.length > 0) await this.exportRelationshipInstances(page);
      if (rowsRead < relationshipQueryBatchSize) break;
    }
  }

  /** Builds the raw relationship query used by the bulk and targeted export paths. */
  private getRelationshipQuery(
    relClassFullName: string,
    endpointJoin: "JOIN" | "LEFT JOIN",
    whereClause: string,
    relationshipJoin?: string
  ): string {
    return `SELECT r.$ AS rawInstance, r.ECInstanceId AS relInstanceId, s.FederationGuid AS sourceFedGuid, t.FederationGuid AS targetFedGuid FROM ${relClassFullName} r
                  ${relationshipJoin ?? ""}
                  ${endpointJoin} bis.Element s ON s.ECInstanceId = r.SourceECInstanceId
                  ${endpointJoin} bis.Element t ON t.ECInstanceId = r.TargetECInstanceId
                  WHERE ${whereClause}
                  ORDER BY r.ECInstanceId
                  OPTIONS USE_JS_PROP_NAMES DO_NOT_TRUNCATE_BLOB`;
  }

  /** Applies the changeset filter (when exporting changes) to a relationship instance id.
   * @returns whether to skip the relationship, and whether the export is an update.
   */
  private checkRelationshipChangesetFilter(relInstanceId: Id64String): {
    skip: boolean;
    isUpdate: boolean | undefined;
  } {
    if (undefined === this._sourceDbChanges)
      return { skip: false, isUpdate: undefined };
    if (this._sourceDbChanges.relationship.insertIds.has(relInstanceId))
      return { skip: false, isUpdate: false };
    if (this._sourceDbChanges.relationship.updateIds.has(relInstanceId))
      return { skip: false, isUpdate: true };
    return { skip: true, isUpdate: undefined }; // not in changeset, don't export
  }

  /** Converts a raw `$` instance-access row into [RelationshipProps]($common). */
  private getRelationshipProps(rawInstance: unknown): RelationshipProps {
    const parsedRow: unknown =
      typeof rawInstance === "string"
        ? JSON.parse(rawInstance, Base64EncodedString.reviver)
        : rawInstance;
    if (!JsonUtils.isObject(parsedRow))
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.InvalidRelationshipData,
        },
        message: "Expected a Relationship instance query to return an object",
      });

    const row: Record<string, unknown> = {};
    for (const [key, value] of Object.entries(parsedRow)) {
      const ecPropertyName =
        key.length === 0 ? key : key[0].toUpperCase() + key.substring(1);
      row[ECJsNames.toJsName(ecPropertyName)] = value;
    }

    const className = row.className;
    if (typeof className !== "string")
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.InvalidRelationshipData,
        },
        message: "Expected a Relationship instance query to return a className",
      });

    row.classFullName = className.replace(".", ":");
    delete row.className;
    delete row.sourceClassName;
    delete row.targetClassName;
    return row as unknown as RelationshipProps;
  }

  /** Export one specified relationship from the source iModel.
   * @note This targeted path is separate from [[exportRelationships]], which traverses a class hierarchy. It uses the same raw instance query and passes endpoint FederationGuids to the handler.
   */
  public async exportRelationship(
    relClassFullName: string,
    relInstanceId: Id64String
  ): Promise<void> {
    if (!this.visitRelationships) {
      Logger.logTrace(
        loggerCategory,
        `visitRelationships=false, skipping exportRelationship(${relClassFullName}, ${relInstanceId})`
      );
      return;
    }
    const changesetFilter =
      this.checkRelationshipChangesetFilter(relInstanceId);
    if (changesetFilter.skip) return;

    const queryParams = new QueryBinder().bindId(
      "relInstanceId",
      relInstanceId
    );
    const reader = this.sourceDb.createQueryReader(
      this.getRelationshipQuery(
        relClassFullName,
        "LEFT JOIN",
        "r.ECInstanceId = :relInstanceId"
      ),
      queryParams,
      { usePrimaryConn: true }
    );
    if (await reader.step()) {
      const row = reader.current;
      await this.exportRelationshipInstances([
        this.hydrateRelationship(
          row.rawInstance,
          row.sourceFedGuid,
          row.targetFedGuid,
          changesetFilter.isUpdate
        ),
      ]);
      return;
    }

    // The LEFT JOIN query only returns no row when the relationship doesn't exist, so this throws core's not-found error.
    this.sourceDb.relationships.getInstance(relClassFullName, relInstanceId);
  }

  /** Hydrates a relationship query row into the form passed to the export pipeline. */
  private hydrateRelationship(
    rawInstance: unknown,
    sourceFedGuid: GuidString | null | undefined,
    targetFedGuid: GuidString | null | undefined,
    isUpdate: boolean | undefined
  ): ExportedRelationship {
    return {
      relationship: this.sourceDb.constructEntity<Relationship>(
        this.getRelationshipProps(rawInstance)
      ),
      isUpdate,
      endpointFedGuids: {
        source: sourceFedGuid ?? undefined,
        target: targetFedGuid ?? undefined,
      },
    };
  }

  /** Applies exclusion rules and [[IModelExportHandler.shouldExportRelationship]] to already-hydrated relationships, then passes the accepted ones to [[IModelExportHandler.onExportRelationships]] in one call.
   * @param relationships The candidate relationships, with the endpoint FederationGuids to pass to the handler.
   * @note This is the common protected hook used by both [[exportRelationship]] and [[exportRelationships]]. Most consumers should customize [[IModelExportHandler]] instead.
   */
  protected async exportRelationshipInstances(
    relationships: ReadonlyArray<ExportedRelationship>
  ): Promise<void> {
    const accepted: ExportedRelationship[] = [];
    for (const candidate of relationships) {
      if (await this.shouldExportRelationshipInstance(candidate.relationship))
        accepted.push(candidate);
    }
    if (accepted.length === 0) return;
    await this.handler.onExportRelationships(accepted);
    for (const _ of accepted) await this.trackProgress();
  }

  /** Returns whether a relationship passes the standard exclusion rules and [[IModelExportHandler.shouldExportRelationship]]. */
  private async shouldExportRelationshipInstance(
    relationship: Relationship
  ): Promise<boolean> {
    // passed changeset test, now apply standard exclusion rules
    Logger.logTrace(
      loggerCategory,
      `exportRelationship(${relationship.classFullName}, ${relationship.id})`
    );
    for (const excludedRelationshipClass of this._excludedRelationshipClasses) {
      if (relationship instanceof excludedRelationshipClass) {
        Logger.logInfo(
          loggerCategory,
          `Excluded relationship by class: ${excludedRelationshipClass.classFullName}`
        );
        return false;
      }
    }
    // relationship has passed standard exclusion rules, now give handler a chance to accept/reject export
    return this.handler.shouldExportRelationship(relationship);
  }

  /** Tracks incremental progress */
  private async trackProgress(): Promise<void> {
    this._progressCounter++;
    if (0 === this._progressCounter % this.progressInterval) {
      return this.handler.onProgress();
    }
  }
}

/**
 * Arguments for [[ChangedInstanceIds.initialize]]
 * @public
 */
export type ChangedInstanceIdsInitOptions = ExportChangesOptions & {
  iModel: BriefcaseDb;
};

/** Class for holding change information.
 * @public
 */
export class ChangedInstanceOps {
  public insertIds = new Set<Id64String>();
  public updateIds = new Set<Id64String>();
  public deleteIds = new Set<Id64String>();

  /** Initializes the object from IModelJsNative.ChangedInstanceOpsProps. */
  public addFromJson(
    val: IModelJsNative.ChangedInstanceOpsProps | undefined
  ): void {
    if (undefined !== val) {
      if (undefined !== val.insert && Array.isArray(val.insert))
        val.insert.forEach((id: Id64String) => this.insertIds.add(id));

      if (undefined !== val.update && Array.isArray(val.update))
        val.update.forEach((id: Id64String) => this.updateIds.add(id));

      if (undefined !== val.delete && Array.isArray(val.delete))
        val.delete.forEach((id: Id64String) => this.deleteIds.add(id));
    }
  }

  /**
   * Checks if empty.
   * @returns true if there no ids in the ChangedInstanceOps object.
   */
  public get isEmpty(): boolean {
    return (
      0 === this.insertIds.size &&
      0 === this.updateIds.size &&
      0 === this.deleteIds.size
    );
  }
}

/**
 * A change to one EC instance, for recording changes that don't come from a changeset reader.
 * @see [[ChangedInstanceIds.addChangeRecord]]
 * @beta
 */
export interface ChangeRecord {
  /** ID of the changed instance. */
  id: Id64String;
  /** EC class ID of the changed instance, used to tell elements, models, aspects, relationships, and CodeSpecs apart. */
  ecClassId: Id64String;
  /** The operation that changed the instance. */
  op: SqliteChangeOp;
  /**
   * For an aspect, the element that owns it. Required for a deleted aspect, because the source iModel no longer has it.
   * When undefined for an inserted or updated aspect, the owner is read from the source iModel.
   */
  aspectOwnerElementId?: Id64String;
}

/**
 * Class for discovering modified elements between 2 versions of an iModel.
 * @public
 */
export class ChangedInstanceIds {
  public codeSpec = new ChangedInstanceOps();
  public model = new ChangedInstanceOps();
  public element = new ChangedInstanceOps();
  public aspect = new ChangedInstanceOps();
  public relationship = new ChangedInstanceOps();
  public font = new ChangedInstanceOps();
  private _classKinds?: SourceClassKinds;
  private readonly _aspectOwnerElementIds = new Set<Id64String>();

  /** Element IDs that own the aspects represented by `aspect` changes.
   * @internal
   */
  public get aspectOwnerElementIds(): ReadonlySet<Id64String> {
    return this._aspectOwnerElementIds;
  }

  private _db: IModelDb;
  public constructor(db: IModelDb) {
    this._db = db;
  }

  /** Checks if there are any changes.
   * @returns true if there are any changes in the ChangedInstanceIds object.
   */
  public get hasChanges(): boolean {
    return (
      !this.codeSpec.isEmpty ||
      !this.model.isEmpty ||
      !this.element.isEmpty ||
      !this.aspect.isEmpty ||
      !this.relationship.isEmpty ||
      !this.font.isEmpty
    );
  }

  /**
   * Adds the provided [[ChangeInstance]] to the appropriate set of changes by class type (codeSpec, model, element, aspect, or relationship) maintained by this instance of ChangedInstanceIds.
   * If the same ECInstanceId is seen multiple times, the changedInstanceIds will be modified accordingly, i.e. if an id 'x' was updated but now we see 'x' was deleted, we will remove 'x'
   * from the set of updatedIds and add it to the set of deletedIds for the appropriate class type.
   * @param change Changed EC instance with the ID, operation, and EC class ID of the changed entity.
   */
  public async addChange(change: ChangeInstance): Promise<void> {
    return this.recordChange(change, undefined);
  }

  /**
   * Adds a change read from somewhere other than a changeset, such as a precomputed cache, like [[addChange]]
   * does for a changeset reader's [ChangeInstance]($backend). Add changes in the order they were made, so that,
   * for example, an insert followed by a delete of the same instance cancels out.
   * @throws [ITwinError]($bentley) with key `AspectOwnerRequired` if a deleted aspect has no `aspectOwnerElementId`.
   * @beta
   */
  public async addChangeRecord(change: ChangeRecord): Promise<void> {
    if (change.op === "Deleted" && change.aspectOwnerElementId === undefined) {
      this._classKinds ??= await SourceClassKinds.query(this._db);
      const kind = this._classKinds.kindOf(change.ecClassId);
      // The source no longer has the aspect, so without its owner the target aspect would silently stay.
      if (kind === "aspect" || kind === "externalSourceAspect")
        ITwinError.throwError({
          iTwinErrorId: {
            scope: IModelTransformerErrorScope,
            key: IModelTransformerError.AspectOwnerRequired,
          },
          message: `Deleted ElementAspect change ${change.id} requires the owning element ID.`,
        });
    }
    return this.applyChangeRecord(change, undefined);
  }

  private async recordChange(
    change: ChangeInstance,
    unresolvedAspectIds: Set<Id64String> | undefined
  ): Promise<void> {
    const ecClassId = change.ECClassId;
    if (ecClassId === undefined)
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.ChangedInstanceMetadataMissing,
        },
        message: `ECClassId was not found for id: ${change.ECInstanceId}! Table is : ${change.$meta.tables}`,
      });
    const changeType: SqliteChangeOp | undefined = change.$meta.op;
    if (changeType === undefined)
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.ChangedInstanceMetadataMissing,
        },
        message: `ChangeType was undefined for id: ${change.ECInstanceId}.`,
      });
    return this.applyChangeRecord(
      {
        id: change.ECInstanceId,
        ecClassId,
        op: changeType,
        aspectOwnerElementId: change.Element?.Id,
      },
      unresolvedAspectIds
    );
  }

  private async applyChangeRecord(
    change: ChangeRecord,
    unresolvedAspectIds: Set<Id64String> | undefined
  ): Promise<void> {
    // Await only the first time, so later changes are classified without yielding.
    this._classKinds ??= await SourceClassKinds.query(this._db);
    const { id, ecClassId, op } = change;
    switch (this._classKinds.kindOf(ecClassId)) {
      case "relationship":
        return this.handleChange(this.relationship, op, id);
      case "codeSpec":
        return this.handleChange(this.codeSpec, op, id);
      case "aspect":
      case "externalSourceAspect": {
        let ownerElementId = change.aspectOwnerElementId;
        if (ownerElementId === undefined) {
          if (unresolvedAspectIds !== undefined) unresolvedAspectIds.add(id);
          else ownerElementId = this.tryGetAspectOwnerElementId(id);
        }
        if (ownerElementId !== undefined)
          this._aspectOwnerElementIds.add(ownerElementId);
        return this.handleChange(this.aspect, op, id);
      }
      case "model":
        return this.handleChange(this.model, op, id);
      case "element":
        return this.handleChange(this.element, op, id);
      case "skippedRelationship":
      case undefined:
        return;
    }
  }

  private tryGetAspectOwnerElementId(
    aspectId: Id64String
  ): Id64String | undefined {
    try {
      return this._db.elements.getAspect(aspectId).element.id;
    } catch (error) {
      if (
        error instanceof IModelError &&
        error.errorNumber === IModelStatus.NotFound
      ) {
        return undefined;
      }
      throw error;
    }
  }

  /**
   * This method should only be called inside [[IModelTransformer.addCustomChanges]].
   * It adds the provided change to the element changes maintained by this instance of ChangedInstanceIds.
   * If the same ECInstanceId is seen multiple times, the changedInstanceIds will be modified accordingly, i.e. if an id 'x' was updated but now we see 'x' was deleted, we will remove 'x'
   * from the set of updatedIds and add it to the set of deletedIds for the appropriate class type.
   * @note Custom element 'Insert' and 'Update' will mark element's parent model hierarchy and their modeled elements as 'Updated' in [[ChangedInstanceIds.model]] and [[ChangedInstanceIds.element]]. Parent models have to be marked as 'Updated' to make sure that added change is not skipped by transformer. Transformer starts processing elements from RepositoryModel and then visits all child models. Modeled elements hierarchy is marked as updated to trigger their inserts in case a new model (or its parent) needs to be inserted.
   * @note Custom element 'Insert' will also mark element aspects and all element relationships as inserted.
   * @note It is the responsibility of the caller to ensure that the provided id is, in fact an element.
   * @note In most cases, this method does not need to be called. Its only for consumers to mimic changes as if they were found in a changeset, which should only be useful in certain cases such as the changing of filter criteria for a preexisting master branch relationship.
   * @note In data processing with filter criteria scenarios it is important to consistently filter out models and their modeled elements that were previously removed from target via [[addCustomModelChange]] or [[shouldExportElement]] apis.
   * @beta
   */
  public async addCustomElementChange(
    changeType: SqliteChangeOp,
    ids: Id64Arg
  ): Promise<void> {
    if (Id64.sizeOf(ids) === 0) {
      return;
    }

    for (const id of Id64.iterable(ids)) {
      this.handleChange(this.element, changeType, id);
    }

    if (changeType === "Deleted") {
      return;
    }

    const idsSet = Id64.toIdSet(ids, true);
    // Parent models have to be marked as 'Updated' to make sure that added change is not skipped by transformer. Transformer starts processing elements from RepositoryModel and then visits all child models.
    // Transformer handles update as insert if element is not found in target, for this reason modeled elements will be also marked as updated to trigger their inserts in case a new model (or its parent) needs to be inserted. Otherwise error would be thrown about missing modeled element while inserting new model.
    const parentModelIds = await this.markParentModelsAsUpdated(idsSet);

    // Aspects and relationships of inserted data needs to be marked as inserted otherwise those would not be exported
    if (changeType === "Inserted") {
      // Adding parents as well as we are not sure if those were inserted or updated
      parentModelIds.forEach((parentId) => {
        idsSet.add(parentId);
      });

      await this.markElementAspectsAsInserted(idsSet);
      // Marking only ElementRefersToElements.classFullName as only those are exported in exportRelationships()
      await this.markElementRelationshipsAsInserted(
        ElementRefersToElements.classFullName,
        idsSet
      );
    }
  }

  /**
   * Marks elements that are not in the target as inserted, with their aspects and [ElementRefersToElements]($backend) relationships.
   * Unlike [[addCustomElementChange]], this does not mark the modeled elements of the models that contain the elements, so a modeled element that is in the target is not exported.
   * @param elementIds The elements to mark as inserted.
   * @param modelIds The models to mark as updated, so that the export visits their contents. An updated model that is not in the target is inserted.
   * @internal
   */
  public async addMissingElementInserts(
    elementIds: Id64Set,
    modelIds: Iterable<Id64String>
  ): Promise<void> {
    for (const elementId of elementIds)
      this.handleChange(this.element, "Inserted", elementId);
    for (const modelId of modelIds)
      this.handleChange(this.model, "Updated", modelId);
    await this.markElementAspectsAsInserted(elementIds);
    await this.markElementRelationshipsAsInserted(
      ElementRefersToElements.classFullName,
      elementIds
    );
  }

  /**
   * This method should only be called inside [IModelTransformer.addCustomChanges].
   * Adds the provided change to the model changes maintained by this instance of ChangedInstanceIds.
   * If the same ECInstanceId is seen multiple times, the changedInstanceIds will be modified accordingly, i.e. if an id 'x' was updated but now we see 'x' was deleted, we will remove 'x'
   * from the set of updatedIds and add it to the set of deletedIds for the appropriate class type.
   * Will add same change to the model's modeledElement by calling [[ChangedInstanceIds.addCustomElementChange]] which will register more needed changes. This is to ensure the changes from the model and its modeledElement get exported together.
   * @note It is the responsibility of the caller to ensure that the provided id is, in fact a model.
   * @note In most cases, this method does not need to be called. Its only for consumers to mimic changes as if they were found in a changeset, which should only be useful in certain cases such as the changing of filter criteria for a preexisting master branch relationship.
   * @note In data processing with filter criteria scenarios it is important to consistently filter out models and their modeled elements that were previously removed from target via [[addCustomModelChange]] or [[shouldExportElement]] apis.
   * @beta
   */
  public async addCustomModelChange(
    changeType: SqliteChangeOp,
    ids: Id64Arg
  ): Promise<void> {
    // Also add the model's modeledElement to the element changes. The modeledElement and model go hand in hand and have the same id.
    await this.addCustomElementChange(changeType, ids);
    for (const id of Id64.iterable(ids)) {
      this.handleChange(this.model, changeType, id);
    }
  }

  /**
   * This method should only be called inside [IModelTransformer.addCustomChanges].
   * Adds the provided change to the aspect changes maintained by this instance of ChangedInstanceIds
   * If the same ECInstanceId is seen multiple times, the changedInstanceIds will be modified accordingly, i.e. if an id 'x' was updated but now we see 'x' was deleted, we will remove 'x'
   * from the set of updatedIds and add it to the set of deletedIds for the appropriate class type.
   * @note It is the responsibility of the caller to ensure that the provided id is, in fact an aspect.
   * @param elementIds Owning element IDs. Required when `changeType` is
   *        `Deleted` or the source aspect row is unavailable.
   * @note In most cases, this method does not need to be called. Its only for consumers to mimic changes as if they were found in a changeset, which should only be useful in certain cases such as the changing of filter criteria for a preexisting master branch relationship.
   * @beta
   */
  public addCustomAspectChange(
    changeType: SqliteChangeOp,
    ids: Id64Arg,
    elementIds?: Id64Arg
  ): void {
    if (elementIds !== undefined) {
      for (const elementId of Id64.iterable(elementIds)) {
        this._aspectOwnerElementIds.add(elementId);
      }
    }
    for (const id of Id64.iterable(ids)) {
      if (elementIds === undefined && changeType === "Deleted") {
        ITwinError.throwError({
          iTwinErrorId: {
            scope: IModelTransformerErrorScope,
            key: IModelTransformerError.AspectOwnerRequired,
          },
          message:
            "Custom deleted ElementAspect changes require the owning element ID.",
        });
      }
      if (elementIds === undefined && changeType !== "Deleted") {
        const ownerElementId = this.tryGetAspectOwnerElementId(id);
        if (ownerElementId === undefined) {
          ITwinError.throwError({
            iTwinErrorId: {
              scope: IModelTransformerErrorScope,
              key: IModelTransformerError.AspectOwnerRequired,
            },
            message:
              "Custom ElementAspect changes require the owning element ID when the source aspect is unavailable.",
          });
        }
        this._aspectOwnerElementIds.add(ownerElementId);
      }

      this.handleChange(this.aspect, changeType, id);
    }
  }

  private recordCustomAspectChange(
    changeType: SqliteChangeOp,
    aspectId: Id64String,
    ownerElementId: Id64String
  ): void {
    this._aspectOwnerElementIds.add(ownerElementId);
    this.handleChange(this.aspect, changeType, aspectId);
  }

  /**
   * There is an optimization in [IModelExporter.exportModelContents] which doesn't try to export elements within a model unless the model itself is marked as `Updated` or 'Inserted' in sourceDbChanges. This method is used in [[addCustomElementChange]] and [[addCustomModelChange]] to add the parent model hierarchy to the 'updatedIds' so that the custom element changes are exported.
   * Transformer will insert 'Updated' model to target if it does not exist there already. To handle such case, modeled elements of parent models are also marked as updated. This is done, because model can not be inserted without it's modeled element.
   */
  private async markParentModelsAsUpdated(elementIds: Id64Set) {
    const params = new QueryBinder().bindIdSet("elementIds", elementIds);

    const ecQuery = `
    WITH RECURSIVE hierarchy (parentId) AS (
        SELECT element.Model.Id
        FROM bis.Element element
        INNER JOIN IdSet(:elementIds) ids ON ids.id = element.ECInstanceId
        UNION
        SELECT ParentModel.id
        FROM bis.Model e
            INNER JOIN hierarchy h ON h.parentId = e.ECInstanceId
        )
        SELECT parentId FROM hierarchy where parentId is not null
    `;
    const parentModelIds = new Set<Id64String>();
    for await (const row of this._db.createQueryReader(ecQuery, params, {
      usePrimaryConn: true,
    })) {
      // Transformer handles update as insert when element does not exist in target.
      // Which means that in scenario where child and parent model are filtered out from target,
      // and child element is inserted trough custom change, its parent model will be marked as updated.
      // Transformer then will:
      //  1. Handle parent update as insert (since it does not exist in target).
      //  2. Will insert child element (otherwise this insert would be ignored due to missing parent).
      this.handleChange(this.model, "Updated", row.parentId);
      this.handleChange(this.element, "Updated", row.parentId);
      parentModelIds.add(row.parentId);
    }
    return parentModelIds;
  }

  private async markElementRelationshipsAsInserted(
    relationshipClassName: string,
    elementIds: Id64Set
  ) {
    const ecQuery = `SELECT relationship.ECInstanceId
        FROM ${relationshipClassName} relationship
        INNER JOIN IdSet(:elementIds) ids
          ON ids.id = relationship.TargetECInstanceId
        UNION
        SELECT relationship.ECInstanceId
        FROM ${relationshipClassName} relationship
        INNER JOIN IdSet(:elementIds) ids
          ON ids.id = relationship.SourceECInstanceId`;

    const queryBinder = new QueryBinder().bindIdSet("elementIds", elementIds);
    const queryReader = this._db.createQueryReader(ecQuery, queryBinder, {
      usePrimaryConn: true,
    });

    for await (const row of queryReader) {
      this.handleChange(this.relationship, "Inserted", row.ECInstanceId);
    }
  }

  private async markElementAspectsAsInserted(elementIds: Id64Set) {
    for (const aspectClassName of [
      ElementUniqueAspect.classFullName,
      ElementMultiAspect.classFullName,
    ]) {
      const ecQuery = `SELECT aspect.ECInstanceId, aspect.Element.Id
        FROM ${aspectClassName} aspect
        INNER JOIN IdSet(:elementIds) ids ON ids.id = aspect.Element.Id`;
      const queryBinder = new QueryBinder().bindIdSet("elementIds", elementIds);
      const queryReader = this._db.createQueryReader(ecQuery, queryBinder, {
        usePrimaryConn: true,
      });
      for await (const row of queryReader) {
        const [aspectId, elementId] = row.toArray();
        this.recordCustomAspectChange("Inserted", aspectId, elementId);
      }
    }
  }

  private handleChange(
    changedInstanceOps: ChangedInstanceOps,
    changeType: SqliteChangeOp,
    id: Id64String
  ) {
    // if changeType is a delete and we already have the id in the inserts then we can remove the id from the inserts.
    // if changeType is a delete and we already have the id in the updates then we can remove the id from the updates AND add it to the deletes.
    // if changeType is an insert and we already have the id in the deletes then we can remove the id from the deletes AND add it to the inserts.
    if (changeType === "Inserted") {
      changedInstanceOps.insertIds.add(id);
      changedInstanceOps.deleteIds.delete(id);
    } else if (changeType === "Updated") {
      if (!changedInstanceOps.insertIds.has(id))
        changedInstanceOps.updateIds.add(id);
    } else if (changeType === "Deleted") {
      // If we've inserted the entity at some point already and now we're seeing a delete. We can simply remove the entity from our inserted ids without adding it to deletedIds.
      if (changedInstanceOps.insertIds.has(id))
        changedInstanceOps.insertIds.delete(id);
      else {
        changedInstanceOps.updateIds.delete(id);
        changedInstanceOps.deleteIds.add(id);
      }
    }
  }

  /**
   * Initializes a new ChangedInstanceIds object with information taken from a range of changesets.
   * @public
   */
  public static async initialize(
    opts: ChangedInstanceIdsInitOptions
  ): Promise<ChangedInstanceIds | undefined> {
    if ("changedInstanceIds" in opts) return opts.changedInstanceIds;

    const iModelId = opts.iModel.iModelId;

    const startChangeset =
      "startChangeset" in opts ? opts.startChangeset : undefined;
    const changesetRanges: [number, number][] | undefined =
      startChangeset !== undefined
        ? [
            [
              startChangeset.index ??
                (
                  await BriefcaseManager.queryChangeset({
                    iModelId,
                    changeset: {
                      id: startChangeset.id ?? opts.iModel.changeset.id,
                    },
                  })
                ).index,
              opts.iModel.changeset.index ??
                (
                  await BriefcaseManager.queryChangeset({
                    iModelId,
                    changeset: { id: opts.iModel.changeset.id },
                  })
                ).index,
            ],
          ]
        : "changesetRanges" in opts
          ? opts.changesetRanges
          : undefined;
    const csFileProps =
      changesetRanges !== undefined
        ? (await ChangesetScanner.download(opts.iModel, changesetRanges)).flat()
        : "csFileProps" in opts
          ? opts.csFileProps
          : undefined;

    if (csFileProps === undefined) return undefined;

    const changedInstanceIds = new ChangedInstanceIds(opts.iModel);
    await ChangesetScanner.scan(opts.iModel, [csFileProps], {
      changedInstanceIds,
      collectDeletionRecords: false,
    });
    return changedInstanceIds;
  }

  /** Record an ordered batch, then resolve missing aspect owners against current source state.
   * @internal
   */
  public async addChanges(changes: Iterable<ChangeInstance>): Promise<void> {
    const unresolvedAspectIds = new Set<Id64String>();
    for (const change of changes)
      await this.recordChange(change, unresolvedAspectIds);
    // Only resolve missing owners from current source state. Changeset-provided
    // owners, including historical owners, were retained while recording changes.
    if (unresolvedAspectIds.size > 0) {
      this._db.withQueryReader(
        `WITH AspectIds AS (SELECT id FROM IdSet(:aspectIds))
         SELECT Element.Id FROM BisCore.ElementMultiAspect
         WHERE ECInstanceId IN (SELECT id FROM AspectIds)
         UNION ALL
         SELECT Element.Id FROM BisCore.ElementUniqueAspect
         WHERE ECInstanceId IN (SELECT id FROM AspectIds)`,
        (reader) => {
          while (reader.step())
            this._aspectOwnerElementIds.add(reader.current[0]);
        },
        new QueryBinder().bindIdSet("aspectIds", unresolvedAspectIds)
      );
    }
  }
}
