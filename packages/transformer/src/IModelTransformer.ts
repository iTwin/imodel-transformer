/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/
/** @packageDocumentation
 * @module iModels
 */
import * as path from "node:path";
import * as Semver from "semver";
import { strict as nodeAssert } from "node:assert";
import {
  assert,
  Guid,
  Id64,
  Id64Array,
  Id64Set,
  Id64String,
  IModelStatus,
  ITwinError,
  Logger,
  MarkRequired,
} from "@itwin/core-bentley";
import * as ECSchemaMetaData from "@itwin/ecschema-metadata";
import {
  Angle,
  AxisIndex,
  Matrix3d,
  Point3d,
  Transform,
  Vector3d,
} from "@itwin/core-geometry";
import {
  BriefcaseManager,
  ChangeSummaryManager,
  ChannelRootAspect,
  ConcreteEntity,
  DefinitionElement,
  DefinitionModel,
  DefinitionPartition,
  EditTxn,
  // eslint-disable-next-line @typescript-eslint/no-redeclare
  Element,
  ElementAspect,
  ElementMultiAspect,
  ElementRefersToElements,
  ElementUniqueAspect,
  Entity,
  EntityReferences,
  ExternalSourceAspect,
  GeometricElement,
  GeometricElement3d,
  IModelDb,
  IModelHost,
  InformationPartitionElement,
  KnownLocations,
  Model,
  RecipeDefinitionElement,
  Relationship,
  RelationshipProps,
  Schema,
  Subject,
} from "@itwin/core-backend";
import {
  ChangesetIndexAndId,
  Code,
  CodeProps,
  CodeSpec,
  ConcreteEntityTypes,
  ECJsNames,
  ElementAspectProps,
  ElementProps,
  EntityReference,
  ExternalSourceAspectProps,
  FontProps,
  GeometricElement3dProps,
  GeometricElementProps,
  Helmert2DWithZOffset,
  IModel,
  IModelError,
  ModelProps,
  Placement2d,
  Placement3d,
  QueryBinder,
  RelatedElement,
  SourceAndTarget,
} from "@itwin/core-common";
import {
  ChangedInstanceIds,
  ExportChangesOptions,
  ExportedRelationship,
  ExporterInitOptions,
  ExportSchemaResult,
  IModelExporter,
  IModelExportHandler,
  RelationshipEndpointFederationGuids,
} from "./IModelExporter.js";
import { relationshipEndpointsKey } from "./RelationshipEndpointsKey.js";
import { IModelImporter, OptimizeGeometryOptions } from "./IModelImporter.js";
import type { ElementAspectExportCompletion } from "./ElementAspectExportCoordinator.js";
import { TransformerLoggerCategory } from "./TransformerLoggerCategory.js";
import { IModelCloneContext } from "./IModelCloneContext.js";
import type { IModelTransformContext } from "./IModelTransformContext.js";
import { rangesFromRangeAndSkipped } from "./Algo.js";
import { SyncTypeResolver } from "./SyncTypeResolver.js";
import {
  isTransformerProvenanceAspect,
  ProvenanceManager,
} from "./ProvenanceManager.js";
import { DeletionTargetResolver } from "./DeletionTargetLookups.js";
import {
  NewerVersionSchemaImportStrategy,
  ProcessSchemasOptions,
} from "./schema-processing/SchemaProcessingStrategy.js";
import { SchemaProcessingCoordinator } from "./schema-processing/SchemaProcessingCoordinator.js";
import {
  ChangesetScanner,
  CollectedChanges,
  DeletionBatch,
  ElementDeletionRecord,
  ExternalSourceAspectDeletionRecord,
  RelationshipDeletionRecord,
} from "./ChangesetScanner.js";
import {
  IModelTransformerError,
  IModelTransformerErrorScope,
} from "./IModelTransformerError.js";

const loggerCategory: string = TransformerLoggerCategory.IModelTransformer;

/** Required arguments for the [[IModelTransformer]] constructor.
 * @beta
 */
export interface IModelTransformArgs {
  /** The source iModel or exporter to read elements from. */
  source: IModelDb | IModelExporter;
  /** The target for the transformation. Pass an [[EditTxn]] to have the transformer create a default [[IModelImporter]], or pass a pre-configured [[IModelImporter]]. */
  target: EditTxn | IModelImporter;
}

/** Options provided to the [[IModelTransformer]] constructor.
 * @beta
 * @note if adding an option, you must explicitly add its serialization to [[IModelTransformer.saveStateToFile]]!
 */
export interface IModelTransformOptions {
  /** The Id of the Element in the **target** iModel that represents the **source** repository as a whole and scopes its [ExternalSourceAspect]($backend) instances.
   * It is always a good idea to define this, although particularly necessary in any multi-source scenario such as multiple branches that reverse synchronize
   * or physical consolidation.
   */
  targetScopeElementId?: Id64String;

  /** Whether IModelTransformer records its provenance in the target.
   * Provenance tracks a target element back to its corresponding source element and is essential for [[IModelTransformer.process]] to work properly when [[IModelTransformOptions.argsForProcessChanges]] are provided.
   * Set to `false` only for snapshots or other one-time transformations.
   * @note See the [[includeSourceProvenance]] option for determining whether existing source provenance is cloned into the target.
   * @default true
   */
  enableProvenance?: boolean;

  /** Set to `true` to clone existing source provenance into the target.
   * @note See the [[enableProvenance]] option for determining whether new IModelTransformer provenance is recorded.
   * @note The default is `false` which means that existing provenance in the source will not be carried into the target.
   */
  includeSourceProvenance?: boolean;

  /** Flag that indicates whether or not the transformation process needs to consider the source geometry before cloning/transforming.
   * For standard cases, it is not required to load the source GeometryStream in JavaScript since the cloning happens in native code.
   * Also, the target GeometryStream will be available in JavaScript prior to insert.
   * @note If the source geometry affects the class mapping or transformation logic, then this flag should be set to `true`. The default is `false`.
   * @see [IModelExporter.wantGeometry]($transformer)
   */
  loadSourceGeometry?: boolean;

  /** Flag that indicates whether or not the transformation process should clone using binary geometry.
   *
   * Prefer to never to set this flag. If you need geometry changes, instead override [[IModelTransformer.onTransformElement]]
   * and provide an [ElementGeometryBuilderParams]($common) to the `elementGeometryBuilderParams`
   * property of [ElementProps]($common) instead, it is much faster. You can read geometry during the transformation by setting the
   * [[IModelTransformOptions.loadSourceGeometry]] property to `true`, and passing that to a [GeometryStreamIterator]($common)
   * @note this flag will be deprecated when `elementGeometryBuilderParams` is no longer an alpha API
   *
   * @default true
   */
  cloneUsingBinaryGeometry?: boolean;

  /** Flag that indicates that ids should be preserved while copying elements to the target
   * Intended only for pure-filter transforms, so you can keep parts of the source, while deleting others,
   * and element ids are guaranteed to be the same, (other entity ids are not, however)
   * @note The target must be empty.
   * @note It is invalid to insert elements during the transformation, do not use this with transformers that try to.
   * @note This does not preserve the ids of non-element entities such as link table relationships, or aspects, etc.
   * @default false
   * @beta
   */
  preserveElementIdsForFiltering?: boolean;

  /** The behavior to use when an element reference (id) is found stored as a reference on an element in the source,
   * but the referenced element does not actually exist in the source.
   * It is possible to craft an iModel with dangling references/invalidated relationships by, e.g., deleting certain
   * elements without fixing up references.
   *
   * @note "reject" will throw an error and reject the transformation upon finding this case.
   * @note "ignore" passes the issue down to consuming applications, iModels that have invalid element references
   *       like this can cause errors, and you should consider adding custom logic in your transformer to remove the
   *       reference depending on your use case.
   * @default "ignore"
   * @beta
   */
  danglingReferencesBehavior?: "reject" | "ignore";

  /** If defined, options to be supplied to [[IModelImporter.optimizeGeometry]] by [[IModelTransformer.process]]
   * as a post-processing step to optimize the geometry in the iModel.
   * @beta
   */
  optimizeGeometry?: OptimizeGeometryOptions;

  /**
   * force the insertion of external source aspects to provide provenance, even if there are federation guids
   * in the source that we can use. This can make some operations (like transforming new elements or initializing forks)
   * much slower due to needing to insert aspects, but prevents requiring change information for future merges.
   * @default false
   */
  forceExternalSourceAspectProvenance?: boolean;

  /**
   * Do not detach the change cache that we build. Use this if you want to do multiple transformations to
   * the same iModels, to avoid the performance cost of reinitializing the change cache which can be
   * expensive. You should only use this if you know the cache will be reused.
   * @note You must detach the change cache yourself.
   * @default false
   */
  noDetachChangeCache?: boolean;

  /**
   * Do not error out if a scoping ESA @see ExternalSourceAspectProps is found without a version or jsonProperties defined on that scoping ESA.
   * If true, the version and jsonproperties will be properly set on the scoping ESA @see TargetScopeProvenanceJsonProps after the transformer is complete.
   * These properties not being defined are a sign that this branching relationship was created with an older version of the transformer, and setting this option to 'unsafe-migrate' is not without risk.
   * Depending on the state of the branching relationship at the time of using this option, some data may be lost.
   * @note This should only need to be set to 'unsafe-migrate' at most once for a branching relationship. For future transformations on the branching relationship, the @see TargetScopeProvenanceJsonProps will be present.
   * @default "reject"
   */
  branchRelationshipDataBehavior?: "unsafe-migrate" | "reject";

  /**
   * Skip propagating changes made to the root subject, dictionaryModel and IModelImporter._realityDataSourceLinkPartitionStaticId (0xe)
   * If it is set to false, changes to root elements are propagated, the root subject name gets changed and leads to the iModelDb.name property being updated in .initializeiModelDb
   * @default true
   */
  skipPropagateChangesToRootElements?: boolean;

  /**
   * Arguments to use for the processing of changes. The args being defined or not defined will influence the behavior of @see [[IModelTransformer.process]].
   * @default undefined
   */
  argsForProcessChanges?: ProcessChangesOptions;

  /**
   * A flag that determines if spatial elements from the source db should be transformed if:
   * source and target iModel GCS/CRS data is the same, but they have differing additional transforms
   * source and target iModel ECEF locations differ
   * @default false
   */
  tryAlignGeolocation?: boolean;

  /** An optional [[EditTxn]] for write operations on the **source** iModel.
   * Only needed for reverse synchronization workflows where provenance must be written back to the source.
   * If not provided, the source iModel is treated as read-only.
   * Must be started before calling [[IModelTransformer.process]].
   * @beta
   */
  sourceEditTxn?: EditTxn;
}

/**
 * Data type for persisting change version information within provenance Scope ExternalSourceAspect.
 * Additionally, forward synchronization version is stored in Scope aspect's 'version' field.
 * @beta
 */
export interface TargetScopeProvenanceJsonProps {
  /** An array of changeset indices to ignore when doing a reverse sync. This array gets appended to during a forward sync and cleared
   *  during a reverse sync. Since a forward sync pushes a changeset to the branch db, the changeset pushed to the branch db
   *  by the forward sync isn't considered part of the changes made on the branch db and therefore doesn't need to be synced back to master
   *  during a forward sync.
   */
  pendingReverseSyncChangesetIndices: number[];
  /** An array of changeset indices to ignore when doing a forward sync. This array gets appended to during a reverse sync and cleared
   *  during a forward sync. Since a reverse sync pushes a changeset to the master db, the changeset pushed to the master db
   *  by the reverse sync isn't considered part of the changes made on the master db and therefore doesn't need to be synced back to the branch
   *  during a forward sync.
   */
  pendingSyncChangesetIndices: number[];
  /** the latest changesetid/index reverse synced into master */
  reverseSyncVersion: string;
}

/**
 * Get the Id64 held by a required reference.
 * [Element.requiredReferenceKeys]($backend) hold either a raw Id64String or a RelatedElement-like object with an `id` property.
 * @internal
 */
function requiredReferenceId(
  idContainer: Id64String | RelatedElement | undefined
): Id64String | undefined {
  if (idContainer === undefined) return undefined;
  if (typeof idContainer === "string") {
    assert(() => Id64.isValidId64(idContainer));
    return idContainer;
  }
  if (idContainer && typeof idContainer === "object" && "id" in idContainer)
    return idContainer.id;
  ITwinError.throwError({
    iTwinErrorId: {
      scope: IModelTransformerErrorScope,
      key: IModelTransformerError.InvalidEntityReference,
    },
    message: [
      `Id64 container '${JSON.stringify(idContainer)}' is unsupported.`,
      "Currently only singular Id64 strings or prop-like objects containing an 'id' property are supported.",
    ].join("\n"),
  });
}

/** Arguments you can pass to [[IModelTransformer.initialize]]
 * @beta
 */
export interface InitOptions {
  /**
   * Include changes from this changeset up through and including the current changeset.
   * @note To form a range of versions to process, set `startChangeset` for the start (inclusive)
   * of the desired range and open the source iModel as of the end (inclusive) of the desired range.
   * @default the current changeset of the sourceDb, if undefined
   */
  startChangeset?: {
    id?: string;
    index?: number;
  };
}

/**
 * Arguments used during [[IModelTransformer.process]] if provided in [[IModelTransformOptions.argsForProcessChanges]].
 * @beta
 */
export type ProcessChangesOptions = ExportChangesOptions & {
  /** how to save changes on the target. Must call `editTxn.saveChanges()` on the target EditTxn, should not edit the iModel */
  saveTargetChanges?: (transformer: IModelTransformer) => Promise<void>;
  /**
   * The forward sync 'version' to set on the scoping ESA @see ExternalSourceAspectProps upon startup, if the version property on the scoping ESA is undefined or empty string.
   * @note This option is not without risk! You must also set @see branchRelationshipDataBehavior to "unsafe-migrate".
   * @note This value is ignored if the version property on the scoping ESA is NOT undefined or empty string.
   * @default ""
   */
  unsafeFallbackSyncVersion?: string;
  /**
   * The reverse sync version to set on the scoping ESA @see TargetScopeProvenanceJsonProps upon startup, if the reverseSync property on the scoping ESA is undefined or empty string.
   * @note This option is not without risk! You must also set @see branchRelationshipDataBehavior to "unsafe-migrate".
   * @note This value is ignored if the reverseSyncVersion property on the scoping ESA is NOT undefined or empty string.
   * @default ""
   */
  unsafeFallbackReverseSyncVersion?: string;
  /**
   * Do not check that process (with [[IModelTransformOptions.argsForProcessChanges]] provided) is called from the next changeset index.
   * This is an unsafe option (e.g. it can cause data loss in future branch operations)
   * and you should not use it.
   * @default false
   */
  ignoreMissingChangesetsInSynchronizations?: boolean;
};

type ChangeDataState =
  "uninited" | "has-changes" | "no-changes" | "unconnected";

/** The class and federation GUID of a live source element. */
interface SourceElementIdentity {
  ecClassId: Id64String;
  federationGuid: string | undefined;
}

/**
 * @beta
 */
export interface RelationshipPropsForDelete {
  id: Id64String;
  classFullName: string;
}

/** Base class used to transform a source iModel into a different target iModel.
 * @see [iModel Transformation and Data Exchange]($docs/learning/transformer/index.md), [IModelExporter]($transformer), [IModelImporter]($transformer)
 * @beta
 */
export class IModelTransformer extends IModelExportHandler {
  /** The IModelExporter that will export from the source iModel. */
  public readonly exporter: IModelExporter;
  private readonly _schemaProcessingCoordinator: SchemaProcessingCoordinator;
  /** The IModelImporter that will import into the target iModel. */
  public readonly importer: IModelImporter;
  /** The normally read-only source iModel.
   * @note The source iModel will need to be read/write when provenance is being stored during a reverse synchronization.
   */
  public readonly sourceDb: IModelDb;
  /** The read/write target iModel. */
  public readonly targetDb: IModelDb;
  /** The supported transformation context for this transformer. */
  public get context(): IModelTransformContext {
    return this._cloneContext;
  }

  /** The clone context used by the transformer implementation. */
  private readonly _cloneContext: IModelCloneContext;
  /** The transform to be applied to the placement of spatial elements
   * This transform should be applied when:
   * - source and target db have different ECEF locations
   * - source and target db have matching GCS/CRS data, but differing `geographicCoordinateSystem.additionalTransform.helmert2DWithZOffset`
   * @note for ECEF transforms, this can only be used when source and target are linearly located imodels
   * @note for non linearly located imodels, this transform will be a linear transform derived from Helmert Transforms from the src and target iModels.
   * @beta
   */
  private _linearSpatialTransform?: Transform;
  /** The [[EditTxn]] used for write operations on the target iModel.
   * The caller is responsible for starting, committing or abandoning this transaction.
   * @beta
   */
  protected readonly _targetEditTxn: EditTxn;
  /** The optional [[EditTxn]] used for write operations on the source iModel during reverse synchronization.
   * @beta
   */
  protected readonly _sourceEditTxn?: EditTxn;
  private _syncTypeResolver!: SyncTypeResolver;
  protected _provenanceManager!: ProvenanceManager;

  /** The Id of the Element in the **target** iModel that represents the **source** repository as a whole and scopes its [ExternalSourceAspect]($backend) instances. */
  public get targetScopeElementId(): Id64String {
    return this._options.targetScopeElementId;
  }

  /** a set of elements for which source provenance will be explicitly tracked by ExternalSourceAspects */
  protected _elementsWithExplicitlyTrackedProvenance = new Set<Id64String>();

  protected _partiallyCommittedElementIds: Id64Set = new Set<Id64String>();
  protected _partiallyCommittedAspectIds: Id64Set = new Set<Id64String>();

  /**
   * Tracks target element IDs that were remapped by Code during the current
   * transformation pass. Used to prevent deletion of target elements that have been remapped
   * to a new source element in the same pass (e.g., when a source element is deleted and a
   * new one with the same properties is added, causing a remap to the same target).
   */
  private _targetElementIdsRemappedByCode: Id64Set = new Set<Id64String>();

  /**
   * Tracks target model IDs that were imported (inserted or updated) during the current
   * transformation pass. Used to prevent deletion of target models that have been recreated
   * in the same pass (e.g. when a partition element is recreated with a new model).
   */
  private _targetModelsImportedInCurrentTransform: Id64Set =
    new Set<Id64String>();

  /**
   * Target elements of source elements whose IDs a different source element reused, to delete once the changes are
   * exported. Maps each target element ID to the reused source element ID.
   */
  private _oldTargetsOfReusedSourceIds = new Map<Id64String, Id64String>();

  /** the options that were used to initialize this transformer */
  private readonly _options: MarkRequired<
    IModelTransformOptions,
    "targetScopeElementId" | "danglingReferencesBehavior" | "enableProvenance"
  >;
  private _changesetRanges: [number, number][] | undefined = undefined;
  /** Whether [[_changesetRanges]] leaves out changesets to skip that fall within the synchronization range. */
  private _changesetRangesOmitSkipped = false;

  /** The element classes that are considered to define provenance in the iModel */
  public static get provenanceElementClasses(): (typeof Entity)[] {
    return ProvenanceManager.provenanceElementClasses;
  }

  /** The element aspect classes that are considered to define provenance in the iModel */
  public static get provenanceElementAspectClasses(): (typeof Entity)[] {
    return ProvenanceManager.provenanceElementAspectClasses;
  }

  /** Construct a new IModelTransformer
   * @param args The required arguments including source and target.
   * @param options The options that specify how the transformation should be done.
   */
  public constructor(
    args: IModelTransformArgs,
    options?: IModelTransformOptions
  ) {
    super();

    const { source, target } = args;
    // initialize IModelTransformOptions
    this._options = {
      ...options,
      // non-falsy defaults
      cloneUsingBinaryGeometry: options?.cloneUsingBinaryGeometry ?? true,
      targetScopeElementId:
        options?.targetScopeElementId ?? IModel.rootSubjectId,
      danglingReferencesBehavior:
        options?.danglingReferencesBehavior ?? "ignore",
      enableProvenance: options?.enableProvenance ?? true,
      branchRelationshipDataBehavior:
        options?.branchRelationshipDataBehavior ?? "reject",
      skipPropagateChangesToRootElements:
        options?.skipPropagateChangesToRootElements ?? true,
      tryAlignGeolocation: options?.tryAlignGeolocation ?? false,
    };
    // check if authorization client is defined
    if (IModelHost.authorizationClient === undefined) {
      Logger.logWarning(
        loggerCategory,
        "Authorization client is not set in IModelHost. If the transformer needs an accessToken, then it will fail."
      );
    }
    // initialize exporter and sourceDb
    if (source instanceof IModelDb) {
      this.exporter = new IModelExporter(source);
    } else {
      this.exporter = source;
    }
    this.sourceDb = this.exporter.sourceDb;
    this.exporter.registerHandler(this);
    this.exporter.wantGeometry = options?.loadSourceGeometry ?? false; // optimization to not load source GeometryStreams by default
    if (!this._options.includeSourceProvenance) {
      // clone provenance from the source iModel into the target iModel?
      IModelTransformer.provenanceElementClasses.forEach((cls) =>
        this.exporter.excludeElementClass(cls.classFullName)
      );
      IModelTransformer.provenanceElementAspectClasses.forEach((cls) =>
        this.exporter.excludeElementAspectClass(cls.classFullName)
      );
    }
    this.exporter.excludeElementAspectClass(ChannelRootAspect.classFullName); // Channel boundaries within the source iModel are not relevant to the target iModel
    this.exporter.excludeElementAspectClass("BisCore:TextAnnotationData"); // This ElementAspect is auto-created by the BisCore:TextAnnotation2d/3d element handlers
    // initialize importer and targetDb
    if (target instanceof EditTxn) {
      this.importer = new IModelImporter(target, {
        preserveElementIdsForFiltering:
          this._options.preserveElementIdsForFiltering,
        skipPropagateChangesToRootElements:
          this._options.skipPropagateChangesToRootElements,
      });
    } else {
      this.importer = target;
      this.validateSharedOptionsMatch();
    }
    this.targetDb = this.importer.targetDb;
    this._targetEditTxn = this.importer.editTxn;
    this._sourceEditTxn = options?.sourceEditTxn;
    this._schemaProcessingCoordinator = new SchemaProcessingCoordinator({
      exporter: this.exporter,
      targetDb: this.targetDb,
      getSchemaExportDirectory: () => this._schemaExportDir,
      shouldExportSchema: async (schemaKey) =>
        this.shouldExportSchema(schemaKey),
      serializeSourceSchema: async (schema) => this.onExportSchema(schema),
    });
    this.exporter.elementAspectExportCoordinator.setPreparation(
      async (excludedClasses, elementIds) =>
        this.prepareElementAspects(excludedClasses, elementIds)
    );
    // create the IModelCloneContext, it must be initialized later
    this._cloneContext = new IModelCloneContext(this.sourceDb, this.targetDb);
    this.importer.registerEntityExistenceCache(
      this._cloneContext.existenceCache
    );

    this.setCodeValueBehavior("exact");
    this._syncTypeResolver = new SyncTypeResolver(
      this.sourceDb,
      this.targetDb,
      this._options.targetScopeElementId,
      !!this._options.argsForProcessChanges
    );
    this._provenanceManager = new ProvenanceManager(
      this._options.targetScopeElementId,
      this._options,
      this._cloneContext,
      this._syncTypeResolver,
      this._targetEditTxn,
      this._sourceEditTxn
    );
    if (this._options.tryAlignGeolocation) {
      if (
        this.sourceDb.geographicCoordinateSystem ||
        this.targetDb.geographicCoordinateSystem
      ) {
        Logger.logTrace(
          loggerCategory,
          "Aligning Additional transforms between imodels due to imodels containing GeographicCoordinateSystem data"
        );
        this._linearSpatialTransform =
          this.calculateTransformFromHelmertTransforms();
      } else if (this.sourceDb.ecefLocation && this.targetDb.ecefLocation) {
        Logger.logTrace(
          loggerCategory,
          "Aligning ECEF Location's between imodels due to imodels not containing GeographicCoordinateSystem data"
        );
        this._linearSpatialTransform = this.calculateEcefTransform();
      } else
        Logger.logTrace(
          loggerCategory,
          "No Geolcation data to align, both GCS and ECEF are undefined"
        );
    }
  }

  /** validates that the importer set on the transformer has the same values for its shared options as the transformer.
   *  @note This expects that the importer is already set on the transformer.
   */
  private validateSharedOptionsMatch() {
    if (
      Boolean(this._options.preserveElementIdsForFiltering) !==
      this.importer.options.preserveElementIdsForFiltering
    ) {
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.ImporterOptionMismatch,
        },
        message:
          "A custom importer was passed as a target but its 'preserveElementIdsForFiltering' option is out of sync with the transformer's option.",
      });
    }
    if (
      Boolean(this._options.skipPropagateChangesToRootElements) !==
      this.importer.options.skipPropagateChangesToRootElements
    ) {
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.ImporterOptionMismatch,
        },
        message:
          "A custom importer was passed as a target but its 'skipPropagateChangesToRootElements' option is out of sync with the transformer's option.",
      });
    }
  }

  /** Dispose any native resources associated with this IModelTransformer. */
  public dispose(): void {
    Logger.logTrace(loggerCategory, "dispose()");
    this.importer.unregisterEntityExistenceCache(
      this._cloneContext.existenceCache
    );
    this._cloneContext.existenceCache.clear();
    this._cloneContext[Symbol.dispose]();
  }

  /** Log current settings that affect IModelTransformer's behavior. */
  private logSettings(): void {
    Logger.logInfo(
      TransformerLoggerCategory.IModelExporter,
      `this.exporter.visitElements=${this.exporter.visitElements}`
    );
    Logger.logInfo(
      TransformerLoggerCategory.IModelExporter,
      `this.exporter.visitRelationships=${this.exporter.visitRelationships}`
    );
    Logger.logInfo(
      TransformerLoggerCategory.IModelExporter,
      `this.exporter.wantGeometry=${this.exporter.wantGeometry}`
    );
    Logger.logInfo(
      TransformerLoggerCategory.IModelExporter,
      `this.exporter.wantSystemSchemas=${this.exporter.wantSystemSchemas}`
    );
    Logger.logInfo(
      TransformerLoggerCategory.IModelExporter,
      `this.exporter.wantTemplateModels=${this.exporter.wantTemplateModels}`
    );
    Logger.logInfo(
      loggerCategory,
      `this.targetScopeElementId=${this.targetScopeElementId}`
    );
    Logger.logInfo(
      loggerCategory,
      `this._enableProvenance=${this._options.enableProvenance}`
    );
    Logger.logInfo(
      loggerCategory,
      `this._includeSourceProvenance=${this._options.includeSourceProvenance}`
    );
    Logger.logInfo(
      loggerCategory,
      `this._cloneUsingBinaryGeometry=${this._options.cloneUsingBinaryGeometry}`
    );
    Logger.logInfo(
      TransformerLoggerCategory.IModelImporter,
      `this.importer.autoExtendProjectExtents=${JSON.stringify(
        this.importer.options.autoExtendProjectExtents
      )}`
    );
    Logger.logInfo(
      TransformerLoggerCategory.IModelImporter,
      `this.importer.simplifyElementGeometry=${this.importer.options.simplifyElementGeometry}`
    );
  }

  /**
   * Previously the transformer would insert provenance always pointing to the "target" relationship.
   * It should (and now by default does) instead insert provenance pointing to the provenanceSource
   * SEE: https://github.com/iTwin/imodel-transformer/issues/54
   * This exists only to facilitate testing that the transformer can handle the older, flawed method
   */
  private _forceOldRelationshipProvenanceMethod = false;

  /** Create an ExternalSourceAspectProps in a standard way for an Element in an iModel --> iModel transformation. */
  public async initElementProvenance(
    sourceElementId: Id64String,
    targetElementId: Id64String
  ): Promise<ExternalSourceAspectProps> {
    return this._provenanceManager.initElementProvenance(
      sourceElementId,
      targetElementId
    );
  }

  /** the changeset in the scoping element's source version found for this transformation
   * @note the version depends on whether this is a reverse synchronization or not, as
   * it is stored separately for both synchronization directions.
   * @note empty string and -1 for changeset and index if it has never been transformed
   * @note empty string and -1 for changeset and index if it was transformed before federation guid update (pre 1.x) and @see [[IModelTransformOptions.branchRelationshipDataBehavior]] === "unsafe-migrate".
   * @throws if the version is not found in a preexisting scope aspect and @see [[IModelTransformOptions.branchRelationshipDataBehavior]] !== "unsafe-migrate"
   */
  protected async getSynchronizationVersion(): Promise<ChangesetIndexAndId> {
    return this._provenanceManager.getSynchronizationVersion();
  }

  /**
   * @returns provenance scope aspect if it exists in the provenanceDb.
   * Provenance scope aspect is created and inserted into provenanceDb when [[initScopeProvenance]] is invoked.
   */
  protected async tryGetProvenanceScopeAspect(): Promise<
    ExternalSourceAspect | undefined
  > {
    return this._provenanceManager.tryGetProvenanceScopeAspect();
  }

  /**
   * Make sure there are no conflicting other scope-type external source aspects on the *target scope element*,
   * If there are none at all, insert one, then this must be a first synchronization.
   */
  protected async initScopeProvenance(): Promise<void> {
    return this._provenanceManager.initScopeProvenance();
  }

  /**
   * Get the IModelDb where provenance (ExternalSourceAspects) is stored.
   * This will be targetDb except when it is a reverse synchronization, in which case it will be sourceDb.
   */
  public async getProvenanceDb(): Promise<IModelDb> {
    return (await this.getIsReverseSynchronization())
      ? this.sourceDb
      : this.targetDb;
  }

  /**
   * Get whether this is a reverse synchronization.
   */
  public async getIsReverseSynchronization(): Promise<boolean> {
    return (await this._syncTypeResolver.getSyncType()) === "reverse";
  }

  /**
   * Get whether this is a forward synchronization.
   */
  public async getIsForwardSynchronization(): Promise<boolean> {
    return (await this._syncTypeResolver.getSyncType()) === "forward";
  }

  /**
   * Updates the synchronization version on the scope ESA.
   */
  public async updateSynchronizationVersion({
    initializeReverseSyncVersion = false,
  } = {}) {
    return this._provenanceManager.updateSynchronizationVersion({
      initializeReverseSyncVersion,
      sourceChangeDataState: this._sourceChangeDataState,
    });
  }

  /** Returns `true` if *brute force* delete detections should be run.
   * @note This is only called if [[IModelTransformOptions.forceExternalSourceAspectProvenance]] option is true
   * @note Not relevant for [[process]] when [[IModelTransformOptions.argsForProcessChanges]] are provided and change history is known.
   */
  protected async shouldDetectDeletes(): Promise<boolean> {
    return (await this._syncTypeResolver.getSyncType()) === "not-sync";
  }

  /** Transform the specified sourceElement into ElementProps for the target iModel.
   * @param sourceElement The Element from the source iModel to transform.
   * @returns ElementProps for the target iModel.
   * @note A subclass can override this method to provide custom transform behavior.
   * @note This can be called more than once for an element in arbitrary order, so it should not have side-effects.
   */
  public async onTransformElement(
    sourceElement: Element
  ): Promise<ElementProps> {
    Logger.logTrace(
      loggerCategory,
      `onTransformElement(${
        sourceElement.id
      }) "${sourceElement.getDisplayLabel()}"`
    );
    const targetElementProps: ElementProps =
      await this._cloneContext.cloneElement(sourceElement, {
        binaryGeometry: this._options.cloneUsingBinaryGeometry,
        // write cleared values so that updating an existing target element clears them too
        explicitClears: true,
      });
    // Special case: source element is the root subject
    if (sourceElement.id === IModel.rootSubjectId) {
      const targetElementId: string = this.context.findTargetElementId(
        sourceElement.id
      );
      // When remapping rootSubject from source to non root subject in target, the code.scope gets remapped incorrectly.
      // This is because the rootSubject has no parent and its code.scope is unique in that it is the id of itself.
      // For all other subjects which do have parents the code.scope and its parent should be in agreement.
      if (
        targetElementId !== Id64.invalid &&
        targetElementId !== IModel.rootSubjectId
      ) {
        const targetElement =
          this.targetDb.elements.getElement(targetElementId);
        targetElementProps.parent =
          targetElement.parent ?? targetElementProps.parent;
        targetElementProps.code.scope = targetElement.code.scope;
      }
    }
    if (sourceElement instanceof Subject) {
      if (targetElementProps.jsonProperties?.Subject?.Job) {
        // don't propagate source channels into target (legacy bridge case)
        targetElementProps.jsonProperties.Subject.Job = undefined;
      }
    }

    if (
      this._linearSpatialTransform !== undefined &&
      sourceElement instanceof GeometricElement3d
    ) {
      // can check the sourceElement since this IModelTransformer does not remap classes
      const placement = Placement3d.fromJSON(
        (targetElementProps as GeometricElement3dProps).placement
      );

      if (placement.isValid) {
        placement.multiplyTransform(this._linearSpatialTransform);
        (targetElementProps as GeometricElement3dProps).placement = placement;
      }
    }
    return targetElementProps;
  }

  /**
   * Calculate the transform between two ECEF locations
   * @param srcDb
   * @param targetDb
   * @returns Transform that converts relative coordinates in the source iModel to relative coordinates in the target iModel.
   * @note This can only be used if both source and target iModels are linearly located
   */
  public calculateEcefTransform(): Transform | undefined {
    const srcEcefLoc = this.sourceDb.ecefLocation;
    const targetEcefLoc = this.targetDb.ecefLocation;

    if (srcEcefLoc === undefined || targetEcefLoc === undefined) {
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.GeolocationUnavailable,
        },
        message:
          "Both source and target ECEF locations must be defined to calculate the transform.",
      });
    }
    if (srcEcefLoc.getTransform().isAlmostEqual(targetEcefLoc.getTransform())) {
      Logger.logTrace(
        loggerCategory,
        "ECEF data is already aligned. No spatial transforms needed."
      );
      return undefined;
    }

    const srcSpatialToECEF = srcEcefLoc.getTransform(); // converts relative to ECEF in relation to source
    const targetECEFToSpatial = targetEcefLoc.getTransform().inverse(); // converts ECEF to relative in relation to target
    if (!targetECEFToSpatial) {
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.GeolocationUnavailable,
        },
        message: "Failed to invert target ECEF transform.",
      });
    }
    const ecefTransform =
      targetECEFToSpatial.multiplyTransformTransform(srcSpatialToECEF); // chain both transforms

    return ecefTransform;
  }

  public static convertHelmertToTransform(
    helmert: Helmert2DWithZOffset | undefined
  ): Transform {
    if (!helmert) {
      return Transform.createIdentity();
    }

    const rotationXY = Matrix3d.createRotationAroundAxisIndex(
      AxisIndex.Z,
      Angle.createDegrees(helmert?.rotDeg)
    );
    rotationXY.scaleColumnsInPlace(helmert.scale, helmert.scale, 1.0);
    const translation = Vector3d.create(
      helmert.translationX,
      helmert.translationY,
      helmert.translationZ
    );
    const helmertTransform = Transform.createRefs(translation, rotationXY);

    return helmertTransform;
  }

  public calculateTransformFromHelmertTransforms(): Transform | undefined {
    if (
      this.sourceDb.geographicCoordinateSystem?.horizontalCRS === undefined ||
      this.sourceDb.geographicCoordinateSystem?.verticalCRS === undefined
    ) {
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.GeographicCoordinateSystemUnavailable,
        },
        message:
          "Source iModel does not have a geographic coordinate system defined.",
      });
    }
    if (
      this.targetDb.geographicCoordinateSystem?.horizontalCRS === undefined ||
      this.targetDb.geographicCoordinateSystem.verticalCRS === undefined
    ) {
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.GeographicCoordinateSystemUnavailable,
        },
        message:
          "Target iModel does not have a geographic coordinate system defined.",
      });
    }
    if (
      !this.sourceDb.geographicCoordinateSystem.horizontalCRS.equals(
        this.targetDb.geographicCoordinateSystem.horizontalCRS
      ) ||
      !this.sourceDb.geographicCoordinateSystem.verticalCRS.equals(
        this.targetDb.geographicCoordinateSystem.verticalCRS
      )
    ) {
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.GeographicCoordinateSystemMismatch,
        },
        message:
          "Source and target geographic coordinate systems must match to calculate the spatial transform.",
      });
    }
    if (
      this.sourceDb.geographicCoordinateSystem.additionalTransform ===
      this.targetDb.geographicCoordinateSystem.additionalTransform
    ) {
      Logger.logTrace(
        loggerCategory,
        "Geolocation data is already aligned. No spatial transforms needed."
      );
      return undefined;
    }

    const srcScale =
      this.sourceDb.geographicCoordinateSystem.additionalTransform
        ?.helmert2DWithZOffset?.scale ?? 1;
    const targetScale =
      this.targetDb.geographicCoordinateSystem.additionalTransform
        ?.helmert2DWithZOffset?.scale ?? 1;

    if (srcScale !== targetScale) {
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.GeographicCoordinateSystemMismatch,
        },
        message:
          "Spatial transform is non rigid. Source and target Helmert transforms must have the same scale to calculate a rigid spatial transform.",
      });
    }

    const srcTransform = IModelTransformer.convertHelmertToTransform(
      this.sourceDb.geographicCoordinateSystem.additionalTransform
        ?.helmert2DWithZOffset
    ); // moves elements to where src helmert transform would move them at render time
    const targetTransformInv = IModelTransformer.convertHelmertToTransform(
      this.targetDb.geographicCoordinateSystem.additionalTransform
        ?.helmert2DWithZOffset
    ).inverse(); // negates target helmert transform that is applied at render time

    if (!targetTransformInv) {
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.GeolocationUnavailable,
        },
        message: "Failed to invert target Helmert transform.",
      });
    }

    const combinedTransform =
      targetTransformInv.multiplyTransformTransform(srcTransform);

    return combinedTransform;
  }

  // if undefined, it can be initialized by calling [[this.prepareSourceChanges]]
  private _deletedSourceRelationshipData?: Map<
    Id64String,
    {
      sourceIdInTarget?: Id64String;
      targetIdInTarget?: Id64String;
      classFullName: Id64String;
      relId?: Id64String;
      provenanceAspectId?: Id64String;
    }
  > = undefined;

  /** Target relationship ids and target endpoint keys of [[_deletedSourceRelationshipData]] entries, for fast matching in [[onExportRelationships]]. */
  private _pendingRelationshipDeleteTargets = new Set<string>();

  /** Target relationships that this run imported from a source relationship and that a pending relationship delete also resolves to.
   * A source relationship deleted and recreated with the same endpoints maps to the same target relationship, which must not be deleted.
   */
  private _reimportedTargetRelationshipIds = new Set<Id64String>();

  /** Same-iModel only: whether elements of an ECClassId are non-recipe DefinitionElements that are reused in place. */
  private readonly _sameIModelReusableDefinitionClasses = new Map<
    Id64String,
    boolean
  >();

  private isSameIModelReusableDefinition(elementId: Id64String): boolean {
    // Reading ECClassId through a cached SQLite statement avoids loading the whole referenced element.
    // bis_Element holds every element, and the primary connection sees uncommitted inserts.
    const classId = this.sourceDb.withPreparedSqliteStatement(
      "SELECT ECClassId FROM bis_Element WHERE Id=?",
      (stmt) => {
        stmt.bindId(1, elementId);
        return stmt.nextRow() ? stmt.getValueId(0) : undefined;
      }
    );
    if (classId === undefined) return false;
    let isReusable = this._sameIModelReusableDefinitionClasses.get(classId);
    if (isReusable === undefined) {
      // Class inheritance needs EC metadata, so classify each class once in ECSQL.
      isReusable = this.sourceDb.withQueryReader(
        `SELECT 1 FROM ${DefinitionElement.classFullName}
         WHERE ECInstanceId=? AND ECClassId IS NOT (${RecipeDefinitionElement.classFullName})`,
        (reader) => reader.step(),
        QueryBinder.from([elementId])
      );
      this._sameIModelReusableDefinitionClasses.set(classId, isReusable);
    }
    return isReusable;
  }

  /** Returns true if a change within sourceElement is detected.
   * @param sourceElement The Element from the source iModel
   * @note A subclass can override this method to provide custom change detection behavior.
   * @note During change processing, elements not present in the changeset are short-circuited
   * in the exporter before reaching this method. To add elements to the changeset programmatically,
   * use [[addCustomChanges]] rather than overriding this method to expand processing.
   */
  protected hasElementChanged(sourceElement: Element): boolean {
    const sourceDbChanges = this.exporter.sourceDbChanges;
    return (
      !sourceDbChanges || // are we processing changes? if not then element is considered as changed
      sourceDbChanges.element.insertIds.has(sourceElement.id) ||
      sourceDbChanges.element.updateIds.has(sourceElement.id)
    );
  }

  protected async completePartiallyCommittedElements() {
    for (const sourceElementId of this._partiallyCommittedElementIds) {
      const sourceElement = this.sourceDb.elements.getElement({
        id: sourceElementId,
        wantGeometry: this.exporter.wantGeometry,
        wantBRepData: this.exporter.wantGeometry,
      });
      const targetId = this.context.findTargetElementId(sourceElementId);
      if (Id64.isInvalid(targetId)) {
        throw new Error(
          `source-target element mapping not found for element "${sourceElementId}" when completing partially committed elements. This is a bug.`
        );
      }

      const targetProps = await this.onTransformElement(sourceElement);
      this._targetEditTxn.updateElement({ ...targetProps, id: targetId });
    }
  }

  protected async completePartiallyCommittedAspects() {
    for (const sourceAspectId of this._partiallyCommittedAspectIds) {
      const sourceAspect = this.sourceDb.elements.getAspect(sourceAspectId);
      const targetAspectId = this.context.findTargetAspectId(sourceAspectId);
      if (Id64.isInvalid(targetAspectId)) {
        throw new Error(
          `source-target aspect mapping not found for aspect "${sourceAspectId}" when completing partially committed aspects. This is a bug.`
        );
      }
      const targetAspectProps =
        await this.onTransformElementAspect(sourceAspect);
      this._targetEditTxn.updateAspect({
        ...targetAspectProps,
        id: targetAspectId,
      });
    }
  }

  /** An exported source element or model exists, so later references to it need no source query.
   * Aspects are not recorded: they are rarely referenced, and they are usually the largest group.
   */
  private markSourceEntityExists(entity: Element | Model): void {
    if (this._options.danglingReferencesBehavior !== "reject") return;
    this._cloneContext.existenceCache.markExists(
      this.sourceDb,
      EntityReferences.from(entity)
    );
  }

  private async doAllReferencesExistInTarget(entity: ConcreteEntity) {
    let allReferencesExist = true;
    const checkedReferences: EntityReference[] = [];
    for (const referenceId of entity.getReferenceIds()) {
      const referencedEntityId = EntityReferences.toId64(referenceId);
      if (
        referencedEntityId === IModel.repositoryModelId ||
        referencedEntityId === IModel.dictionaryId ||
        referencedEntityId === "0xe"
      ) {
        continue;
      }

      if (
        allReferencesExist &&
        !EntityReferences.isValid(
          await this.context.findTargetEntityId(referenceId)
        )
      ) {
        // if we care about references existing then we cannot return early and must check all other references.
        if (this._options.danglingReferencesBehavior === "ignore") {
          return false;
        }
        allReferencesExist = false;
      }

      if (this._options.danglingReferencesBehavior === "reject") {
        checkedReferences.push(referenceId);
      }
    }
    if (checkedReferences.length > 0) {
      await this.assertReferencesExistInSource(checkedReferences, entity);
    }
    return allReferencesExist;
  }

  /** Assert that all `referenceIds` exist in the source iModel, batching the existence
   * queries by entity type and caching positive results for the rest of the run.
   */
  private async assertReferencesExistInSource(
    referenceIds: EntityReference[],
    entity: ConcreteEntity
  ) {
    const found = await this._cloneContext.existenceCache.existsAll(
      this.sourceDb,
      referenceIds
    );
    for (const referenceId of referenceIds) {
      if (!found.has(referenceId)) {
        ITwinError.throwError({
          iTwinErrorId: {
            scope: IModelTransformerErrorScope,
            key: IModelTransformerError.DanglingReference,
          },
          message: [
            `Found a reference to an element "${referenceId}" that doesn't exist while looking for references of "${entity.id}".`,
            "This must have been caused by an upstream application that changed the iModel.",
            "You can set the IModelTransformOptions.danglingReferencesBehavior option to 'ignore' to ignore this,",
            `and the referenceId found on "${entity.id}" will not be carried over to corresponding target element.`,
          ].join("\n"),
        });
      }
    }
  }

  /** Cause the specified Element and its child Elements (if applicable) to be exported from the source iModel and imported into the target iModel.
   * @param sourceElementId Identifies the Element from the source iModel to import.
   * @note This method is called from [[process]], so it only needs to be called directly when processing a subset of an iModel.
   * @note After composing subset processing calls, call [[IModelImporter.finalize]] before saving target changes.
   */
  public async processElement(sourceElementId: Id64String): Promise<void> {
    await this.initialize();
    if (sourceElementId === IModel.rootSubjectId) {
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.RootSubjectNotProcessable,
        },
        message: "The root Subject should not be directly imported",
      });
    }
    return this.processScopedElementExport(async () =>
      this.exporter.exportElement(sourceElementId)
    );
  }

  /** Import child elements into the target IModelDb
   * @param sourceElementId Import the child elements of this element in the source IModelDb.
   * @note This method is called from [[process]], so it only needs to be called directly when processing a subset of an iModel.
   * @note After composing subset processing calls, call [[IModelImporter.finalize]] before saving target changes.
   */
  public async processChildElements(
    sourceElementId: Id64String
  ): Promise<void> {
    await this.initialize();
    return this.processScopedElementExport(async () =>
      this.exporter.exportChildElements(sourceElementId)
    );
  }

  private async processScopedElementExport(
    exportElements: () => Promise<void>
  ): Promise<void> {
    await this.exporter.elementAspectExportCoordinator.run(exportElements);
  }

  /** Override of [IModelExportHandler.shouldExportElement]($transformer) that is called to determine if an element should be exported from the source iModel.
   * @note Reaching this point means that the element has passed the standard exclusion checks in IModelExporter.
   */
  public override async shouldExportElement(
    _sourceElement: Element
  ): Promise<boolean> {
    return true;
  }

  /**
   * If they haven't been already, import all of the required references
   * Called from [[onExportElement]] before the element itself is transformed.
   */
  private async preExportElement(sourceElement: Element): Promise<void> {
    if (!this.hasElementChanged(sourceElement)) {
      Logger.logTrace(
        loggerCategory,
        `Skipping unchanged element (${sourceElement.id}, ${sourceElement.getDisplayLabel()}).`
      );
      return;
    }

    const elemClass = sourceElement.constructor as typeof Element;
    const unresolvedReferences: Id64String[] = [];
    for (const referenceKey of elemClass.requiredReferenceKeys) {
      // For now we just consider all required references to be elements (as they are in biscore), and do not support
      // entities that refuse to be inserted without a different kind of entity (e.g. aspect or relationship) first being inserted
      const referenceType = elemClass.requiredReferenceKeyTypeMap[referenceKey];
      assert(
        referenceType === ConcreteEntityTypes.Element ||
          referenceType === ConcreteEntityTypes.Model
      );
      const referenceId = requiredReferenceId(
        sourceElement.asAny[referenceKey]
      );
      if (
        referenceId === undefined ||
        referenceId === Id64.invalid ||
        referenceId === IModel.rootSubjectId // not allowed to directly export the root subject
      )
        continue;
      // Within the same iModel, reuse existing DefinitionElements instead of copying them.
      // Same-iModel transformations, including TemplateModelCloner, rely on this.
      // This also replaces any existing mapping for the definition with an identity mapping.
      if (
        !this.context.isBetweenIModels &&
        this.isSameIModelReusableDefinition(referenceId)
      )
        this.context.remapElement(referenceId, referenceId);
      if (!Id64.isValid(this.context.findTargetElementId(referenceId)))
        unresolvedReferences.push(referenceId);
    }

    for (const reference of unresolvedReferences) {
      const processState = await this.getElemTransformState(reference);
      if (processState.needsElemImport)
        await this.resolveRequiredElement(sourceElement.id, reference);
      if (processState.needsModelImport)
        await this.exporter.exportModel(reference);
    }
  }

  /** Makes sure an element that a changed element requires is mapped in the target before the changed element is imported.
   * A changed required element is exported. An unchanged one is only looked up in the target: change processing does not insert it, and exporting it would visit its children, which can include the element that requires it.
   * @throws [[IModelTransformerError.DependencyMappingMissing]] if the required element is still not mapped.
   */
  private async resolveRequiredElement(
    elementId: Id64String,
    referenceId: Id64String
  ): Promise<void> {
    const changes = this.exporter.sourceDbChanges;
    const referenceChanged =
      changes === undefined ||
      changes.element.insertIds.has(referenceId) ||
      changes.element.updateIds.has(referenceId);
    let accepted = true;
    if (referenceChanged) {
      await this.exporter.exportElement(referenceId);
    } else {
      const reference = this.sourceDb.elements.getElement({
        id: referenceId,
        wantGeometry: this.exporter.wantGeometry,
        wantBRepData: this.exporter.wantGeometry,
      });
      // A required parent reached by the traversal has already been filtered.
      accepted =
        this.exporter.getUnchangedAncestorFilterResult(referenceId) ??
        (await this.exporter.shouldExportElement(reference));
      if (accepted)
        await this.findExistingTargetElement(
          reference,
          await this.onTransformElement(reference)
        );
    }
    if (Id64.isValid(this.context.findTargetElementId(referenceId))) return;

    let message: string;
    if (referenceChanged)
      message = `Element ${elementId} requires element ${referenceId}, which was not exported because the export filter rejects it or one of its ancestors. Accept element ${referenceId} and its ancestors, or reject element ${elementId}.`;
    else if (accepted)
      message = `Element ${elementId} requires unchanged element ${referenceId}, which is not in the target iModel. Change processing does not insert unchanged elements; to insert element ${referenceId}, add it in addCustomChanges.`;
    else
      message = `Element ${elementId} requires element ${referenceId}, which the export filter rejects. Accept element ${referenceId}, or reject element ${elementId} and every element that requires it.`;
    ITwinError.throwError({
      iTwinErrorId: {
        scope: IModelTransformerErrorScope,
        key: IModelTransformerError.DependencyMappingMissing,
      },
      message,
    });
  }

  /** Finds the existing target element for a source element by FederationGuid, then by Code, and records the mapping.
   * @note Updates `targetElementProps.code` as the Code lookup requires.
   * @returns the target element's id, or `Id64.invalid` if none is found.
   */
  private async findExistingTargetElement(
    sourceElement: Element,
    targetElementProps: ElementProps
  ): Promise<Id64String> {
    if (
      this.context.isBetweenIModels &&
      sourceElement.federationGuid !== undefined
    ) {
      const targetElementId = this.targetDb.elements.getIdFromFederationGuid(
        sourceElement.federationGuid
      );
      if (
        targetElementId !== undefined &&
        Id64.isValid(targetElementId) &&
        this._oldTargetsOfReusedSourceIds.get(targetElementId) ===
          sourceElement.id
      ) {
        // The element that reused this ID kept the deleted element's FederationGuid, so it matches the old target,
        // which may have a different class. Delete the old target now so the new element can be inserted with it.
        await this.deleteOldTargetOfReusedSourceId(targetElementId);
      } else if (
        targetElementId !== undefined &&
        Id64.isValid(targetElementId)
      ) {
        this.context.remapElement(sourceElement.id, targetElementId); // record that the targetElement was found
        return targetElementId;
      }
    }

    // check by Code as long as the CodeScope is valid (invalid means a missing reference so not worth checking)
    if (!Id64.isValidId64(targetElementProps.code.scope)) return Id64.invalid;
    // respond the same way to undefined code value as the @see Code class, but don't use that class because it trims
    // whitespace from the value, and there are iModels out there with untrimmed whitespace that we ought not to trim
    targetElementProps.code.value = targetElementProps.code.value ?? "";
    // empty code values are stored as NULL and are never unique, so they cannot identify an existing target element
    if (Code.isEmpty(targetElementProps.code)) return Id64.invalid;
    const maybeTargetElementId = this.queryElementIdByCode(
      this.targetDb,
      targetElementProps.code as Required<CodeProps>
    );
    if (maybeTargetElementId === undefined) return Id64.invalid;
    const maybeTargetElem =
      this.targetDb.elements.getElement(maybeTargetElementId);
    if (maybeTargetElem.classFullName !== targetElementProps.classFullName) {
      // An old target of a reused source element ID would be deleted later anyway. Delete it now so the element is
      // inserted with its Code.
      if (
        this._oldTargetsOfReusedSourceIds.has(maybeTargetElementId) &&
        (await this.deleteOldTargetOfReusedSourceId(maybeTargetElementId))
      )
        return Id64.invalid;
      targetElementProps.code = Code.createEmpty(); // clear out invalid code
      return Id64.invalid;
    }
    // ensure code remapping doesn't change the target class
    this.context.remapElement(sourceElement.id, maybeTargetElementId); // record that the targetElement was found by Code
    this._targetElementIdsRemappedByCode.add(maybeTargetElementId);
    return maybeTargetElementId;
  }

  private async getElemTransformState(elementId: Id64String) {
    const dbHasModel = async (db: IModelDb, id: Id64String) => {
      const maybeModelId = EntityReferences.fromEntityType(
        id,
        ConcreteEntityTypes.Model
      );
      return this._cloneContext.existenceCache.exists(db, maybeModelId);
    };
    const isSubModeled = await dbHasModel(this.sourceDb, elementId);
    const idOfElemInTarget = this.context.findTargetElementId(elementId);
    const isElemInTarget = Id64.invalid !== idOfElemInTarget;
    const needsModelImport =
      isSubModeled &&
      (!isElemInTarget || !(await dbHasModel(this.targetDb, idOfElemInTarget)));
    return { needsElemImport: !isElemInTarget, needsModelImport };
  }

  // In iTwin js 5.x Elements.queryElementIdByCode() uses Code class to query id:
  // https://github.com/iTwin/itwinjs-core/blob/master/core/backend/src/IModelDb.ts#L2779
  // Code class constructor trims white spaces from code value.
  // Custom implementation of queryElementIdByCode() was added to support querying elements with code values that have trailing whitespaces.
  // It queries bis_Element through a cached SQLite statement, because creating an ECSQL reader per element is slow
  // and the cached ECSQL API (withPreparedStatement) is deprecated. Results match the ECSQL query because CodeValue
  // is COLLATE NOCASE, ix_bis_Element_Code is unique, and the primary connection sees uncommitted target inserts.
  private queryElementIdByCode(
    iModel: IModelDb,
    code: Required<CodeProps>
  ): Id64String | undefined {
    if (Id64.isInvalid(code.spec))
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.InvalidCode,
        },
        message: "Invalid CodeSpec",
      });

    if (code.value === undefined)
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.InvalidCode,
        },
        message: "Invalid Code",
      });

    return iModel.withPreparedSqliteStatement(
      "SELECT Id FROM bis_Element WHERE CodeSpecId=? AND CodeScopeId=? AND CodeValue=?",
      (stmt) => {
        stmt.bindId(1, code.spec);
        stmt.bindId(2, Id64.fromString(code.scope));
        stmt.bindString(3, code.value);
        return stmt.nextRow() ? stmt.getValueId(0) : undefined;
      }
    );
  }

  /** Override of [IModelExportHandler.onExportElement]($transformer) that imports an element into the target iModel when it is exported from the source iModel.
   * This override first imports any required references that are not yet mapped in the target, then calls [[onTransformElement]] and [IModelImporter.importElement]($transformer) to update the target iModel.
   * @note Overrides must call `super.onExportElement` to keep required-reference import.
   */
  public override async onExportElement(sourceElement: Element): Promise<void> {
    await this.preExportElement(sourceElement);
    this.markSourceEntityExists(sourceElement);
    let targetElementId = this.context.findTargetElementId(sourceElement.id);
    const targetElementProps = await this.onTransformElement(sourceElement);

    // if an existing remapping was not yet found, check by FederationGuid and then by Code
    if (!Id64.isValid(targetElementId))
      targetElementId = await this.findExistingTargetElement(
        sourceElement,
        targetElementProps
      );

    if (!this.hasElementChanged(sourceElement)) {
      Logger.logTrace(
        loggerCategory,
        `Skipping unchanged element (${sourceElement.id}, ${sourceElement.getDisplayLabel()}).`
      );
      return;
    }

    if (!(await this.doAllReferencesExistInTarget(sourceElement))) {
      this._partiallyCommittedElementIds.add(sourceElement.id);
    }

    // targetElementId will be valid (indicating update) or undefined (indicating insert)
    targetElementProps.id = Id64.isValid(targetElementId)
      ? targetElementId
      : undefined;

    if (this._options.preserveElementIdsForFiltering) {
      const isValid = Id64.isValid(targetElementId);
      if (isValid && targetElementId !== sourceElement.id) {
        // Element found with different id
        ITwinError.throwError({
          iTwinErrorId: {
            scope: IModelTransformerErrorScope,
            key: IModelTransformerError.ElementIdNotPreservable,
          },
          message: `Element id(${sourceElement.id}) cannot be preserved. Found a different mapping(${targetElementId}) from source element`,
        });
      } else if (isValid && targetElementId === sourceElement.id) {
        // targetElementId is valid (indicating update)
        this.importer.markElementToUpdateDuringPreserveIds(sourceElement.id);
      } else if (!isValid) {
        const sourceInTargetElemProps =
          this.targetDb.elements.tryGetElementProps(sourceElement.id);

        // if we don't find mapping for source element in target(invalid) but another element with source id exists in target
        if (sourceInTargetElemProps) {
          // Element id is already taken by another element
          ITwinError.throwError({
            iTwinErrorId: {
              scope: IModelTransformerErrorScope,
              key: IModelTransformerError.ElementIdNotPreservable,
            },
            message: `Element id(${sourceElement.id}) cannot be preserved. An unrelated element in the target already uses id: ${sourceElement.id}`,
          });
        } else {
          // Element id in target is available to be remapped
          targetElementProps.id = sourceElement.id;
        }
      }
    }

    await this.importer.importElement(targetElementProps);

    if (targetElementProps.id === undefined) {
      throw new Error(
        "targetElementProps.id should be assigned by importElement"
      );
    }
    this.context.remapElement(sourceElement.id, targetElementProps.id);
    if (this.sourceDb === this.targetDb) {
      this._cloneContext.existenceCache.markExists(
        this.targetDb,
        EntityReferences.fromEntityType(
          targetElementProps.id,
          ConcreteEntityTypes.Element
        )
      );
    }

    // the transformer does not currently 'split' or 'join' any elements, therefore, it does not
    // insert external source aspects because federation guids are sufficient for this.
    // Other transformer subclasses must insert the appropriate aspect (as provided by a TBD API)
    // when splitting/joining elements
    // physical consolidation is an example of a 'joining' transform
    // FIXME: verify at finalization time that we don't lose provenance on new elements
    // FIXME: make public and improve `initElementProvenance` API for usage by consolidators
    const provenanceDb = await this.getProvenanceDb();
    const provenanceEditTxn =
      await this._provenanceManager.getProvenanceEditTxn();
    if (this._options.enableProvenance) {
      const provenance:
        string | MarkRequired<ExternalSourceAspectProps, "id"> | undefined =
        this._options.forceExternalSourceAspectProvenance ||
        this._elementsWithExplicitlyTrackedProvenance.has(sourceElement.id)
          ? undefined
          : sourceElement.federationGuid;
      if (!provenance) {
        const aspectProps = await this.initElementProvenance(
          sourceElement.id,
          targetElementProps.id
        );
        const foundEsaProps =
          await ProvenanceManager.queryScopeExternalSourceAspect(
            provenanceDb,
            aspectProps
          );
        if (foundEsaProps === undefined)
          aspectProps.id = provenanceEditTxn.insertAspect(aspectProps);
        else {
          // Since initElementProvenance sets a property 'version' on the aspectProps that we wish to persist in the provenanceDb, only grab the id from the foundEsaProps.
          aspectProps.id = foundEsaProps.aspectId;
          provenanceEditTxn.updateAspect(aspectProps);
        }
      }
    }
  }

  /**
   * Maps the deleted source element IDs and passes the target IDs to the importer as one set, together with the target
   * elements of deleted source elements whose IDs a different element reused. Those reused IDs aren't in
   * `sourceElementIds`, and this is called with an empty set when only such target elements need deleting.
   */
  public override async onDeleteElements(
    sourceElementIds: ReadonlySet<Id64String>
  ): Promise<void> {
    const targetElementIds = this.takeOldTargetsOfReusedSourceIds();
    for (const sourceElementId of sourceElementIds) {
      const targetElementId = this.context.findTargetElementId(sourceElementId);
      if (
        Id64.isValidId64(targetElementId) &&
        !this._targetElementIdsRemappedByCode.has(targetElementId)
      ) {
        targetElementIds.add(targetElementId);
      }
    }
    await this.importer.deleteElements(targetElementIds);
  }

  /**
   * Takes the old target elements of reused source element IDs that still need deleting. Skips a target that a source
   * element was mapped to during this transformation, by Code or because the reused ID's new element was.
   */
  private takeOldTargetsOfReusedSourceIds(): Set<Id64String> {
    const targetElementIds = new Set<Id64String>();
    for (const [targetElementId, sourceElementId] of this
      ._oldTargetsOfReusedSourceIds) {
      if (
        !this._targetElementIdsRemappedByCode.has(targetElementId) &&
        this.context.findTargetElementId(sourceElementId) !== targetElementId
      )
        targetElementIds.add(targetElementId);
    }
    this._oldTargetsOfReusedSourceIds.clear();
    return targetElementIds;
  }

  /**
   * Deletes an old target of a reused source element ID before the other deletions, when an element of another class
   * matches it by FederationGuid or Code and needs that identity.
   * @returns whether the target was deleted. The importer keeps a target that something else still uses.
   */
  private async deleteOldTargetOfReusedSourceId(
    targetElementId: Id64String
  ): Promise<boolean> {
    this._oldTargetsOfReusedSourceIds.delete(targetElementId);
    await this.importer.deleteElements(new Set([targetElementId]));
    return (
      this.targetDb.elements.tryGetElementProps(targetElementId) === undefined
    );
  }

  /** Override of [IModelExportHandler.onExportModel]($transformer) that is called when a Model should be exported from the source iModel.
   * This override calls [[onTransformModel]] and then [IModelImporter.importModel]($transformer) to update the target iModel.
   */
  public override async onExportModel(sourceModel: Model): Promise<void> {
    this.markSourceEntityExists(sourceModel);
    if (
      this._options.skipPropagateChangesToRootElements &&
      IModel.repositoryModelId === sourceModel.id
    )
      return; // The RepositoryModel should not be directly imported
    const targetModeledElementId: Id64String = this.context.findTargetElementId(
      sourceModel.id
    );
    // there can only be one repositoryModel per database, so ignore the repo model on remapped subjects
    const isRemappedRootSubject =
      sourceModel.id === IModel.repositoryModelId &&
      targetModeledElementId !== sourceModel.id;
    if (isRemappedRootSubject) return;
    const targetModelProps: ModelProps = this.onTransformModel(
      sourceModel,
      targetModeledElementId
    );
    await this.importer.importModel(targetModelProps);
    if (targetModelProps.id === undefined) {
      throw new Error("targetModelProps.id should be assigned by now");
    }

    this._cloneContext.existenceCache.markExists(
      this.targetDb,
      EntityReferences.fromEntityType(
        targetModelProps.id,
        ConcreteEntityTypes.Model
      )
    );
    this._targetModelsImportedInCurrentTransform.add(targetModelProps.id);
  }

  /** Override of [IModelExportHandler.onDeleteModel]($transformer) that is called when [IModelExporter]($transformer) detects that a [Model]($backend) has been deleted from the source iModel. */
  public override async onDeleteModel(
    sourceModelId: Id64String
  ): Promise<void> {
    // It is possible and apparently occasionally sensical to delete a model without deleting its underlying element.
    // - If only the model is deleted, [[initFromExternalSourceAspects]] will have already remapped the underlying element since it still exists.
    // - If both were deleted, [[remapDeletedSourceEntities]] will find and remap the deleted element making this operation valid
    const targetModelId: Id64String =
      this.context.findTargetElementId(sourceModelId);

    if (!Id64.isValidId64(targetModelId)) return;

    // This handles cases where model with a partition element was remapped to
    //  new element by code value after recreation.
    if (
      this._targetElementIdsRemappedByCode.has(targetModelId) &&
      this._targetModelsImportedInCurrentTransform.has(targetModelId)
    ) {
      Logger.logTrace(
        loggerCategory,
        `Skipping delete operation for model (source id: ${sourceModelId}) because the target model (id: ${targetModelId}) was remapped by Code and re-imported during this transformation pass.`
      );
      return;
    }

    const sql = `
      SELECT 1
      FROM bis.DefinitionPartition
      WHERE ECInstanceId=:targetModelId
      UNION
      SELECT 1
      FROM bis.DefinitionContainer
      WHERE ECInstanceId=:targetModelId
    `;

    if (this.exporter.sourceDbChanges?.element.deleteIds.has(sourceModelId)) {
      const params = new QueryBinder().bindId("targetModelId", targetModelId);
      const reader = this.targetDb.createQueryReader(sql, params, {
        usePrimaryConn: true,
      });
      const isDefinitionPartition = await reader.step();

      if (isDefinitionPartition) {
        // Skipping model deletion because model's partition will also be deleted.
        // It expects that model will be present and will fail if it's missing.
        // Model will be deleted when its partition will be deleted.
        return;
      }
    }

    try {
      await this.importer.deleteModel(targetModelId);
    } catch (error) {
      const isDeletionProhibitedErr =
        error instanceof IModelError &&
        (error.errorNumber === IModelStatus.DeletionProhibited ||
          error.errorNumber === IModelStatus.ForeignKeyConstraint);
      if (!isDeletionProhibitedErr) throw error;

      // Models are processed before elements, but a definition model cannot be deleted while it contains elements.
      // Add its partition to the element deletion set. Bulk cascade deletion will remove the contents, model, and partition together.
      this.scheduleModeledPartitionDeletion(sourceModelId);
    }
  }

  /** Schedule modeled partition deletion */
  private scheduleModeledPartitionDeletion(sourceModelId: Id64String): void {
    const deletedElements = this.exporter.sourceDbChanges?.element
      .deleteIds as Set<Id64String>;
    if (!deletedElements.has(sourceModelId)) {
      deletedElements.add(sourceModelId);
    }
  }

  /** Cause the model container, contents, and sub-models to be exported from the source iModel and imported into the target iModel.
   * @param sourceModeledElementId Import this [Model]($backend) from the source IModelDb.
   * @note This method is called from [[process]], so it only needs to be called directly when processing a subset of an iModel.
   * @note After composing subset processing calls, call [[IModelImporter.finalize]] before saving target changes.
   */
  public async processModel(sourceModeledElementId: Id64String): Promise<void> {
    await this.initialize();
    return this.processScopedElementExport(async () =>
      this.exporter.exportModel(sourceModeledElementId)
    );
  }

  /** Cause the model contents to be exported from the source iModel and imported into the target iModel.
   * @param sourceModelId Import the contents of this model from the source IModelDb.
   * @param targetModelId Import into this model in the target IModelDb. The target model must exist prior to this call.
   * @param elementClassFullName Optional classFullName of an element subclass to limit import query against the source model.
   * @note This method is called from [[process]], so it only needs to be called directly when processing a subset of an iModel.
   * @note After composing subset processing calls, call [[IModelImporter.finalize]] before saving target changes.
   */
  public async processModelContents(
    sourceModelId: Id64String,
    targetModelId: Id64String,
    elementClassFullName: string = Element.classFullName
  ): Promise<void> {
    await this.initialize();
    this.targetDb.models.getModel(targetModelId); // throws if Model does not exist
    this.context.remapElement(sourceModelId, targetModelId); // set remapping in case importModelContents is called directly
    return this.processScopedElementExport(async () =>
      this.exporter.exportModelContents(sourceModelId, elementClassFullName)
    );
  }

  /** Cause all sub-models that recursively descend from the specified Subject to be exported from the source iModel and imported into the target iModel. */
  private async processSubjectSubModels(
    sourceSubjectId: Id64String
  ): Promise<void> {
    await this.initialize();
    // import DefinitionModels first
    const childDefinitionPartitionSql = `SELECT ECInstanceId FROM ${DefinitionPartition.classFullName} WHERE Parent.Id=:subjectId`;
    const params = new QueryBinder().bindId("subjectId", sourceSubjectId);
    for await (const row of this.sourceDb.createQueryReader(
      childDefinitionPartitionSql,
      params,
      { usePrimaryConn: true }
    )) {
      await this.processModel(row.id);
    }

    // import other partitions next
    const childPartitionSql = `SELECT ECInstanceId FROM ${InformationPartitionElement.classFullName} WHERE Parent.Id=:subjectId`;
    for await (const row of this.sourceDb.createQueryReader(
      childPartitionSql,
      params,
      { usePrimaryConn: true }
    )) {
      const modelId: Id64String = row.id;
      const model: Model = this.sourceDb.models.getModel(modelId);
      if (!(model instanceof DefinitionModel)) {
        await this.processModel(modelId);
      }
    }

    // recurse into child Subjects
    const childSubjectSql = `SELECT ECInstanceId FROM ${Subject.classFullName} WHERE Parent.Id=:subjectId`;
    for await (const row of this.sourceDb.createQueryReader(
      childSubjectSql,
      params,
      { usePrimaryConn: true }
    )) {
      await this.processSubjectSubModels(row.id);
    }
  }

  /** Transform the specified sourceModel into ModelProps for the target iModel.
   * @param sourceModel The Model from the source iModel to be transformed.
   * @param targetModeledElementId The transformed Model will *break down* or *detail* this Element in the target iModel.
   * @returns ModelProps for the target iModel.
   * @note A subclass can override this method to provide custom transform behavior.
   */
  public onTransformModel(
    sourceModel: Model,
    targetModeledElementId: Id64String
  ): ModelProps {
    const targetModelProps: ModelProps = sourceModel.toJSON();
    // don't directly edit deep object since toJSON performs a shallow clone
    targetModelProps.modeledElement = {
      ...targetModelProps.modeledElement,
      id: targetModeledElementId,
    };
    targetModelProps.id = targetModeledElementId;
    if (targetModelProps.parentModel === undefined) {
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.ParentModelRequired,
        },
        message: "targetElementProps must have a defined parentModel",
      });
    }
    targetModelProps.parentModel = this.context.findTargetElementId(
      targetModelProps.parentModel
    );
    return targetModelProps;
  }

  /** Complete a high-level transformation after all export operations finish. */
  private async finalizeTransformation() {
    this.importer.finalize();
    this._cloneContext.existenceCache.clear();
    await this.updateSynchronizationVersion();

    // TODO: ignore if we remove change cache usage
    if (!this._options.noDetachChangeCache) {
      if (ChangeSummaryManager.isChangeCacheAttached(this.sourceDb))
        ChangeSummaryManager.detachChangeCache(this.sourceDb);
    }

    this.setCodeValueBehavior("trim-unicode-whitespace");
  }

  private setCodeValueBehavior(behavior: "exact" | "trim-unicode-whitespace") {
    this.sourceDb.codeValueBehavior = behavior;
    this.targetDb.codeValueBehavior = behavior;
  }

  /** Imports all relationships that subclass from the specified base class.
   * @param baseRelClassFullName The specified base relationship class.
   * @note This method is called from [[process]], so it only needs to be called directly when processing a subset of an iModel.
   * @note After composing subset processing calls, call [[IModelImporter.finalize]] before saving target changes.
   */
  public async processRelationships(
    baseRelClassFullName: string
  ): Promise<void> {
    await this.initialize();
    return this.exporter.exportRelationships(baseRelClassFullName);
  }

  /** Override of [IModelExportHandler.shouldExportRelationship]($transformer) that is called to determine if a [Relationship]($backend) should be exported.
   * @note Reaching this point means that the relationship has passed the standard exclusion checks in [IModelExporter]($transformer).
   */
  public override async shouldExportRelationship(
    _sourceRelationship: Relationship
  ): Promise<boolean> {
    return true;
  }

  /** Override of [IModelExportHandler.onExportRelationships]($transformer) that imports relationships into the target iModel when they are exported from the source iModel.
   * This override calls [[onTransformRelationship]] for each relationship, then [IModelImporter.importRelationships]($transformer) once to update the target iModel, then records provenance for each imported relationship.
   * @note Overrides should pass each relationship's `endpointFedGuids` to `super`. If it is omitted, the transformer looks up both endpoint FederationGuids for that relationship when provenance needs them, which is slower.
   */
  public override async onExportRelationships(
    relationships: ReadonlyArray<ExportedRelationship>
  ): Promise<void> {
    const targetRelationshipProps = relationships.map(({ relationship }) =>
      this.onTransformRelationship(relationship)
    );
    const targetRelationshipIds = await this.importer.importRelationships(
      targetRelationshipProps
    );

    const provenanceDb = await this.getProvenanceDb();
    const provenanceEditTxn =
      await this._provenanceManager.getProvenanceEditTxn();
    for (let index = 0; index < relationships.length; index++) {
      const { relationship: sourceRelationship, endpointFedGuids } =
        relationships[index];
      const targetProps = targetRelationshipProps[index];
      const targetRelationshipInstanceId = targetRelationshipIds[index];
      if (!Id64.isValid(targetRelationshipInstanceId)) continue;

      if (
        this._pendingRelationshipDeleteTargets.size > 0 &&
        (this._pendingRelationshipDeleteTargets.has(
          targetRelationshipInstanceId
        ) ||
          this._pendingRelationshipDeleteTargets.has(
            relationshipEndpointsKey(targetProps.sourceId, targetProps.targetId)
          ))
      ) {
        this._reimportedTargetRelationshipIds.add(targetRelationshipInstanceId);
      }

      if (!this._options.enableProvenance) continue;
      const needsEsaProvenance =
        this._options.forceExternalSourceAspectProvenance ||
        !this.relationshipEndpointsHaveFedGuids(
          sourceRelationship,
          endpointFedGuids
        );
      if (!needsEsaProvenance) continue;
      const aspectProps =
        await this._provenanceManager.initRelationshipProvenance(
          sourceRelationship.id,
          targetRelationshipInstanceId,
          this._forceOldRelationshipProvenanceMethod,
          {
            sourceRelSourceElementId: sourceRelationship.sourceId,
            targetRelSourceElementId: targetProps.sourceId,
          }
        );
      const foundEsaProps =
        await ProvenanceManager.queryScopeExternalSourceAspect(
          provenanceDb,
          aspectProps
        );
      // onExportRelationships doesn't need to call updateAspect if esaProps were found, because relationship provenance doesn't have the same concept of a version as element provenance (which uses last mod time on the elements).
      if (undefined === foundEsaProps) {
        aspectProps.id = provenanceEditTxn.insertAspect(aspectProps);
      }
    }
  }

  /** Returns whether both relationship endpoints have a FederationGuid, looking them up only when the caller did not supply them. */
  private relationshipEndpointsHaveFedGuids(
    relationship: Relationship,
    endpointFedGuids: RelationshipEndpointFederationGuids | undefined
  ): boolean {
    if (endpointFedGuids !== undefined)
      return !!endpointFedGuids.source && !!endpointFedGuids.target;
    const elements = this.sourceDb.elements;
    return (
      !!elements.getFederationGuidFromId(relationship.sourceId) &&
      !!elements.getFederationGuidFromId(relationship.targetId)
    );
  }

  /** Override of [IModelExportHandler.onDeleteRelationships]($transformer) that is called when [IModelExporter]($transformer) detects that relationships have been deleted from the source iModel.
   * This override finds the target relationships, looking up those recorded by endpoints with one batched query per relationship class,
   * deletes them via [IModelImporter.deleteRelationships]($transformer), and then deletes their provenance aspects.
   */
  public override async onDeleteRelationships(
    sourceRelInstanceIds: ReadonlySet<Id64String>
  ): Promise<void> {
    nodeAssert(
      this._deletedSourceRelationshipData,
      "should be defined at initialization by now"
    );

    const targetRelationships: RelationshipPropsForDelete[] = [];
    const addTargetRelationship = (
      sourceRelInstanceId: Id64String,
      id: Id64String,
      classFullName: string
    ) => {
      if (this._reimportedTargetRelationshipIds.has(id)) {
        // The source relationship was recreated with the same endpoints and already imported into this target relationship.
        Logger.logTrace(
          loggerCategory,
          `Skipping delete of target relationship ${id} because source relationship ${sourceRelInstanceId} was recreated`
        );
        return;
      }
      targetRelationships.push({ id, classFullName });
    };
    const provenanceAspectIds: Id64String[] = [];
    const endpointLookups = new Map<
      string,
      Array<{ sourceRelInstanceId: Id64String; endpoints: SourceAndTarget }>
    >();
    for (const sourceRelInstanceId of sourceRelInstanceIds) {
      const deletedRelData =
        this._deletedSourceRelationshipData.get(sourceRelInstanceId);
      if (!deletedRelData) {
        // this can occur if both the source and target deleted it
        Logger.logWarning(
          loggerCategory,
          "tried to delete a relationship that wasn't in change data"
        );
        continue;
      }
      // Old provenance aspects are deleted even for recreated relationships; the reimport recorded new provenance.
      if (deletedRelData.provenanceAspectId)
        provenanceAspectIds.push(deletedRelData.provenanceAspectId);
      if (deletedRelData.relId) {
        addTargetRelationship(
          sourceRelInstanceId,
          deletedRelData.relId,
          deletedRelData.classFullName
        );
      } else if (
        deletedRelData.sourceIdInTarget &&
        deletedRelData.targetIdInTarget
      ) {
        const lookup = {
          sourceRelInstanceId,
          endpoints: {
            sourceId: deletedRelData.sourceIdInTarget,
            targetId: deletedRelData.targetIdInTarget,
          },
        };
        const lookups = endpointLookups.get(deletedRelData.classFullName);
        if (lookups) lookups.push(lookup);
        else endpointLookups.set(deletedRelData.classFullName, [lookup]);
      }
    }

    for (const [classFullName, lookups] of endpointLookups) {
      const found = await this.targetDb.relationships.queryInstancesProps(
        classFullName,
        lookups.map(({ endpoints }) => endpoints),
        { usePrimaryConn: true }
      );
      lookups.forEach(({ sourceRelInstanceId }, index) => {
        const id = found[index]?.id;
        if (id) addTargetRelationship(sourceRelInstanceId, id, classFullName);
      });
    }

    await this.importer.deleteRelationships(targetRelationships);

    if (provenanceAspectIds.length === 0) return;
    const provenanceEditTxn =
      await this._provenanceManager.getProvenanceEditTxn();
    for (const aspectId of provenanceAspectIds) {
      try {
        provenanceEditTxn.deleteAspect(aspectId);
      } catch (error: any) {
        // This aspect may no longer exist if it was deleted at some other point during the transformation. This is fine.
        if (error.errorNumber !== IModelStatus.NotFound) throw error;
      }
    }
  }

  /** Transform the specified sourceRelationship into RelationshipProps for the target iModel.
   * @param sourceRelationship The Relationship from the source iModel to be transformed.
   * @returns RelationshipProps for the target iModel.
   * @note A subclass can override this method to provide custom transform behavior.
   */
  protected onTransformRelationship(
    sourceRelationship: Relationship
  ): RelationshipProps {
    const targetRelationshipProps: RelationshipProps =
      sourceRelationship.toJSON();
    targetRelationshipProps.sourceId = this.context.findTargetElementId(
      sourceRelationship.sourceId
    );
    targetRelationshipProps.targetId = this.context.findTargetElementId(
      sourceRelationship.targetId
    );
    // TODO: move to cloneRelationship in IModelCloneContext
    const relationshipClass =
      sourceRelationship.iModel.schemaContext.getSchemaItemSync(
        sourceRelationship.schemaItemKey,
        ECSchemaMetaData.RelationshipClass
      );
    assert(
      relationshipClass !== undefined,
      `Cannot get metadata for ${sourceRelationship.classFullName}.`
    );
    for (const property of relationshipClass.getPropertiesSync()) {
      const propertyName = property.name;
      if (property.isPrimitive() && "Id" === property.extendedTypeName) {
        (targetRelationshipProps as any)[ECJsNames.toJsName(propertyName)] =
          this.context.findTargetElementId(
            sourceRelationship.asAny[ECJsNames.toJsName(propertyName)]
          );
      }
    }
    return targetRelationshipProps;
  }

  public override async shouldExportElementAspect(
    aspect: ElementAspect
  ): Promise<boolean> {
    // An aspect cannot be exported when its owner has no source-to-target
    // mapping.
    return this.context.findTargetElementId(aspect.element.id) !== Id64.invalid;
  }

  /** Records the target aspects of an owner batch before its source aspects are imported.
   * The returned callback deletes the recorded replaceable aspects that the importer did not reuse, or discards the recorded state if the export failed.
   */
  private async prepareElementAspects(
    excludedElementAspectClassFullNames: ReadonlySet<string>,
    elementIds?: ReadonlySet<Id64String>
  ): Promise<ElementAspectExportCompletion | undefined> {
    if (!this.exporter.visitElements) return undefined;

    if (elementIds === undefined) return undefined;

    const targetElementIds = new Set<Id64String>();
    for (const sourceElementId of elementIds) {
      const targetElementId = this.context.findTargetElementId(sourceElementId);
      if (Id64.isValid(targetElementId)) {
        targetElementIds.add(targetElementId);
      }
    }

    const cleanup = this.importer.elementAspectCleanup;
    await cleanup.collect(
      targetElementIds,
      excludedElementAspectClassFullNames,
      (aspect) =>
        isTransformerProvenanceAspect(aspect, this.targetScopeElementId)
    );
    return async (exported) => {
      if (exported) await cleanup.deleteUnretained();
      else cleanup.discard();
    };
  }

  /** Override of [IModelExportHandler.onExportElementUniqueAspect]($transformer) that imports an ElementUniqueAspect into the target iModel when it is exported from the source iModel.
   * This override calls [[onTransformElementAspect]] and then [IModelImporter.importElementUniqueAspect]($transformer) to update the target iModel.
   */
  public override async onExportElementUniqueAspect(
    sourceAspect: ElementUniqueAspect
  ): Promise<void> {
    const targetAspectProps = await this.onTransformElementAspect(sourceAspect);
    if (!(await this.doAllReferencesExistInTarget(sourceAspect))) {
      this._partiallyCommittedAspectIds.add(sourceAspect.id);
    }
    const targetId =
      await this.importer.importElementUniqueAspect(targetAspectProps);
    this.context.remapElementAspect(sourceAspect.id, targetId);
  }

  /** Override of [IModelExportHandler.onExportElementMultiAspects]($transformer) that imports ElementMultiAspects into the target iModel when they are exported from the source iModel.
   * This override calls [[onTransformElementAspect]] for each ElementMultiAspect and then [IModelImporter.importElementMultiAspects]($transformer) to update the target iModel.
   * @note ElementMultiAspects are handled as a group to make it easier to differentiate between insert, update, and delete.
   */
  public override async onExportElementMultiAspects(
    sourceAspects: ElementMultiAspect[]
  ): Promise<void> {
    // Transform source ElementMultiAspects into target ElementAspectProps
    const targetAspectPropsArray = sourceAspects.map(async (srcA) =>
      this.onTransformElementAspect(srcA)
    );
    for (const a of sourceAspects) {
      if (!(await this.doAllReferencesExistInTarget(a))) {
        this._partiallyCommittedAspectIds.add(a.id);
      }
    }
    const targetIds = await this.importer.importElementMultiAspects(
      await Promise.all(targetAspectPropsArray),
      (a) => {
        const isExternalSourceAspectFromTransformer =
          a instanceof ExternalSourceAspect &&
          a.scope?.id === this.targetScopeElementId;
        return (
          !this._options.includeSourceProvenance ||
          !isExternalSourceAspectFromTransformer
        );
      }
    );
    for (let i = 0; i < targetIds.length; ++i) {
      this.context.remapElementAspect(sourceAspects[i].id, targetIds[i]);
    }
  }

  /** Transform the specified sourceElementAspect into ElementAspectProps for the target iModel.
   * @param sourceElementAspect The ElementAspect from the source iModel to be transformed.
   * @returns ElementAspectProps for the target iModel.
   * @note A subclass can override this method to provide custom transform behavior.
   */
  protected async onTransformElementAspect(
    sourceElementAspect: ElementAspect
  ): Promise<ElementAspectProps> {
    const targetElementAspectProps =
      await this._cloneContext.cloneElementAspect(sourceElementAspect);
    return targetElementAspectProps;
  }

  /** The directory where schemas will be exported, a random temporary directory */
  protected _schemaExportDir: string = path.join(
    KnownLocations.tmpdir,
    Guid.createValue()
  );

  /** Override of [IModelExportHandler.shouldExportSchema]($transformer) that is called to determine if a schema should be exported
   * @note the default behavior doesn't import schemas older than those already in the target
   */
  public override async shouldExportSchema(
    schemaKey: ECSchemaMetaData.SchemaKey
  ): Promise<boolean> {
    const versionInTarget = this.targetDb.querySchemaVersion(schemaKey.name);
    if (versionInTarget === undefined) return true;
    return Semver.gt(
      `${schemaKey.version.read}.${schemaKey.version.write}.${schemaKey.version.minor}`,
      Schema.toSemverString(versionInTarget)
    );
  }

  /** Serialize a source schema to the temporary directory used by [[processSchemas]].
   * @returns A path to the serialized schema file.
   * @note The file name is not derived reliably from the schema name. Use the returned path when a subclass calls `super`.
   */
  public override async onExportSchema(
    schema: ECSchemaMetaData.Schema
  ): Promise<void | ExportSchemaResult> {
    return this._schemaProcessingCoordinator.serializeSourceSchema(schema);
  }

  /** Process source schemas and import selected or generated definitions into the target iModel.
   * @param options Selects the schema processing strategy.
   * @note When no strategy is supplied, [[NewerVersionSchemaImportStrategy]] is used.
   * @note For performance reasons, it is recommended that [IModelDb.saveChanges]($backend) be called after `processSchemas` is complete.
   * It is more efficient to process *data* changes after the schema changes have been saved.
   */
  public async processSchemas(options?: ProcessSchemasOptions): Promise<void> {
    return this._schemaProcessingCoordinator.process(
      options?.strategy ?? new NewerVersionSchemaImportStrategy()
    );
  }

  /** Cause all fonts to be exported from the source iModel and imported into the target iModel.
   * @note This method is called from [[process]], so it only needs to be called directly when processing a subset of an iModel.
   */
  public async processFonts(): Promise<void> {
    // we do not need to initialize for this since no entities are exported
    await this.initialize();
    return this.exporter.exportFonts();
  }

  /** Override of [IModelExportHandler.onExportFont]($transformer) that imports a font into the target iModel when it is exported from the source iModel. */
  public override async onExportFont(
    font: FontProps,
    _isUpdate: boolean | undefined
  ): Promise<void> {
    this._cloneContext.importFont(font.id);
  }

  /** Cause all CodeSpecs to be exported from the source iModel and imported into the target iModel.
   * @note This method is called from [[process]], so it only needs to be called directly when processing a subset of an iModel.
   */
  public async processCodeSpecs(): Promise<void> {
    await this.initialize();
    return this.exporter.exportCodeSpecs();
  }

  /** Cause a single CodeSpec to be exported from the source iModel and imported into the target iModel.
   * @note This method is called from [[process]], so it only needs to be called directly when processing a subset of an iModel.
   */
  public async processCodeSpec(codeSpecName: string): Promise<void> {
    await this.initialize();
    return this.exporter.exportCodeSpecByName(codeSpecName);
  }

  /** Override of [IModelExportHandler.shouldExportCodeSpec]($transformer) that is called to determine if a CodeSpec should be exported from the source iModel.
   * @note Reaching this point means that the CodeSpec has passed the standard exclusion checks in [IModelExporter]($transformer).
   */
  public override async shouldExportCodeSpec(
    _sourceCodeSpec: CodeSpec
  ): Promise<boolean> {
    return true;
  }

  /** Override of [IModelExportHandler.onExportCodeSpec]($transformer) that imports a CodeSpec into the target iModel when it is exported from the source iModel. */
  public override async onExportCodeSpec(
    sourceCodeSpec: CodeSpec
  ): Promise<void> {
    this._cloneContext.importCodeSpec(sourceCodeSpec.id);
  }

  /** Recursively import all Elements and sub-Models that descend from the specified Subject.
   * @note After composing subset processing calls, call [[IModelImporter.finalize]] before saving target changes.
   */
  public async processSubject(
    sourceSubjectId: Id64String,
    targetSubjectId: Id64String
  ): Promise<void> {
    await this.initialize();
    this.sourceDb.elements.getElement(sourceSubjectId, Subject); // throws if sourceSubjectId is not a Subject
    this.targetDb.elements.getElement(targetSubjectId, Subject); // throws if targetSubjectId is not a Subject
    this.context.remapElement(sourceSubjectId, targetSubjectId);
    await this.processScopedElementExport(async () => {
      await this.processChildElements(sourceSubjectId);
      await this.processSubjectSubModels(sourceSubjectId);
    });
    await this.completePartiallyCommittedElements();
    await this.completePartiallyCommittedAspects();
  }

  /** state to prevent reinitialization, @see [[initialize]] */
  private _initialized = false;
  private _sourceChangeDataState: ChangeDataState = "uninited";
  private _deletionBatches?: DeletionBatch[];

  /**
   * Initialize prerequisites of processing, you must initialize with an [[InitOptions]] if you
   * are intending to process changes. Callers may wish to explicitly call initialize if they need to execute code after initialize but before [[process]] is called.
   * @note Called by all `process*` functions implicitly.
   * Overriders must call `super.initialize()` first
   */
  public async initialize(): Promise<void> {
    if (this._initialized) return;
    this.assertEditTxnActive();

    await this.initScopeProvenance();

    await this._tryInitChangesetData(this._options.argsForProcessChanges);
    await this._cloneContext.initialize();

    const exporterInitOptions = await this.getExportInitOpts(
      this._options.argsForProcessChanges ?? {}
    );
    await this.initializeChangesetScanAndExporter(exporterInitOptions);

    // Exporter must be initialized prior to remapping deletions in order to properly handle entity recreations (an entity delete followed by an insert of that same entity).
    await this.prepareSourceChanges();

    this._initialized = true;
  }

  private async initializeChangesetScanAndExporter(
    exporterInitOptions: ExporterInitOptions
  ): Promise<void> {
    const ranges = this._changesetRanges;
    if (
      ranges !== undefined &&
      ranges.length > 0 &&
      this.sourceDb.isBriefcaseDb()
    ) {
      let changedInstanceIds =
        this.exporter.sourceDbChanges ??
        ("changedInstanceIds" in exporterInitOptions
          ? exporterInitOptions.changedInstanceIds
          : undefined);
      if (changedInstanceIds !== undefined) {
        // The caller supplied changed IDs, so only deletion metadata is read.
        this._deletionBatches = await ChangesetScanner.scan(
          this.sourceDb,
          await ChangesetScanner.download(this.sourceDb, ranges),
          {}
        );
      } else {
        const scanResult = await this.collectChanges(ranges);
        changedInstanceIds = scanResult.changedInstanceIds;
        this._deletionBatches = scanResult.deletionBatches;
      }
      await this.exporter.initialize({
        changedInstanceIds,
        skipPropagateChangesToRootElements:
          exporterInitOptions.skipPropagateChangesToRootElements,
      });
    } else {
      await this.exporter.initialize(exporterInitOptions);
    }
  }

  /**
   * Reads the source changes for the changeset ranges being processed. Override to supply changes from another
   * source, such as a precomputed cache, instead of downloading and reading changesets.
   *
   * An override can supply some ranges itself and pass the rest to `super.collectChanges()`. Pass the same
   * `changedInstanceIds` to every call and handle the ranges in order, so that changes to the same instance in
   * different ranges combine correctly. Use [[ChangedInstanceIds.addChangeRecord]] to add each supplied change.
   * See [Supplying source changes]($docs/learning/transformer/change-scanning.md) for the full contract and an example.
   * @param ranges Ordered, inclusive `[first, last]` changeset index ranges. They already exclude changesets
   * that must be skipped, such as those pushed by a previous synchronization in the other direction, so an
   * override must cover exactly these ranges.
   * @param changedInstanceIds Receives the changes read from the ranges. Defaults to a new, empty instance.
   * @returns The changed instance IDs to export and the records used to find the targets of deleted instances.
   * See [[CollectedChanges]] for what the result must include.
   * @note The default implementation downloads the changesets, reads them with `ChangesetReader`, and returns one
   * deletion batch per range.
   * @note Not called when the exporter already has changed instance IDs, for example when `changedInstanceIds`
   * is passed in [[IModelTransformOptions.argsForProcessChanges]]. The transformer then still downloads and reads
   * the changesets to find deletion records.
   * @beta
   */
  protected async collectChanges(
    ranges: readonly (readonly [number, number])[],
    changedInstanceIds: ChangedInstanceIds = new ChangedInstanceIds(
      this.sourceDb
    )
  ): Promise<CollectedChanges> {
    const deletionBatches = await ChangesetScanner.scan(
      this.sourceDb,
      await ChangesetScanner.download(this.sourceDb, ranges),
      { changedInstanceIds }
    );
    return { changedInstanceIds, deletionBatches };
  }

  /**
   * Remaps tracked elements, adds custom changes, and remaps deleted source entities to their targets using the
   * deletion batches read for the changeset ranges being processed.
   */
  private async prepareSourceChanges(): Promise<void> {
    await this._provenanceManager.forEachTrackedElement(
      (sourceElementId: Id64String, targetElementId: Id64String) => {
        this.context.remapElement(sourceElementId, targetElementId);
      }
    );
    // IDs of source elements that were inserted into the source iModel by the source changesets this run reads
    // (the changesets since the last synchronization, excluding skipped ones). Used when resolving element deletes to tell
    // whether a recreated element's insert is among those changesets. Copied now because addCustomChanges can remove
    // entries from insertIds. Left undefined, which disables that check, when the changesets delete no elements or no
    // changesets in the range are skipped: an element is recreated after its delete, so without skipped changesets
    // the recreation's insert is always among the changesets this run reads.
    const processedSourceElementInserts =
      this._changesetRangesOmitSkipped &&
      this._deletionBatches?.some((batch) => batch.elements.length > 0)
        ? new Set(this.exporter.sourceDbChanges?.element.insertIds)
        : undefined;
    if (this.exporter.sourceDbChanges)
      await this.addCustomChanges(this.exporter.sourceDbChanges);

    const ranges = this._changesetRanges;
    if (ranges === undefined || ranges.length === 0) {
      if (
        this.exporter.sourceDbChanges === undefined ||
        !this.exporter.sourceDbChanges.hasChanges
      )
        return;
      // our sourcedbChanges aren't empty (probably due to someone adding custom changes), change our sourceChangeDataState to has-changes
      if (this._sourceChangeDataState === "no-changes")
        this._sourceChangeDataState = "has-changes";
    }

    const deletionBatches = this._deletionBatches;
    if (deletionBatches === undefined) return;

    // A source element ID reused by a different element maps to the new element, not to the deleted element's target,
    // so the new element is imported on its own and the old target is resolved from its deletion records below.
    this._oldTargetsOfReusedSourceIds.clear();
    const reusedSourceElementIds =
      this.findReusedSourceElementIds(deletionBatches);
    const previousTargetIdsOfReusedIds = new Map<Id64String, Id64String>();
    for (const sourceId of reusedSourceElementIds.keys()) {
      const targetId = this.context.findTargetElementId(sourceId);
      if (Id64.isValidId64(targetId)) {
        previousTargetIdsOfReusedIds.set(sourceId, targetId);
        this.context.removeElement(sourceId);
      }
      // The deleted element's model goes with its target, and the new element's model is exported if it has one.
      this.exporter.sourceDbChanges?.model.deleteIds.delete(sourceId);
    }

    // For later use when processing deletes.
    const alreadyImportedElementInserts = new Set<Id64String>();
    const alreadyImportedModelInserts = new Set<Id64String>();
    this.exporter.sourceDbChanges?.element.insertIds.forEach(
      (insertedSourceElementId) => {
        const targetElementId = this.context.findTargetElementId(
          insertedSourceElementId
        );
        if (Id64.isValid(targetElementId))
          alreadyImportedElementInserts.add(targetElementId);
      }
    );
    this.exporter.sourceDbChanges?.model.insertIds.forEach(
      (insertedSourceModelId) => {
        const targetModelId = this.context.findTargetElementId(
          insertedSourceModelId
        );
        if (Id64.isValid(targetModelId))
          alreadyImportedModelInserts.add(targetModelId);
      }
    );

    this._deletedSourceRelationshipData = new Map();
    this._pendingRelationshipDeleteTargets.clear();
    this._reimportedTargetRelationshipIds.clear();

    const isReverseSync = await this.getIsReverseSynchronization();

    for (const batch of deletionBatches) {
      // Deletion records can only resolve targets within their own batch, so these lookups are rebuilt for each batch.
      // They cover elements and scope ESAs deleted in the source, which can no longer be read from it.
      const deletedScopeEsaByElementId = new Map<
        Id64String,
        ExternalSourceAspectDeletionRecord
      >();
      for (const aspect of batch.externalSourceAspects) {
        if (
          aspect.scopeId === this.targetScopeElementId &&
          aspect.kind === ExternalSourceAspect.Kind.Element
        )
          deletedScopeEsaByElementId.set(aspect.elementId, aspect);
      }
      const deletedFederationGuidByElementId = new Map<Id64String, string>();
      for (const element of batch.elements)
        if (element.federationGuid)
          deletedFederationGuidByElementId.set(
            element.ecInstanceId,
            element.federationGuid
          );
      const resolver = await DeletionTargetResolver.create({
        sourceDb: this.sourceDb,
        targetDb: this.targetDb,
        targetScopeElementId: this.targetScopeElementId,
        isReverseSync,
        batch,
        deletedScopeEsaByElementId,
        deletedFederationGuidByElementId,
      });
      for (const relationship of batch.relationships)
        await this.processDeletedRelationship(
          relationship,
          resolver,
          isReverseSync
        );
      for (const element of batch.elements) {
        const liveIdentity = reusedSourceElementIds.get(element.ecInstanceId);
        if (
          liveIdentity !== undefined &&
          !this.isSameElementIdentity(element, liveIdentity)
        ) {
          await this.processReusedElementDeletion(
            element,
            liveIdentity,
            resolver,
            isReverseSync,
            alreadyImportedElementInserts,
            previousTargetIdsOfReusedIds.get(element.ecInstanceId)
          );
          continue;
        }
        await this.processDeletedElement(
          element.ecInstanceId,
          element.federationGuid,
          resolver,
          isReverseSync,
          alreadyImportedElementInserts,
          alreadyImportedModelInserts,
          processedSourceElementInserts
        );
      }
      for (const model of batch.models) {
        if (reusedSourceElementIds.has(model.ecInstanceId)) continue;
        await this.processDeletedElement(
          model.ecInstanceId,
          undefined,
          resolver,
          isReverseSync,
          alreadyImportedElementInserts,
          alreadyImportedModelInserts,
          processedSourceElementInserts
        );
      }
    }

    // With preserved element IDs, the old target has the reused ID, which the new element is inserted with.
    if (
      this._options.preserveElementIdsForFiltering &&
      this._oldTargetsOfReusedSourceIds.size > 0
    )
      await this.importer.deleteElements(
        this.takeOldTargetsOfReusedSourceIds()
      );
  }

  /**
   * Finds source element IDs that a different element reused after the element with that ID was deleted. A deletion
   * record identifies the deleted element, and an ID with one is reused if the processed changes also insert or update
   * it and the live element's class or federation GUID differs from the record's.
   * @note An element of the same class that had no federation GUID can't be told apart from a recreation of it.
   * @returns the live identity of each reused ID.
   */
  private findReusedSourceElementIds(
    deletionBatches: readonly DeletionBatch[]
  ): Map<Id64String, SourceElementIdentity> {
    const reused = new Map<Id64String, SourceElementIdentity>();
    const elementChanges = this.exporter.sourceDbChanges?.element;
    if (elementChanges === undefined) return reused;
    const liveIdentities = new Map<
      Id64String,
      SourceElementIdentity | undefined
    >();
    for (const batch of deletionBatches) {
      for (const record of batch.elements) {
        const sourceId = record.ecInstanceId;
        if (
          reused.has(sourceId) ||
          (!elementChanges.insertIds.has(sourceId) &&
            !elementChanges.updateIds.has(sourceId))
        )
          continue;
        if (!liveIdentities.has(sourceId))
          liveIdentities.set(
            sourceId,
            this.querySourceElementIdentity(sourceId)
          );
        const liveIdentity = liveIdentities.get(sourceId);
        if (
          liveIdentity !== undefined &&
          !this.isSameElementIdentity(record, liveIdentity)
        ) {
          Logger.logInfo(
            loggerCategory,
            `Source element ID ${sourceId} was reused by a different element after a deletion; its old target element will be deleted unless another source element now has its identity.`
          );
          reused.set(sourceId, liveIdentity);
        }
      }
    }
    return reused;
  }

  private querySourceElementIdentity(
    sourceId: Id64String
  ): SourceElementIdentity | undefined {
    return this.sourceDb.withPreparedSqliteStatement(
      "SELECT ECClassId, FederationGuid FROM bis_Element WHERE Id=?",
      (stmt) => {
        stmt.bindId(1, sourceId);
        if (!stmt.nextRow()) return undefined;
        return {
          ecClassId: stmt.getValueId(0),
          federationGuid: stmt.isValueNull(1)
            ? undefined
            : stmt.getValueGuid(1),
        };
      }
    );
  }

  /** Whether a deletion record describes the same element as a live identity, as far as the record can tell. */
  private isSameElementIdentity(
    record: ElementDeletionRecord,
    liveIdentity: SourceElementIdentity
  ): boolean {
    if (record.ecClassId !== liveIdentity.ecClassId) return false;
    if (record.federationGuid === undefined) return true;
    return (
      liveIdentity.federationGuid !== undefined &&
      Guid.normalize(record.federationGuid) ===
        Guid.normalize(liveIdentity.federationGuid)
    );
  }

  /**
   * Helper function for [[prepareSourceChanges]]. Finds the target of an element deleted from the source whose ID a
   * different element reused, and schedules that target for deletion unless another source element now has the deleted
   * element's identity and will update it.
   * @param deletion the deletion record of the element whose ID was reused.
   * @param liveIdentity the identity of the element that reused the ID.
   * @param resolver finds the target, using lookups read for the whole deletion batch.
   * @param isReverseSync whether this is a reverse synchronization.
   * @param alreadyImportedElementInserts targets of source elements inserted by the processed changes.
   * @param previousTargetId the target the reused ID was mapped to by provenance, used when the record can't find one.
   */
  private async processReusedElementDeletion(
    deletion: ElementDeletionRecord,
    liveIdentity: SourceElementIdentity,
    resolver: DeletionTargetResolver,
    isReverseSync: boolean,
    alreadyImportedElementInserts: ReadonlySet<Id64String>,
    previousTargetId: Id64String | undefined
  ): Promise<void> {
    const sourceId = deletion.ecInstanceId;
    let targetId = resolver.findTargetElementId(
      sourceId,
      deletion.federationGuid
    );
    // Provenance can map the reused ID to the new element's target, by federation GUID, which isn't the old target.
    if (
      targetId === undefined &&
      !isReverseSync &&
      previousTargetId !== undefined &&
      (liveIdentity.federationGuid === undefined ||
        this.targetDb.elements.getIdFromFederationGuid(
          liveIdentity.federationGuid
        ) !== previousTargetId)
    )
      targetId = previousTargetId;
    // The deleted element was inserted since the last synchronization and never reached the target.
    if (!targetId) return;

    // The old target's provenance aspect for the reused ID would map the ID back to it in later synchronizations if the
    // target survives: when another source element updates it, matches it by Code, or still uses it.
    if (!isReverseSync) {
      const provenanceAspect =
        await ProvenanceManager.queryScopeExternalSourceAspect(this.targetDb, {
          classFullName: ExternalSourceAspect.classFullName,
          element: { id: targetId },
          scope: { id: this.targetScopeElementId },
          kind: ExternalSourceAspect.Kind.Element,
          identifier: sourceId,
        });
      if (provenanceAspect !== undefined)
        (await this._provenanceManager.getProvenanceEditTxn()).deleteAspect(
          provenanceAspect.aspectId
        );
    }

    const sourceIdWithOldIdentity =
      deletion.federationGuid !== undefined
        ? this.sourceDb.elements.getIdFromFederationGuid(
            deletion.federationGuid
          )
        : undefined;
    const oldIdentityMoved =
      sourceIdWithOldIdentity !== undefined &&
      sourceIdWithOldIdentity !== sourceId;
    // Otherwise another source element now maps to the old target and updates it.
    if (!oldIdentityMoved && !alreadyImportedElementInserts.has(targetId))
      this._oldTargetsOfReusedSourceIds.set(targetId, sourceId);
  }

  /**
   * This will be called when transformer is called with [[IModelTransformOptions.argsForProcessChanges]] to process changes.
   * It will be executed after changes in changesets are populated into `sourceDbChanges` and before data processing begins.
   * Remap table between the source and target iModels will be built at that time, meaning that functions like [[IModelTransformer.context.findTargetElementId]] will return meaningful results.
   * This function should be used to modify the `sourceDbChanges`, if necessary, using `add custom change` methods in [[ChangedInstanceIds]], such as [[ChangedInstanceIds.addCustomElementChange]], [[ChangedInstanceIds.addCustomModelChange]] and other.
   * @param sourceDbChanges the ChangedInstanceIds already populated by the exporter with the changes in source changesets, if any, passed to the transformer.
   * @note Its expected that this function be overridden by a subclass of transformer if it needs to modify sourceDbChanges.
   */
  protected async addCustomChanges(
    _sourceDbChanges: ChangedInstanceIds
  ): Promise<void> {}

  /**
   * Helper function for [[prepareSourceChanges]]. Records how to find the target relationship of a deleted source relationship.
   * @param deletion the deleted source relationship.
   * @param resolver finds the targets of the endpoints, using lookups read for the whole deletion batch.
   * @param isReverseSync whether this is a reverse synchronization. Relationship provenance is only queried otherwise.
   * @note The relationship's own provenance is still queried per relationship. That happens only with ESA relationship
   * provenance or when an endpoint cannot be resolved, and the query needs the relationship's endpoints in the target.
   */
  private async processDeletedRelationship(
    deletion: RelationshipDeletionRecord,
    resolver: DeletionTargetResolver,
    isReverseSync: boolean
  ): Promise<void> {
    const { ecInstanceId } = deletion;
    const classFullName = this.sourceDb.getClassNameFromId(deletion.ecClassId);
    const getEndpointInTarget = (sourceId: Id64String) =>
      resolver.findTargetElementId(
        sourceId,
        resolver.endpointFederationGuid(sourceId)
      );
    const sourceIdInTarget = getEndpointInTarget(deletion.sourceECInstanceId);
    const targetIdInTarget = getEndpointInTarget(deletion.targetECInstanceId);
    const queryRelationshipProvenance = async () =>
      this._provenanceManager.queryProvenanceForRelationship(ecInstanceId, {
        classFullName,
        sourceId: deletion.sourceECInstanceId,
        targetId: deletion.targetECInstanceId,
      });
    if (sourceIdInTarget && targetIdInTarget) {
      // relationships with ESA provenance must have their aspect deleted too, even when the target relationship is found by endpoints
      const provenanceAspectId =
        this._options.forceExternalSourceAspectProvenance && !isReverseSync
          ? (await queryRelationshipProvenance())?.aspectId
          : undefined;
      this._deletedSourceRelationshipData?.set(ecInstanceId, {
        classFullName,
        sourceIdInTarget,
        targetIdInTarget,
        provenanceAspectId,
      });
      this._pendingRelationshipDeleteTargets.add(
        relationshipEndpointsKey(sourceIdInTarget, targetIdInTarget)
      );
    } else if (!isReverseSync) {
      const relProvenance = await queryRelationshipProvenance();
      if (relProvenance && relProvenance.relationshipId) {
        this._deletedSourceRelationshipData?.set(ecInstanceId, {
          classFullName,
          relId: relProvenance.relationshipId,
          provenanceAspectId: relProvenance.aspectId,
        });
        this._pendingRelationshipDeleteTargets.add(
          relProvenance.relationshipId
        );
      }
    }
  }

  /**
   * Helper function for [[prepareSourceChanges]]. Remaps a deleted source element or model to its target.
   * @param sourceId the deleted source element or model.
   * @param federationGuid the deleted source element's federation GUID, if it had one. Undefined for models.
   * @param resolver finds the target, using lookups read for the whole deletion batch.
   * @param isReverseSync whether this is a reverse synchronization. The context's remap table is only used otherwise.
   * @param alreadyImportedElementInserts used to handle entity recreation and not delete already handled element inserts.
   * @param alreadyImportedModelInserts used to handle entity recreation and not delete already handled model inserts.
   * @param processedSourceElementInserts IDs of source elements inserted into the source iModel by the source changesets this run reads, before custom changes were added. Undefined when no changesets in the range are skipped, which disables the check for elements recreated in skipped changesets.
   */
  private async processDeletedElement(
    sourceId: Id64String,
    federationGuid: string | undefined,
    resolver: DeletionTargetResolver,
    isReverseSync: boolean,
    alreadyImportedElementInserts: Set<Id64String>,
    alreadyImportedModelInserts: Set<Id64String>,
    processedSourceElementInserts: ReadonlySet<Id64String> | undefined
  ): Promise<void> {
    let targetId = resolver.findTargetElementId(sourceId, federationGuid);
    if (targetId === undefined && !isReverseSync) {
      const contextTargetId = this.context.findTargetElementId(sourceId);
      if (Id64.isValidId64(contextTargetId)) targetId = contextTargetId;
    }
    // Entities inserted and deleted since the last synchronization were never synced and can be safely ignored.
    if (!targetId) return;

    this.context.remapElement(sourceId, targetId);
    // If an entity insert and an entity delete both point to the same entity in target iModel, that means that entity was recreated.
    // In such case an entity update will be triggered and we no longer need to delete the entity.
    if (
      alreadyImportedElementInserts.has(targetId) ||
      this.wasRecreatedInSkippedChangeset(
        sourceId,
        federationGuid,
        targetId,
        processedSourceElementInserts
      )
    ) {
      this.exporter.sourceDbChanges?.element.deleteIds.delete(sourceId);
    }
    if (alreadyImportedModelInserts.has(targetId)) {
      this.exporter.sourceDbChanges?.model.deleteIds.delete(sourceId);
    }
  }

  /**
   * Whether a deleted source element was recreated with the same federation GUID in a changeset that this run does
   * not process. For example, a reverse synchronization skips changesets pushed by forward synchronizations. If a
   * forward synchronization recreated the element in the branch, the processed changes contain the old element's
   * delete but not the new element's insert, and the delete would otherwise remove the target element that the
   * recreated element still maps to. Recreations whose insert is processed are handled by `alreadyImportedElementInserts`.
   * @note Like the target lookups in [[DeletionTargetResolver]], these federation GUID lookups stay per GUID through
   * cached synchronous statements, which measured faster than a set-based query per deletion batch.
   */
  private wasRecreatedInSkippedChangeset(
    deletedSourceId: Id64String,
    federationGuid: string | undefined,
    targetId: Id64String,
    processedSourceElementInserts: ReadonlySet<Id64String> | undefined
  ): boolean {
    if (
      processedSourceElementInserts === undefined ||
      federationGuid === undefined
    )
      return false;
    const liveSourceId =
      this.sourceDb.elements.getIdFromFederationGuid(federationGuid);
    if (
      liveSourceId === undefined ||
      liveSourceId === deletedSourceId ||
      processedSourceElementInserts.has(liveSourceId)
    )
      return false;
    return (
      this.targetDb.elements.getIdFromFederationGuid(federationGuid) ===
      targetId
    );
  }

  private async _tryInitChangesetData(args?: ProcessChangesOptions) {
    this._changesetRangesOmitSkipped = false;
    if (
      !args ||
      this.sourceDb.iTwinId === undefined ||
      this.sourceDb.changeset.index === undefined
    ) {
      this._sourceChangeDataState = "unconnected";
      return;
    }

    const syncVersion = await this.getSynchronizationVersion();
    const noChanges = syncVersion.index === this.sourceDb.changeset.index;
    if (noChanges) {
      this._sourceChangeDataState = "no-changes";
      this._changesetRanges = [];
      return;
    }
    const startChangeset =
      "startChangeset" in args ? args.startChangeset : undefined;

    // NOTE: that we do NOT download the changesummary for the last transformed version, we want
    // to ignore those already processed changes
    const startChangesetIndexOrId =
      startChangeset?.index ?? startChangeset?.id ?? syncVersion.index + 1;
    const endChangesetId = this.sourceDb.changeset.id;

    const [startChangesetIndex, endChangesetIndex] = await Promise.all(
      [startChangesetIndexOrId, endChangesetId].map(async (indexOrId) =>
        typeof indexOrId === "number"
          ? indexOrId
          : BriefcaseManager.queryChangeset({
              iModelId: this.sourceDb.iModelId,
              changeset: { id: indexOrId },
            }).then((changeset) => changeset.index)
      )
    );

    const missingChangesets = startChangesetIndex > syncVersion.index + 1;
    if (
      !this._options.argsForProcessChanges
        ?.ignoreMissingChangesetsInSynchronizations &&
      startChangesetIndex !== syncVersion.index + 1 &&
      syncVersion.index !== -1
    ) {
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.SynchronizationRangeInvalid,
        },
        message:
          `synchronization is ${missingChangesets ? "missing changesets" : ""},` +
          " startChangesetId should be" +
          " exactly the first changeset *after* the previous synchronization to not miss data." +
          ` You specified '${startChangesetIndexOrId}' which is changeset #${startChangesetIndex}` +
          ` but the previous synchronization for this targetScopeElem ${syncVersion.id}'` +
          ` which is changeset #${syncVersion.index}. The transformer expected` +
          ` #${syncVersion.index + 1}.`,
      });
    }

    const changesetsToSkip =
      await this._provenanceManager.getChangesetsToSkip();

    Logger.logTrace(loggerCategory, `changesets to skip: ${changesetsToSkip}`);
    this._changesetRangesOmitSkipped = changesetsToSkip.some(
      (index) => index >= startChangesetIndex && index <= endChangesetIndex
    );
    this._changesetRanges = rangesFromRangeAndSkipped(
      startChangesetIndex,
      endChangesetIndex,
      changesetsToSkip
    );
    Logger.logTrace(loggerCategory, `ranges: ${this._changesetRanges}`);

    /** Skipping indices found in the pendingSync and pendingReverseSync arrays can leave no ranges to process. */
    this._sourceChangeDataState =
      this._changesetRanges.length === 0 ? "no-changes" : "has-changes";
  }

  /** Asserts that the EditTxn is active before any write operations. */
  private assertEditTxnActive(): void {
    if (!this._targetEditTxn.isActive) {
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.EditTxnNotActive,
        },
        message:
          "The target EditTxn must be started before calling process(). Call targetEditTxn.start() before invoking the transformer.",
      });
    }
    if (this._sourceEditTxn && !this._sourceEditTxn.isActive) {
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.EditTxnNotActive,
        },
        message:
          "The source EditTxn was provided but is not active. Call sourceEditTxn.start() before invoking the transformer.",
      });
    }
  }

  /**
   * The behavior of process is influenced by [[IModelTransformOptions.argsForProcessChanges]] being defined or not defined during construction passed of the IModelTransformer.
   * @section When argsForProcessChanges are defined:
   *
   * Export changes from the source iModel and import the transformed entities into the target iModel.
   * Inserts, updates, and deletes are determined by inspecting the changeset(s).
   *
   * Notes:
   * - the transformer assumes that you saveChanges after processing changes. You should not modify the iModel after processChanges until saveChanges,
   * failure to do so may result in corrupted
   * data loss in future branch operations
   * - if no startChangesetId or startChangeset option is provided as part of the ProcessChangesOptions, the next unsynchronized changeset
   * will automatically be determined and used
   * - To form a range of versions to process, set `startChangesetId` for the start (inclusive) of the desired range and open the source iModel as of the end (inclusive) of the desired range.
   *
   * @section When argsForProcessChanges are undefined:
   *
   * Export everything from the source iModel and import the transformed entities into the target iModel.
   *
   * Notes:
   * - [[processSchemas]] is not called automatically since the target iModel may want a different collection of schemas.
   *
   */
  public async process(): Promise<void> {
    await this.initialize();

    this.logSettings();

    return this._options.argsForProcessChanges !== undefined
      ? this.processChanges(this._options.argsForProcessChanges)
      : this.processAll();
  }

  /** Export everything from the source iModel and import the transformed entities into the target iModel.
   * @note [[processSchemas]] is not called automatically since the target iModel may want a different collection of schemas.
   */
  private async processAll(): Promise<void> {
    this._targetElementIdsRemappedByCode.clear();
    this._targetModelsImportedInCurrentTransform.clear();
    // processAll always has changes to process, so mark it as such for version tracking
    this._sourceChangeDataState = "has-changes";

    await this.exporter.exportCodeSpecs();
    await this.exporter.exportFonts();

    await this.exporter.elementAspectExportCoordinator.run(async () => {
      if (this._options.skipPropagateChangesToRootElements) {
        // The RepositoryModel and root Subject of the target iModel should not be transformed.
        await this.exporter.exportChildElements(IModel.rootSubjectId); // start below the root Subject
        await this.exporter.exportModelContents(
          IModel.repositoryModelId,
          Element.classFullName,
          true
        ); // after the Subject hierarchy, process the other elements of the RepositoryModel
        await this.exporter.exportSubModels(IModel.repositoryModelId); // start below the RepositoryModel
      } else {
        await this.exporter.exportModel(IModel.repositoryModelId);
      }
      await this.completePartiallyCommittedElements();
    });
    await this.completePartiallyCommittedAspects();
    await this.exporter.exportRelationships(
      ElementRefersToElements.classFullName
    );
    if (
      this._options.forceExternalSourceAspectProvenance &&
      (await this.shouldDetectDeletes())
    ) {
      Logger.logWarning(
        loggerCategory,
        "This workflows was deprecated in v1 and is no longer supported"
      );
    }

    if (this._options.optimizeGeometry)
      this.importer.optimizeGeometry(this._options.optimizeGeometry);

    this.importer.computeProjectExtents();
    await this.finalizeTransformation();
  }

  /** Export changes from the source iModel and import the transformed entities into the target iModel.
   * Inserts, updates, and deletes are determined by inspecting the changeset(s).
   * @note the transformer assumes that you saveChanges after processing changes. You should not
   * modify the iModel after processChanges until saveChanges, failure to do so may result in corrupted
   * data loss in future branch operations
   * @note if no startChangesetId or startChangeset option is provided as part of the ProcessChangesOptions, the next unsynchronized changeset
   * will automatically be determined and used
   * @note To form a range of versions to process, set `startChangesetId` for the start (inclusive) of the desired range and open the source iModel as of the end (inclusive) of the desired range.
   */
  private async processChanges(options: ProcessChangesOptions): Promise<void> {
    this._targetElementIdsRemappedByCode.clear();
    this._targetModelsImportedInCurrentTransform.clear();
    // must wait for initialization of synchronization provenance data
    const exporterDeletesElements =
      (this.exporter.sourceDbChanges?.element.deleteIds.size ?? 0) > 0;
    await this.exporter.exportChanges(await this.getExportInitOpts(options));
    // Old targets of reused source IDs are deleted through onDeleteElements, which the exporter calls only when the
    // source changes delete an element.
    if (
      this.exporter.visitElements &&
      !exporterDeletesElements &&
      this._oldTargetsOfReusedSourceIds.size > 0
    )
      await this.onDeleteElements(new Set());
    this._oldTargetsOfReusedSourceIds.clear();
    await this.completePartiallyCommittedElements();
    await this.completePartiallyCommittedAspects();

    if (this._options.optimizeGeometry)
      this.importer.optimizeGeometry(this._options.optimizeGeometry);

    this.importer.computeProjectExtents();
    await this.finalizeTransformation();

    const defaultSaveTargetChanges = () => {
      this._targetEditTxn.saveChanges();
    };

    await (options.saveTargetChanges ?? defaultSaveTargetChanges)(this);
  }

  /** Changeset data must be initialized in order to build correct changeOptions.
   * Call [[IModelTransformer.initialize]] for initialization of synchronization provenance data
   */
  private async getExportInitOpts(
    opts: ExportChangesOptions
  ): Promise<ExporterInitOptions> {
    if (!this._options.argsForProcessChanges) return {};
    if ("changedInstanceIds" in opts) {
      return {
        changedInstanceIds: opts.changedInstanceIds,
        skipPropagateChangesToRootElements:
          this._options.skipPropagateChangesToRootElements,
      };
    }
    const startChangeset =
      "startChangeset" in opts ? opts.startChangeset : undefined;
    return {
      skipPropagateChangesToRootElements:
        this._options.skipPropagateChangesToRootElements,
      ...(this._changesetRanges
        ? { changesetRanges: this._changesetRanges }
        : startChangeset
          ? { startChangeset }
          : {
              startChangeset: {
                index: (await this.getSynchronizationVersion()).index + 1,
              },
            }),
    };
  }

  /** Combine an array of source elements into a single target element.
   * All source and target elements must be created before calling this method.
   * The "combine" operation is a remap and no properties from the source elements will be exported into the target
   * and provenance will be explicitly tracked by ExternalSourceAspects
   */
  public combineElements(
    sourceElementIds: Id64Array,
    targetElementId: Id64String
  ) {
    for (const elementId of sourceElementIds) {
      this.context.remapElement(elementId, targetElementId);
      this._elementsWithExplicitlyTrackedProvenance.add(elementId);
    }
  }
}

/** IModelTransformer that clones the contents of a template model.
 * @beta
 */
export class TemplateModelCloner extends IModelTransformer {
  /** The Placement to apply to the template. */
  private _transform3d?: Transform;
  /** Accumulates the mapping of sourceElementIds to targetElementIds from the elements in the template model that were cloned. */
  private _sourceIdToTargetIdMap?: Map<Id64String, Id64String>;
  /** Construct a new TemplateModelCloner
   * @param editTxn The [[EditTxn]] to use for all read and write operations. The source and target db are both derived from `editTxn.iModel`. Must be started before constructing.
   * @note The expectation is that the template definitions are within the same iModel where instances will be placed.
   */
  public constructor(editTxn: EditTxn) {
    const target = new IModelImporter(editTxn, {
      autoExtendProjectExtents: false, // autoExtendProjectExtents is intended for transformation service use cases, not template --> instance cloning
    });
    super({ source: editTxn.iModel, target }, { enableProvenance: false }); // WIP: need to decide the proper way to handle provenance
  }
  /** Place a template from the sourceDb at the specified placement in the target model within the targetDb.
   * @param sourceTemplateModelId The Id of the template model in the sourceDb
   * @param targetModelId The Id of the target model (must be a subclass of GeometricModel3d) where the cloned component will be inserted.
   * @param placement The placement for the cloned component.
   * @note *Required References* like the SpatialCategory must be remapped before calling this method.
   * @returns The mapping of sourceElementIds from the template model to the instantiated targetElementIds in the targetDb in case further processing is required.
   */
  public async placeTemplate3d(
    sourceTemplateModelId: Id64String,
    targetModelId: Id64String,
    placement: Placement3d
  ): Promise<Map<Id64String, Id64String>> {
    await this.initialize();
    this.context.remapElement(sourceTemplateModelId, targetModelId);
    this._transform3d = Transform.createOriginAndMatrix(
      placement.origin,
      placement.angles.toMatrix3d()
    );
    this._sourceIdToTargetIdMap = new Map<Id64String, Id64String>();
    await this.exporter.exportModelContents(sourceTemplateModelId);
    // Note: the source --> target mapping was needed during the template model cloning phase (remapping parent/child, for example), but needs to be reset afterwards
    for (const sourceElementId of this._sourceIdToTargetIdMap.keys()) {
      const targetElementId = this.context.findTargetElementId(sourceElementId);
      this._sourceIdToTargetIdMap.set(sourceElementId, targetElementId);
      this.context.removeElement(sourceElementId); // clear the underlying native remapping context for the next clone operation
    }
    return this._sourceIdToTargetIdMap; // return the sourceElementId -> targetElementId Map in case further post-processing is required.
  }

  /** Place a template from the sourceDb at the specified placement in the target model within the targetDb.
   * @param sourceTemplateModelId The Id of the template model in the sourceDb
   * @param targetModelId The Id of the target model (must be a subclass of GeometricModel2d) where the cloned component will be inserted.
   * @param placement The placement for the cloned component.
   * @note *Required References* like the DrawingCategory must be remapped before calling this method.
   * @returns The mapping of sourceElementIds from the template model to the instantiated targetElementIds in the targetDb in case further processing is required.
   */
  public async placeTemplate2d(
    sourceTemplateModelId: Id64String,
    targetModelId: Id64String,
    placement: Placement2d
  ): Promise<Map<Id64String, Id64String>> {
    await this.initialize();
    this.context.remapElement(sourceTemplateModelId, targetModelId);
    this._transform3d = Transform.createOriginAndMatrix(
      Point3d.createFrom(placement.origin),
      placement.rotation
    );
    this._sourceIdToTargetIdMap = new Map<Id64String, Id64String>();
    await this.exporter.exportModelContents(sourceTemplateModelId);
    // Note: the source --> target mapping was needed during the template model cloning phase (remapping parent/child, for example), but needs to be reset afterwards
    for (const sourceElementId of this._sourceIdToTargetIdMap.keys()) {
      const targetElementId = this.context.findTargetElementId(sourceElementId);
      this._sourceIdToTargetIdMap.set(sourceElementId, targetElementId);
      this.context.removeElement(sourceElementId); // clear the underlying native remapping context for the next clone operation
    }
    return this._sourceIdToTargetIdMap; // return the sourceElementId -> targetElementId Map in case further post-processing is required.
  }

  /** Cloning from a template requires this override of onTransformElement. */
  public override async onTransformElement(
    sourceElement: Element
  ): Promise<ElementProps> {
    const referenceIds = sourceElement.getReferenceIds();
    for (const referenceId of referenceIds) {
      // TODO: consider going through all definition elements at once and remapping them to themselves
      if (
        !EntityReferences.isValid(
          await this.context.findTargetEntityId(referenceId)
        )
      ) {
        if (this.context.isBetweenIModels) {
          ITwinError.throwError({
            iTwinErrorId: {
              scope: IModelTransformerErrorScope,
              key: IModelTransformerError.DependencyMappingMissing,
            },
            message: `Remapping for source dependency ${referenceId} not found for target iModel`,
          });
        } else {
          const definitionElement =
            this.sourceDb.elements.tryGetElement<DefinitionElement>(
              referenceId,
              DefinitionElement
            );
          if (
            definitionElement &&
            !(definitionElement instanceof RecipeDefinitionElement)
          ) {
            this.context.remapElement(referenceId, referenceId); // when in the same iModel, can use existing DefinitionElements without remapping
          } else {
            ITwinError.throwError({
              iTwinErrorId: {
                scope: IModelTransformerErrorScope,
                key: IModelTransformerError.DependencyMappingMissing,
              },
              message: `Remapping for dependency ${referenceId} not found`,
            });
          }
        }
      }
    }

    const targetElementProps: ElementProps = await super.onTransformElement(
      sourceElement
    );
    targetElementProps.federationGuid = Guid.createValue(); // clone from template should create a new federationGuid
    targetElementProps.code = Code.createEmpty(); // clone from template should not maintain codes
    if (sourceElement instanceof GeometricElement) {
      const is3d = sourceElement instanceof GeometricElement3d;
      const placementClass = is3d ? Placement3d : Placement2d;
      const placement = placementClass.fromJSON(
        (targetElementProps as GeometricElementProps).placement as any
      );
      if (placement.isValid) {
        nodeAssert(this._transform3d);
        placement.multiplyTransform(this._transform3d);
        (targetElementProps as GeometricElementProps).placement = placement;
      }
    }
    this._sourceIdToTargetIdMap?.set(sourceElement.id, Id64.invalid); // keep track of (source) elementIds from the template model, but the target hasn't been inserted yet
    return targetElementProps;
  }
}
