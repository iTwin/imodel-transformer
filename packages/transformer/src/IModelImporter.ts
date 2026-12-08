/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/
/** @packageDocumentation
 * @module iModels
 */
import {
  DbResult,
  Guid,
  Id64,
  Id64String,
  IModelStatus,
  ITwinError,
  Logger,
} from "@itwin/core-bentley";
import {
  Base64EncodedString,
  ConcreteEntityTypes,
  ECJsNames,
  ElementAspectProps,
  ElementProps,
  EntityProps,
  ExternalSourceAspectProps,
  IModel,
  IModelError,
  ModelProps,
  RelatedElement,
  SubCategoryProps,
} from "@itwin/core-common";
import { TransformerLoggerCategory } from "./TransformerLoggerCategory.js";
import {
  BulkDeleteElementsResult,
  BulkDeleteElementsStatus,
  BulkDeleteFailureReason,
  EditTxn,
  ElementAspect,
  ElementMultiAspect,
  ElementUniqueAspect,
  Entity,
  EntityReferences,
  ExternalSourceAspect,
  IModelDb,
  Relationship,
  RelationshipProps,
  SourceAndTarget,
  SubCategory,
} from "@itwin/core-backend";
import type { RelationshipPropsForDelete } from "./IModelTransformer.js";
import { strict as assert } from "node:assert";
import {
  ElementAspectCleanup,
  externalSourceAspectKey,
  isSameClass,
  tryGetAspect,
} from "./ElementAspectCleanup.js";
import {
  EntityClass,
  PropertyType,
  RelationshipClass,
} from "@itwin/ecschema-metadata";
import {
  IModelTransformerError,
  IModelTransformerErrorScope,
} from "./IModelTransformerError.js";
import { planBulkDelete, queryKeptElements } from "./ElementBulkDelete.js";
import { EntityExistenceCache } from "./EntityExistenceCache.js";
import {
  AspectRowRef,
  BulkAspectWriteMode,
  bulkDeleteAspects,
  bulkInsertAspects,
  bulkUpdateAspects,
  ElementAspectWriteQueue,
  resolveBulkAspectWriteMode,
  timeAspectWrite,
} from "./BulkAspectWrites.js";
import { relationshipEndpointsKey } from "./RelationshipEndpointsKey.js";

/** A proposed ElementAspect and its index in the importer's input. */
interface ProposedAspect {
  props: ElementAspectProps;
  index: number;
}

/** The writes that reconcile one owner's ElementMultiAspects, and the IDs known before writing (inserted rows are `undefined`). */
interface MultiAspectPlan {
  deletes: ElementAspect[];
  updates: ElementAspectProps[];
  inserts: ProposedAspect[];
  result: Array<Id64String | undefined>;
}

const loggerCategory: string = TransformerLoggerCategory.IModelImporter;

const maxListedElements = 10;

/** Lists the first kept references for a log message. */
function formatKeptReferences(
  keptReferences: ReadonlyMap<Id64String, Id64String>
): string {
  const listed = [...keptReferences]
    .slice(0, maxListedElements)
    .map(
      ([elementId, referencingId]) =>
        `${elementId} (referenced by ${referencingId})`
    )
    .join(", ");
  const unlisted = keptReferences.size - maxListedElements;
  return unlisted > 0 ? `${listed}, and ${unlisted} more` : listed;
}

/** True when native validation refused the call because elements in it can't be deleted, such as a definition that
 * something outside the deleted trees still uses. Native code then deletes nothing and lists each refused element.
 */
function isRefusal(result: BulkDeleteElementsResult): boolean {
  return (
    result.status === BulkDeleteElementsStatus.ConstraintViolation &&
    result.failures.length > 0
  );
}

function throwBulkDeleteError(
  result: BulkDeleteElementsResult,
  roots: Iterable<Id64String>
): never {
  // Constraint violations list the blocking elements. Other failures leave every requested root undeleted.
  const failedIds =
    result.failures.length > 0
      ? new Set(result.failures.map((failure) => failure.elementId))
      : new Set(roots);
  ITwinError.throwError<ElementBulkDeleteError>({
    iTwinErrorId: {
      scope: IModelTransformerErrorScope,
      key: IModelTransformerError.ElementBulkDeleteFailed,
    },
    message:
      `Bulk element deletion failed: status ${BulkDeleteElementsStatus[result.status]}, ` +
      `SQLite status ${result.sqlDeleteStatus}, failed element IDs: ${[
        ...failedIds,
      ].join(", ")}`,
    status: result.status,
    sqlDeleteStatus: result.sqlDeleteStatus,
    failedIds,
  });
}

/** Error thrown when native bulk deletion fails to delete one or more requested element trees.
 * @beta
 */
export interface ElementBulkDeleteError extends ITwinError {
  /** Status returned by the native bulk-delete operation. */
  readonly status: BulkDeleteElementsStatus;
  /** SQLite status returned by the native delete statement. */
  readonly sqlDeleteStatus: DbResult;
  /** Target roots that the native operation did not delete. */
  readonly failedIds: ReadonlySet<Id64String>;
}

/** Options provided to [[IModelImporter.optimizeGeometry]] specifying post-processing optimizations to be applied to the iModel's geometry.
 * @beta
 */
export interface OptimizeGeometryOptions {
  /** If true, identify any [GeometryPart]($backend)s that are referenced exactly once. For each such part,
   * replace the reference in the element's geometry stream with the part's own geometry stream, then delete the part.
   */
  inlineUniqueGeometryParts?: boolean;
}

/** Options provided to the [[IModelImporter]] constructor.
 * @beta
 */
export interface IModelImportOptions {
  /** If `true` (the default), compute the projectExtents of the target iModel after elements are imported.
   * The computed projectExtents will either include or exclude *outliers* depending on the `excludeOutliers` flag that defaults to `false`.
   * @see [[IModelImporter.autoExtendProjectExtents]]
   * @see [IModelImporter Options]($docs/learning/transformer/index.md#IModelImporter)
   */
  autoExtendProjectExtents?: boolean | { excludeOutliers: boolean };
  /** See [IModelTransformOptions]($transformer) */
  preserveElementIdsForFiltering?: boolean;
  /** If `true`, simplify the element geometry for visualization purposes. For example, convert b-reps into meshes.
   * @default false
   */
  simplifyElementGeometry?: boolean;
  /**
   * Skip propagating changes made to the root subject, dictionaryModel and IModelImporter._realityDataSourceLinkPartitionStaticId (0xe)
   * If it is set to false, changes to root elements are propagated, the root subject name gets changed and leads to the iModelDb.name property being updated in .initializeiModelDb
   * @default true
   */
  skipPropagateChangesToRootElements?: boolean;
  /** How ElementAspects are written. Defaults to the `TRANSFORMER_BULK_ASPECTS` environment variable, then `"batch"`.
   * Bulk modes are ignored when a subclass overrides `onInsertElementAspect`, `onUpdateElementAspect`, or `onDeleteElementAspect`.
   * @internal Prototype for the bulk ElementAspect APIs.
   */
  bulkAspectWrites?: BulkAspectWriteMode;
}

/** Base class for importing data into an iModel.
 * @see [iModel Transformation and Data Exchange]($docs/learning/transformer/index.md)
 * @see [IModelExporter]($transformer)
 * @see [IModelTransformer]($transformer)
 * @beta
 */
export class IModelImporter {
  /** The read/write target iModel. */
  public readonly targetDb: IModelDb;

  /** The [[EditTxn]] used for write operations on the target iModel.
   * @beta
   */
  protected readonly _editTxn: EditTxn;

  /** The [[EditTxn]] used for write operations on the target iModel.
   * @beta
   */
  public get editTxn(): EditTxn {
    return this._editTxn;
  }

  private readonly _elementAspectCleanup: ElementAspectCleanup;
  private readonly _aspectWriteQueue: ElementAspectWriteQueue;
  /** Whether one target class is a base class of another, keyed by both lowercase class full names. */
  private readonly _isBaseClassCache = new Map<string, boolean>();

  /** The effective [[BulkAspectWriteMode]]: `off` when a subclass overrides a single-aspect write hook.
   * @internal
   */
  public get bulkAspectWriteMode(): BulkAspectWriteMode {
    const proto = IModelImporter.prototype;
    if (
      this.onInsertElementAspect !== proto.onInsertElementAspect ||
      this.onUpdateElementAspect !== proto.onUpdateElementAspect ||
      this.onDeleteElementAspect !== proto.onDeleteElementAspect
    )
      return "off";
    // Queued writes bypass these entry points, so batching would skip subclass overrides.
    if (
      this.options.bulkAspectWrites === "batch" &&
      (this.importElementMultiAspects !== proto.importElementMultiAspects ||
        this.importElementUniqueAspect !== proto.importElementUniqueAspect)
    )
      return "perOwner";
    return this.options.bulkAspectWrites;
  }

  /** Deletes replaceable ElementAspects that an owner batch did not reuse, through this importer's customized deletion callback.
   * @internal
   */
  public get elementAspectCleanup(): ElementAspectCleanup {
    return this._elementAspectCleanup;
  }

  /** resolved initialization options for the importer
   * @beta
   */
  public readonly options: Required<IModelImportOptions>;

  private static _realityDataSourceLinkPartitionStaticId: Id64String = "0xe";

  /**
   * A map of conflicting element code values.
   * In cases where updating an element's code value results in a codeValue conflict, the element's code value will instead be updated to a random guid.
   * The actual codeValue will be stored in this ElementId->CodeValue map.
   * This is needed in cases where the duplicate target element is set to be deleted in the future, or when elements are switching code values with one another and we need a temporary code value.
   * To resolve code values to their intended values call [[IModelImporter.resolveDuplicateCodeValues]].
   */
  private _duplicateCodeValueMap: Map<Id64String, string>;
  private readonly _entityExistenceCaches = new Set<EntityExistenceCache>();
  /**
   * A set of elementIds that the transformer adds to while exporting elements to indicate that the element already exists in the target.
   * Defaults to an empty set.
   * @note
   *
   * This is used as an optimization when `[[IModelTransformOptions.preserveElementIdsForFiltering]]` is set to `true`
   * In normal cases where this option set to `false`,
   * the importer determines whether to insert or update based off of whether the ID is defined on the `elementProps` passed to `importElement`.
   * However, with `preserveElementIdsForFiltering` set to `true`, IDs are always set, so we can't determine insert/update like the normal case.
   * The transformer already knows if an element exists or not by the time `importElement` is called and pushes to this set with `markElementToUpdateForPreserveId`.
   * @note This set should stay small, as right after the transformer pushes to it, the importer will remove from the set.
   */
  private _elementsToUpdateDuringPreserveIds = new Set<Id64String>([]);

  /** The set of target elements that this importer must not directly update or request for deletion.
   * Defaults to an empty set and is populated by consumers or custom transformers.
   * @note Adding an element to this set is typically necessary when remapping a source element to one that already exists in the target and already has the desired properties.
   * @note Deletion protection applies only when the exact element ID is passed to [[deleteElement]] or [[deleteElements]]. It does not protect the element from deletion through a parent, containing model, or other cascading dependency. Consumers that need to preserve such an element must also add every requested deletion root whose cascade would delete it.
   */
  public readonly doNotUpdateElementIds = new Set<Id64String>([]);

  /** This set is ONLY used for elements that are always present even in an "empty" iModel. We will use this set to filter out changes to root elements if [[IModelTransformOptions.skipPropagateChangesToRootElements]] is false. */
  private readonly _rootElementIds = new Set<Id64String>([
    IModel.rootSubjectId,
    IModel.dictionaryId,
    IModelImporter._realityDataSourceLinkPartitionStaticId,
  ]);

  /** The number of entity changes before incremental progress should be reported via the [[onProgress]] callback. */
  public progressInterval: number = 1000;
  /** Tracks the current total number of entity changes. */
  private _progressCounter: number = 0;
  /** */
  private _modelPropertiesToIgnore = new Set<string>([
    "geometryGuid", // cannot compare GeometricModel.GeometryGuid values across iModels
  ]);

  /** Construct a new IModelImporter
   * @param editTxn The [[EditTxn]] to use for write operations on the target iModel. The target db is derived from `editTxn.iModel`.
   * @param options The options that specify how the import should be done.
   */
  public constructor(editTxn: EditTxn, options?: IModelImportOptions) {
    this.targetDb = editTxn.iModel;
    this._editTxn = editTxn;
    this.options = {
      autoExtendProjectExtents: options?.autoExtendProjectExtents ?? true,
      preserveElementIdsForFiltering:
        options?.preserveElementIdsForFiltering ?? false,
      simplifyElementGeometry: options?.simplifyElementGeometry ?? false,
      skipPropagateChangesToRootElements:
        options?.skipPropagateChangesToRootElements ?? true,
      bulkAspectWrites: resolveBulkAspectWriteMode(options?.bulkAspectWrites),
    };
    this._duplicateCodeValueMap = new Map<Id64String, string>();
    this._aspectWriteQueue = new ElementAspectWriteQueue(this._editTxn);
    this._elementAspectCleanup = new ElementAspectCleanup(
      this.targetDb,
      this._editTxn,
      async (aspect) => this.onDeleteElementAspect(aspect),
      () => {
        const mode = this.bulkAspectWriteMode;
        if (mode === "off") return undefined;
        if (mode === "perOwner")
          return async (aspects) => this.deleteElementAspectsBulk(aspects);
        // Write the batch's queued updates and inserts with its deletes.
        return async (aspects) => {
          for (const aspect of aspects)
            this._aspectWriteQueue.enqueueDelete(aspect, true);
          await this.flushElementAspectWrites();
        };
      }
    );
  }

  /** Register a transformation-scoped existence cache for delete invalidation.
   * @internal
   */
  public registerEntityExistenceCache(cache: EntityExistenceCache): void {
    this._entityExistenceCaches.add(cache);
  }

  /** Stop invalidating a transformation-scoped existence cache.
   * @internal
   */
  public unregisterEntityExistenceCache(cache: EntityExistenceCache): void {
    this._entityExistenceCaches.delete(cache);
  }

  /**
   * Checks [[IModelImportOptions.skipPropagateChangesToRootElements]], [[IModelImporter.rootElementIds]], and [[IModelImporter.doNotUpdateElementIds]] and returns true for 'do not update', false for do 'update'.
   */
  private doNotUpdateElement(elementId: Id64String): boolean {
    if (
      this.options.skipPropagateChangesToRootElements &&
      this._rootElementIds.has(elementId)
    )
      return true;
    if (this.doNotUpdateElementIds.has(elementId)) return true;
    return false;
  }

  /**
   * Marks an element so that it can be updated during import when [[IModelTransformOptions.preserveElementIdsForFiltering]] is set to true.
   */
  public markElementToUpdateDuringPreserveIds(elementId: Id64String) {
    if (this._rootElementIds.has(elementId)) {
      return;
    }
    this._elementsToUpdateDuringPreserveIds.add(elementId);
  }

  /** Import the specified ModelProps (either as an insert or an update) into the target iModel. */
  public async importModel(modelProps: ModelProps): Promise<void> {
    if (undefined === modelProps.id || !Id64.isValidId64(modelProps.id))
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.InvalidModelId,
        },
        message:
          "Model Id not provided, should be the same as the ModeledElementId",
      });

    if (this.doNotUpdateElement(modelProps.id)) {
      Logger.logInfo(
        loggerCategory,
        `Do not update target model ${modelProps.id}`
      );
      return;
    }
    try {
      const model = this.targetDb.models.getModel(modelProps.id); // throws IModelError.NotFound if model does not exist
      if (hasEntityChanged(model, modelProps, this._modelPropertiesToIgnore)) {
        await this.onUpdateModel(modelProps);
      }
    } catch (error) {
      // catch NotFound error and insertModel
      if (
        error instanceof IModelError &&
        error.errorNumber === IModelStatus.NotFound
      ) {
        await this.onInsertModel(modelProps);
        return;
      }
      throw error;
    }
  }

  /** Create a new Model from the specified ModelProps and insert it into the target iModel.
   * @note A subclass may override this method to customize insert behavior but should call `super.onInsertModel`.
   */
  protected async onInsertModel(modelProps: ModelProps): Promise<Id64String> {
    try {
      const modelId: Id64String = this._editTxn.insertModel(modelProps);
      Logger.logInfo(
        loggerCategory,
        `Inserted ${this.formatModelForLogger(modelProps)}`
      );
      await this.trackProgress();
      return modelId;
    } catch (error) {
      if (!this.targetDb.containsClass(modelProps.classFullName)) {
        // Translate only confirmed missing-class failures; otherwise retain the backend error's identity.
        ITwinError.throwError({
          iTwinErrorId: {
            scope: IModelTransformerErrorScope,
            key: IModelTransformerError.TargetClassNotFound,
          },
          message: `Model class "${modelProps.classFullName}" not found in the target iModel. Was the latest version of the schema imported?`,
          cause: error,
        });
      }
      throw error;
    }
  }

  /** Update an existing Model in the target iModel from the specified ModelProps.
   * @note A subclass may override this method to customize update behavior but should call `super.onUpdateModel`.
   */
  protected async onUpdateModel(modelProps: ModelProps): Promise<void> {
    this._editTxn.updateModel(modelProps);
    Logger.logInfo(
      loggerCategory,
      `Updated ${this.formatModelForLogger(modelProps)}`
    );
    await this.trackProgress();
  }

  /** Format a Model for the Logger. */
  private formatModelForLogger(modelProps: ModelProps): string {
    // eslint-disable-next-line @typescript-eslint/no-non-null-assertion
    return `${modelProps.classFullName} [${modelProps.id!}]`;
  }

  /**
   * Tries to update an element with the specified element properties.
   * If a duplicate code error occurs, it assigns a new unique code value and retries the update
   */
  private async tryUpdateElement(elemProps: ElementProps) {
    try {
      await this.onUpdateElement(elemProps);
    } catch (err) {
      if ((err as IModelError).errorNumber === IModelStatus.DuplicateCode) {
        assert(
          elemProps.code.value !== undefined,
          "NULL code values are always considered unique and cannot clash"
        );
        // eslint-disable-next-line @typescript-eslint/no-non-null-assertion
        this._duplicateCodeValueMap.set(elemProps.id!, elemProps.code.value);
        // Using NULL code values as an alternative is not valid because definition elements cannot have NULL code values.
        elemProps.code.value = Guid.createValue();
        await this.onUpdateElement(elemProps);
      } else {
        throw err;
      }
    }
  }

  /** Import the specified ElementProps (either as an insert or an update) into the target iModel. */
  public async importElement(elementProps: ElementProps): Promise<Id64String> {
    if (
      undefined !== elementProps.id &&
      this.doNotUpdateElement(elementProps.id)
    ) {
      Logger.logInfo(
        loggerCategory,
        `Do not update target element ${elementProps.id}`
      );
      return elementProps.id;
    }

    if (this.options.preserveElementIdsForFiltering) {
      if (elementProps.id === undefined) {
        ITwinError.throwError({
          iTwinErrorId: {
            scope: IModelTransformerErrorScope,
            key: IModelTransformerError.ElementIdRequired,
          },
          message:
            "elementProps.id must be defined during a preserveIds operation",
        });
      }

      // Categories are the only element that onInserted will immediately insert a new element (their default subcategory)
      // since default subcategories always exist and always will be inserted after their categories, we treat them as an update
      // to prevent duplicate inserts.
      // Always present elements (0xe, 0x1, 0x10) also will be updated to prevent duplicate inserts.
      if (
        (isSubCategory(elementProps) && isDefaultSubCategory(elementProps)) ||
        this._rootElementIds.has(elementProps.id)
      ) {
        await this.onUpdateElement(elementProps);
      } else {
        if (this._elementsToUpdateDuringPreserveIds.has(elementProps.id)) {
          await this.tryUpdateElement(elementProps);
          this._elementsToUpdateDuringPreserveIds.delete(elementProps.id);
        } else {
          await this.onInsertElement(elementProps);
        }
      }
    } else {
      if (undefined !== elementProps.id) {
        await this.tryUpdateElement(elementProps);
      } else {
        elementProps.id = await this.onInsertElement(elementProps); // targetElementProps.id assigned by insertElement
      }
    }
    return elementProps.id;
  }

  /** Create a new Element from the specified ElementProps and insert it into the target iModel.
   * @returns The Id of the newly inserted Element.
   * @note A subclass may override this method to customize insert behavior but should call `super.onInsertElement`.
   */
  protected async onInsertElement(
    elementProps: ElementProps
  ): Promise<Id64String> {
    try {
      const elementId = this._editTxn.insertElement(elementProps, {
        forceUseId: this.options.preserveElementIdsForFiltering,
      });
      // set the id like [IModelDb.insertElement]($backend), does, the raw nativeDb method does not
      elementProps.id = elementId;
      Logger.logInfo(
        loggerCategory,
        `Inserted ${this.formatElementForLogger(elementProps)}`
      );
      await this.trackProgress();
      if (this.options.simplifyElementGeometry) {
        this.targetDb.simplifyElementGeometry({
          id: elementId,
          convertBReps: true,
        });
        Logger.logInfo(
          loggerCategory,
          `Simplified element geometry for ${this.formatElementForLogger(
            elementProps
          )}`
        );
      }
      return elementId;
    } catch (error) {
      if (!this.targetDb.containsClass(elementProps.classFullName)) {
        ITwinError.throwError({
          iTwinErrorId: {
            scope: IModelTransformerErrorScope,
            key: IModelTransformerError.TargetClassNotFound,
          },
          message: `Element class "${elementProps.classFullName}" not found in the target iModel. Was the latest version of the schema imported?`,
          cause: error,
        });
      }
      throw error;
    }
  }

  /** Update an existing Element in the target iModel from the specified ElementProps.
   * @note A subclass may override this method to customize update behavior but should call `super.onUpdateElement`.
   */
  protected async onUpdateElement(elementProps: ElementProps): Promise<void> {
    if (!elementProps.id) {
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.ElementIdRequired,
        },
        message: "ElementId not provided",
      });
    }
    this._editTxn.updateElement(elementProps);
    Logger.logInfo(
      loggerCategory,
      `Updated ${this.formatElementForLogger(elementProps)}`
    );
    await this.trackProgress();
    if (this.options.simplifyElementGeometry) {
      this.targetDb.simplifyElementGeometry({
        id: elementProps.id,
        convertBReps: true,
      });
      Logger.logInfo(
        loggerCategory,
        `Simplified element geometry for ${this.formatElementForLogger(
          elementProps
        )}`
      );
    }
  }

  /** Deletes one target element tree through [[deleteElements]]. */
  public async deleteElement(elementId: Id64String): Promise<void> {
    await this.deleteElements(new Set([elementId]));
  }

  /** Adds roots required by code-scope dependencies, then deletes the target element trees in as few native operations as their references allow.
   * Usually one native operation is enough. When a tree contains a definition, such as a category, that another deleted element uses, the elements that use it are deleted first.
   * Elements that something outside the deleted trees still references are kept, with a warning, and the rest are deleted.
   * When native validation refuses elements that something still uses in a way the importer can't check in advance, such as a geometry part that
   * geometry outside the deleted trees places, those elements are kept as well, with a warning, and the rest are deleted.
   * @note An override must call `super.onDeleteElements` once to perform the deletion.
   */
  protected async onDeleteElements(
    elementIds: ReadonlySet<Id64String>
  ): Promise<void> {
    const requestedIds = new Set(elementIds);
    const keptReferences = new Map<Id64String, Id64String>();
    const refusals = new Map<Id64String, BulkDeleteFailureReason>();
    let rootCount = 0;
    let operationCount = 0;
    for (;;) {
      const plan = await planBulkDelete(this.targetDb, requestedIds);
      const newKeptReferences = new Map(
        [...plan.keptReferences].filter(([id]) => !keptReferences.has(id))
      );
      if (newKeptReferences.size > 0) {
        Logger.logWarning(
          loggerCategory,
          `Kept ${newKeptReferences.size} elements that elements outside the deleted trees still reference, and the elements that contain them: ${formatKeptReferences(
            newKeptReferences
          )}`
        );
        for (const [id, referencingId] of newKeptReferences)
          keptReferences.set(id, referencingId);
      }

      let refusal:
        { result: BulkDeleteElementsResult; roots: Id64String[] } | undefined;
      for (const roots of plan.phases) {
        rootCount += roots.length;
        ++operationCount;
        const result = this._editTxn.deleteElements(roots);
        if (result.status === BulkDeleteElementsStatus.Success) continue;
        if (!isRefusal(result)) throwBulkDeleteError(result, roots);
        refusal = { result, roots };
        break;
      }
      if (!refusal) break;

      // Keep the refused elements and every requested element whose deletion would delete them, then plan again.
      // The refused call deleted nothing. Requested trees that earlier calls deleted no longer exist, so the next plan skips them.
      const refusedIds = new Set(
        refusal.result.failures.map((failure) => failure.elementId)
      );
      const requestedCount = requestedIds.size;
      for (const id of await queryKeptElements(this.targetDb, refusedIds))
        requestedIds.delete(id);
      if (requestedIds.size === requestedCount)
        throwBulkDeleteError(refusal.result, refusal.roots);
      for (const { elementId, reason } of refusal.result.failures)
        refusals.set(elementId, reason);
    }

    if (refusals.size > 0) {
      Logger.logWarning(
        loggerCategory,
        `Kept ${refusals.size} elements that native deletion refused, such as a geometry part that geometry outside the deleted trees places, and the elements that contain them: ${this.formatRefusedElements(
          refusals
        )}`
      );
    }
    if (operationCount === 0) return;

    Logger.logInfo(
      loggerCategory,
      `Deleted ${elementIds.size} requested element trees using ${rootCount} native deletion roots in ${operationCount} native operations`
    );
    await this.trackProgress(elementIds.size);
  }

  /** Lists the first refused elements, with their class, code, and refusal reason, for a log message. */
  private formatRefusedElements(
    refusals: ReadonlyMap<Id64String, BulkDeleteFailureReason>
  ): string {
    const listed = [...refusals]
      .slice(0, maxListedElements)
      .map(([elementId, reason]) => {
        const reasonName = BulkDeleteFailureReason[reason];
        const props = this.targetDb.elements.tryGetElementProps(elementId);
        if (!props) return `${elementId} (${reasonName})`;
        return props.code.value
          ? `${elementId} (${props.classFullName} "${props.code.value}", ${reasonName})`
          : `${elementId} (${props.classFullName}, ${reasonName})`;
      })
      .join(", ");
    const unlisted = refusals.size - maxListedElements;
    return unlisted > 0 ? `${listed}, and ${unlisted} more` : listed;
  }

  /** Deletes target element trees, using one native operation unless references between the trees require more.
   * Requested roots in [[doNotUpdateElementIds]] are skipped. This does not prevent an element in that set from being deleted as part of another root's cascade.
   * Elements that something outside the deleted trees still uses are kept, along with their child elements and sub-models and the elements that contain them. A warning lists them.
   * That includes elements that native validation refuses because of a use the importer doesn't check in advance, such as geometry outside the deleted trees that places a geometry part in them.
   * @throws [[ElementBulkDeleteError]] if a native operation fails with a database error, or refuses elements that no requested element contains. Deletions from that and earlier native operations stay pending in the caller-owned transaction. Abandon the transaction before retrying.
   */
  public async deleteElements(
    elementIds: ReadonlySet<Id64String>
  ): Promise<void> {
    const idsToDelete = new Set<Id64String>();
    for (const elementId of elementIds) {
      if (!this.doNotUpdateElement(elementId)) {
        idsToDelete.add(elementId);
        continue;
      }
      Logger.logInfo(
        loggerCategory,
        `Do not delete target element ${elementId}`
      );
    }
    if (idsToDelete.size === 0) return;
    await this.flushElementAspectWrites();
    await this.onDeleteElements(idsToDelete);
    // Element deletion cascades can remove descendants and their submodels.
    for (const cache of this._entityExistenceCaches)
      cache.clearDb(this.targetDb);
  }

  /** Delete the specified Model from the target iModel.
   * @note A subclass may override this method to customize delete behavior but should call `super.onDeleteModel`.
   */
  protected async onDeleteModel(modelId: Id64String): Promise<void> {
    this._editTxn.deleteModel(modelId);
    Logger.logInfo(loggerCategory, `Deleted model ${modelId}`);
    await this.trackProgress();
  }

  /** Delete the specified Model from the target iModel. */
  public async deleteModel(modelId: Id64String): Promise<void> {
    await this.flushElementAspectWrites();
    await this.onDeleteModel(modelId);
    const modelReference = EntityReferences.fromEntityType(
      modelId,
      ConcreteEntityTypes.Model
    );
    for (const cache of this._entityExistenceCaches)
      cache.invalidate(this.targetDb, modelReference);
  }

  /** Format an Element for the Logger. */
  private formatElementForLogger(elementProps: ElementProps): string {
    const namePiece: string = elementProps.code.value
      ? `${elementProps.code.value} `
      : elementProps.userLabel
        ? `${elementProps.userLabel} `
        : "";
    return `${elementProps.classFullName} ${namePiece}[${elementProps.id}]`;
  }

  /** Import an ElementUniqueAspect into the target iModel.
   * @note Only an existing aspect of exactly `aspectProps.classFullName` on the owner is reused, and it is updated only when its properties differ.
   * iModel unique-aspect writes treat base and derived classes as one slot: inserting replaces an aspect of a derived class, and deleting an aspect of a base class can also delete derived ones (it does before iTwin.js 5.16).
   * So if there is no exact match, the owner's unique aspects of a base or derived class are deleted through [[onDeleteElementAspect]] before the aspect is inserted.
   * If there is one, base-class aspects that the transformer would delete after the owner's aspects are imported are deleted first, and the aspect is inserted again if that deleted it too.
   * @returns the ID of the reused or inserted aspect
   */
  public async importElementUniqueAspect(
    aspectProps: ElementAspectProps
  ): Promise<Id64String> {
    const { existing, related } = this.findTargetUniqueAspects(aspectProps);
    if (existing === undefined) {
      // Delete related aspects first so deletion hooks run and later deletions
      // cannot remove the new aspect.
      await this.deleteRelatedUniqueAspects(related);
      return this.onInsertElementAspect(aspectProps);
    }
    this._elementAspectCleanup.retain(existing.id);
    // Deleting a base-class aspect after the import could also delete the
    // matched aspect, so delete it now. Derived-class aspects can be left for
    // the cleanup because deleting them doesn't affect a base class.
    const doomedBases = related.filter(
      (aspect) =>
        this._elementAspectCleanup.isCandidate(aspect.id) &&
        this.isBaseClassOf(aspect.classFullName, aspectProps.classFullName)
    );
    if (doomedBases.length > 0) {
      await this.deleteRelatedUniqueAspects(doomedBases);
      if (tryGetAspect(this.targetDb, existing.id) === undefined)
        return this.onInsertElementAspect(aspectProps);
    }
    if (hasEntityChanged(existing, aspectProps)) {
      aspectProps.id = existing.id;
      await this.onUpdateElementAspect(aspectProps);
    }
    return existing.id;
  }

  /** Queues the import of an ElementUniqueAspect, like [[importElementUniqueAspect]]. `onId` receives the target aspect ID, after [[flushElementAspectWrites]] for an insert.
   * When the owner has unique aspects of a base or derived class, pending writes are flushed and the aspect is imported immediately instead.
   * @internal Batch-mode prototype.
   */
  public async queueElementUniqueAspect(
    aspectProps: ElementAspectProps,
    onId: (id: Id64String) => void
  ): Promise<void> {
    // A pending write of this or a related class isn't in the target yet, so write it before reading.
    if (
      this._aspectWriteQueue.hasPendingTrackedWrite(
        aspectProps.element.id,
        (classFullName) =>
          isSameClass({ classFullName }, aspectProps.classFullName) ||
          this.areRelatedClasses(classFullName, aspectProps.classFullName)
      )
    )
      await this.flushElementAspectWrites();
    const { existing, related } = this.findTargetUniqueAspects(aspectProps);
    if (related.length > 0) {
      onId(await this.importElementUniqueAspect(aspectProps));
      return;
    }
    if (existing === undefined) {
      this._aspectWriteQueue.enqueueInsert(aspectProps, true, onId);
      return;
    }
    this._elementAspectCleanup.retain(existing.id);
    if (hasEntityChanged(existing, aspectProps)) {
      aspectProps.id = existing.id;
      this._aspectWriteQueue.enqueueUpdate(aspectProps, true);
    }
    onId(existing.id);
  }

  /** Returns the owner's target unique aspect of exactly the class of `aspectProps`, and its unique aspects of a base or derived class. */
  private findTargetUniqueAspects(aspectProps: ElementAspectProps): {
    existing?: ElementAspect;
    related: ElementAspect[];
  } {
    const elementId = aspectProps.element.id;
    const uniqueAspects =
      this._elementAspectCleanup
        .getAspects(elementId)
        ?.filter((aspect) => aspect instanceof ElementUniqueAspect) ??
      this.targetDb.elements.getAspects(
        elementId,
        ElementUniqueAspect.classFullName
      );
    const existing = uniqueAspects.find((aspect) =>
      isSameClass(aspect, aspectProps.classFullName)
    );
    const related = uniqueAspects.filter(
      (aspect) =>
        !isSameClass(aspect, aspectProps.classFullName) &&
        this.areRelatedClasses(aspect.classFullName, aspectProps.classFullName)
    );
    return { existing, related };
  }

  /** Returns the element's target aspects of exactly `classFullName`, in ECInstanceId order.
   * Inside a transformer owner batch these come from the batch's loaded aspects; otherwise from the target iModel.
   */
  private getTargetAspects(
    elementId: Id64String,
    classFullName: string
  ): ElementAspect[] {
    return (
      this._elementAspectCleanup.getAspects(elementId, classFullName) ??
      // getAspects is polymorphic; keep only the exact class so aspects of a
      // derived class are handled with their own class.
      this.targetDb.elements
        .getAspects(elementId, classFullName)
        .filter((aspect) => isSameClass(aspect, classFullName))
    );
  }

  /** Deletes unique aspects through [[onDeleteElementAspect]], skipping any that deleting an aspect of a base class already deleted. */
  private async deleteRelatedUniqueAspects(
    aspects: readonly ElementAspect[]
  ): Promise<void> {
    for (const { id } of aspects) {
      this._elementAspectCleanup.retain(id);
      const aspect = tryGetAspect(this.targetDb, id);
      if (aspect !== undefined) await this.onDeleteElementAspect(aspect);
    }
  }

  /** Whether either class is a base class of the other in the target schemas. */
  private areRelatedClasses(
    classFullName: string,
    otherClassFullName: string
  ): boolean {
    return (
      this.isBaseClassOf(classFullName, otherClassFullName) ||
      this.isBaseClassOf(otherClassFullName, classFullName)
    );
  }

  /** Whether `baseClassFullName` is a base class of `classFullName`, or the same class, in the target schemas. Results for classes that both exist are cached. */
  private isBaseClassOf(
    baseClassFullName: string,
    classFullName: string
  ): boolean {
    const key = `${baseClassFullName}|${classFullName}`
      .replace(/\./g, ":")
      .toLowerCase();
    const cached = this._isBaseClassCache.get(key);
    if (cached !== undefined) return cached;
    const schemaContext = this.targetDb.schemaContext;
    const baseClass = schemaContext.getSchemaItemSync(
      baseClassFullName,
      EntityClass
    );
    const entityClass = schemaContext.getSchemaItemSync(
      classFullName,
      EntityClass
    );
    if (baseClass === undefined || entityClass === undefined) return false;
    const result = entityClass.isSync(baseClass);
    this._isBaseClassCache.set(key, result);
    return result;
  }

  /** Import the collection of ElementMultiAspects into the target iModel.
   * @param aspectPropsArray The ElementMultiAspects to import
   * @param filterFunc Optional filter func that is used to exclude target ElementMultiAspects that were added during iModel transformation from the update detection logic.
   * @note For insert vs. update reasons, it is important to process all ElementMultiAspects owned by an Element at once since we don't have aspect-specific provenance.
   * @note Aspects are grouped by `classFullName` and matched only against existing target aspects of exactly that class. A props with the same property values as a target aspect reuses it unchanged. An ExternalSourceAspect props with the same kind, scope, and identifier as a remaining target aspect updates it in place. Other changed props have no identity to pair them by, so they are inserted and the remaining target aspects of those classes are deleted. Target aspects of other classes, including derived classes, are not changed.
   * All deletes happen before any update or insert, and a changed aspect is never paired with an arbitrary target aspect, so removing, adding, or changing an aspect doesn't move another aspect's value into a target aspect, which a unique index on the aspect class would reject.
   * @returns the array of ids of the resulting ElementMultiAspects, in the same order of the aspectPropsArray parameter
   */
  public async importElementMultiAspects(
    aspectPropsArray: ElementAspectProps[],
    /** caller must use this to enforce any aspects added by IModelTransformer are not considered for update */
    filterFunc: (a: ElementMultiAspect) => boolean = () => true
  ): Promise<Id64String[]> {
    const { deletes, updates, inserts, result } = this.planElementMultiAspects(
      aspectPropsArray,
      filterFunc
    );

    // Deleting first frees any unique index values that the deleted aspects
    // hold before an update or insert writes them.
    if (this.bulkAspectWriteMode === "off") {
      for (const aspect of deletes) await this.onDeleteElementAspect(aspect);
      for (const props of updates) await this.onUpdateElementAspect(props);
      for (const { props, index } of inserts)
        result[index] = await this.onInsertElementAspect(props);
    } else {
      await this.deleteElementAspectsBulk(deletes);
      await this.updateElementAspectsBulk(updates);
      const ids = await this.insertElementAspectsBulk(
        inserts.map(({ props }) => props)
      );
      inserts.forEach(({ index }, i) => {
        result[index] = ids[i];
      });
    }

    assert(result.every((r) => r !== undefined));
    return result;
  }

  /** Queues the import of one owner's ElementMultiAspects, like [[importElementMultiAspects]]. `onId` receives each input index and its target aspect ID, after [[flushElementAspectWrites]] for inserts.
   * @internal Batch-mode prototype.
   */
  public async queueElementMultiAspects(
    aspectPropsArray: ElementAspectProps[],
    filterFunc: ((a: ElementMultiAspect) => boolean) | undefined,
    onId: (index: number, id: Id64String) => void
  ): Promise<void> {
    if (aspectPropsArray.length === 0) return;
    // A pending write of one of these classes isn't in the target yet, so write it before reading.
    const elementId = aspectPropsArray[0].element.id;
    if (
      this._aspectWriteQueue.hasPendingTrackedWrite(
        elementId,
        (classFullName) =>
          aspectPropsArray.some((props) =>
            isSameClass({ classFullName }, props.classFullName)
          )
      )
    )
      await this.flushElementAspectWrites();

    const { deletes, updates, inserts, result } = this.planElementMultiAspects(
      aspectPropsArray,
      filterFunc
    );
    for (const aspect of deletes)
      this._aspectWriteQueue.enqueueDelete(aspect, true);
    for (const props of updates)
      this._aspectWriteQueue.enqueueUpdate(props, true);
    for (const { props, index } of inserts)
      this._aspectWriteQueue.enqueueInsert(props, true, (id) =>
        onId(index, id)
      );
    result.forEach((id, index) => {
      if (id !== undefined) onId(index, id);
    });
  }

  /** Matches proposed ElementMultiAspects with the owner's target aspects, class by class, as described for [[importElementMultiAspects]], and retains the matched target aspects. */
  private planElementMultiAspects(
    aspectPropsArray: ElementAspectProps[],
    filterFunc: (a: ElementMultiAspect) => boolean = () => true
  ): MultiAspectPlan {
    const result = new Array<Id64String | undefined>(
      aspectPropsArray.length
    ).fill(undefined);
    const deletes: ElementAspect[] = [];
    const updates: ElementAspectProps[] = [];
    const inserts: ProposedAspect[] = [];

    if (aspectPropsArray.length === 0) {
      return { deletes, updates, inserts, result };
    }

    const elementId: Id64String = aspectPropsArray[0].element.id;
    const proposedAspectsByClass = new Map<string, ProposedAspect[]>();
    aspectPropsArray.forEach((props, index): void => {
      const proposedAspects =
        proposedAspectsByClass.get(props.classFullName) ?? [];
      proposedAspects.push({ props, index });
      proposedAspectsByClass.set(props.classFullName, proposedAspects);
    });

    for (const [
      aspectClassFullName,
      proposedAspects,
    ] of proposedAspectsByClass) {
      const currentAspects = this.getTargetAspects(
        elementId,
        aspectClassFullName
      ).filter(filterFunc);
      for (const aspect of currentAspects)
        this._elementAspectCleanup.retain(aspect.id);

      const matched = new Array<boolean>(currentAspects.length).fill(false);
      const pair = (
        proposed: ProposedAspect,
        currentIndex: number,
        changed: boolean
      ): void => {
        const current = currentAspects[currentIndex];
        matched[currentIndex] = true;
        proposed.props.id = current.id;
        result[proposed.index] = current.id;
        if (changed) updates.push(proposed.props);
      };
      /** Pairs each of `candidates` with the first unpaired target aspect that `isMatch` accepts, and returns the candidates left unpaired. `changed` tells whether this pass's pairs differ from their target aspects. */
      const pairFirst = (
        candidates: ProposedAspect[],
        isMatch: (current: ElementAspect, proposed: ProposedAspect) => boolean,
        changed: boolean
      ): ProposedAspect[] =>
        candidates.filter((proposed) => {
          const currentIndex = currentAspects.findIndex(
            (current, index) => !matched[index] && isMatch(current, proposed)
          );
          if (currentIndex === -1) return true;
          pair(proposed, currentIndex, changed);
          return false;
        });

      // Unchanged aspects usually keep their order, so try the aspect at the
      // same position before searching the others.
      let unpaired = proposedAspects.filter((proposed, index) => {
        if (
          index >= currentAspects.length ||
          hasEntityChanged(currentAspects[index], proposed.props)
        )
          return true;
        pair(proposed, index, false);
        return false;
      });
      unpaired = pairFirst(
        unpaired,
        (current, proposed) => !hasEntityChanged(current, proposed.props),
        false
      );
      if (
        isSameClass(
          { classFullName: aspectClassFullName },
          ExternalSourceAspect.classFullName
        )
      )
        unpaired = pairFirst(
          unpaired,
          (current, proposed) =>
            externalSourceAspectKey(current as ExternalSourceAspect) ===
            externalSourceAspectKey(
              proposed.props as ExternalSourceAspectProps
            ),
          // Any unchanged target aspect was already paired by value.
          true
        );
      // Without a known identity, pairing a changed aspect with an arbitrary
      // target aspect could move another aspect's values into it, which a
      // unique index on the class would reject, so it's replaced instead.
      inserts.push(...unpaired);
      currentAspects.forEach((aspect, index) => {
        if (!matched[index]) deletes.push(aspect);
      });
    }

    return { deletes, updates, inserts, result };
  }

  /** Inserts aspects with one bulk call, keeping per-aspect logging and progress. */
  private async insertElementAspectsBulk(
    propsArray: readonly ElementAspectProps[]
  ): Promise<Id64String[]> {
    if (propsArray.length === 0) return [];
    let ids: Id64String[];
    try {
      ids = this.writeAspectsBulk(propsArray, () =>
        bulkInsertAspects(this._editTxn, propsArray)
      );
    } catch (error) {
      this.throwIfAspectClassNotFound(propsArray, error);
      throw error;
    }
    for (const props of propsArray)
      Logger.logInfo(
        loggerCategory,
        `Inserted ${this.formatElementAspectForLogger(props)}`
      );
    await this.trackProgress(propsArray.length);
    return ids;
  }

  /** Updates aspects with one bulk call, keeping per-aspect logging and progress. */
  private async updateElementAspectsBulk(
    propsArray: readonly ElementAspectProps[]
  ): Promise<void> {
    if (propsArray.length === 0) return;
    this.writeAspectsBulk(propsArray, () =>
      bulkUpdateAspects(this._editTxn, propsArray)
    );
    for (const props of propsArray)
      Logger.logInfo(
        loggerCategory,
        `Updated ${this.formatElementAspectForLogger(props)}`
      );
    await this.trackProgress(propsArray.length);
  }

  /** Deletes aspects with one bulk call, keeping per-aspect logging and progress. */
  private async deleteElementAspectsBulk(
    aspects: readonly AspectRowRef[]
  ): Promise<void> {
    if (aspects.length === 0) return;
    this.writeAspectsBulk(aspects, () =>
      bulkDeleteAspects(this._editTxn, aspects)
    );
    for (const aspect of aspects)
      Logger.logInfo(
        loggerCategory,
        `Deleted ${this.formatElementAspectForLogger(aspect)}`
      );
    await this.trackProgress(aspects.length);
  }

  /** Runs a bulk aspect write for the owners of `aspects`, bracketed for [[ElementAspectCleanup]] like the per-aspect hooks. */
  private writeAspectsBulk<T>(
    aspects: Iterable<{ readonly element: { readonly id: Id64String } }>,
    write: () => T
  ): T {
    for (const aspect of aspects)
      this._elementAspectCleanup.beforeWrite(aspect.element.id);
    const result = write();
    this._elementAspectCleanup.afterWrite();
    return result;
  }

  /** Throws [[IModelTransformerError.TargetClassNotFound]] for the first aspect whose class the target iModel lacks. */
  private throwIfAspectClassNotFound(
    propsArray: Iterable<ElementAspectProps>,
    error: unknown
  ): void {
    for (const props of propsArray) {
      if (this.targetDb.containsClass(props.classFullName)) continue;
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.TargetClassNotFound,
        },
        message: `ElementAspect class "${props.classFullName}" not found in the target iModel. Was the latest version of the schema imported?`,
        cause: error,
      });
    }
  }

  /** Queues an ElementAspect insert that the importer does not log or count toward progress, such as transformer provenance.
   * A later insert with the same `key` before the next flush is merged into this one instead of adding a row.
   * @internal Batch-mode prototype.
   */
  public queueUntrackedElementAspectInsert(
    aspectProps: ElementAspectProps,
    onId?: (id: Id64String) => void,
    key?: string
  ): void {
    this._aspectWriteQueue.enqueueInsert(aspectProps, false, onId, key);
  }

  /** Queues an ElementAspect update that the importer does not log or count toward progress, such as transformer provenance.
   * @internal Batch-mode prototype.
   */
  public queueUntrackedElementAspectUpdate(
    aspectProps: ElementAspectProps
  ): void {
    this._aspectWriteQueue.enqueueUpdate(aspectProps, false);
  }

  /** Writes queued ElementAspect writes without reporting progress. Returns the number of tracked rows written.
   * @internal Batch-mode prototype.
   */
  public flushElementAspectWritesSync(): number {
    const queue = this._aspectWriteQueue;
    if (queue.size === 0) return 0;
    const inserts = queue.pendingInserts;
    try {
      return this.writeAspectsBulk(
        [...queue.ownerIds].map((id) => ({ element: { id } })),
        () =>
          queue.flush((kind, props) => {
            const verb =
              kind === "insert"
                ? "Inserted"
                : kind === "update"
                  ? "Updated"
                  : "Deleted";
            Logger.logInfo(
              loggerCategory,
              `${verb} ${this.formatElementAspectForLogger(props)}`
            );
          })
      );
    } catch (error) {
      this.throwIfAspectClassNotFound(inserts, error);
      throw error;
    }
  }

  /** Writes queued ElementAspect writes and reports their progress.
   * @internal Batch-mode prototype.
   */
  public async flushElementAspectWrites(): Promise<void> {
    const tracked = this.flushElementAspectWritesSync();
    if (tracked > 0) await this.trackProgress(tracked);
  }

  /** Drops queued ElementAspect writes.
   * @internal Batch-mode prototype.
   */
  public discardElementAspectWrites(): void {
    this._aspectWriteQueue.discard();
  }

  /** Insert the ElementAspect into the target iModel.
   * @note A subclass may override this method to customize insert behavior but should call `super.onInsertElementAspect`.
   */
  protected async onInsertElementAspect(
    aspectProps: ElementAspectProps
  ): Promise<Id64String> {
    // Also covers overrides that write another owner's aspects through this hook.
    this._elementAspectCleanup.beforeWrite(aspectProps.element.id);
    try {
      const id = timeAspectWrite("insert", 1, () =>
        this._editTxn.insertAspect(aspectProps)
      );
      this._elementAspectCleanup.afterWrite();
      Logger.logInfo(
        loggerCategory,
        `Inserted ${this.formatElementAspectForLogger(aspectProps)}`
      );
      await this.trackProgress();
      return id;
    } catch (error) {
      this.throwIfAspectClassNotFound([aspectProps], error);
      throw error;
    }
  }

  /** Update the ElementAspect within the target iModel.
   * @note A subclass may override this method to customize update behavior but should call `super.onUpdateElementAspect`.
   */
  protected async onUpdateElementAspect(
    aspectProps: ElementAspectProps
  ): Promise<void> {
    this._elementAspectCleanup.beforeWrite(aspectProps.element.id);
    timeAspectWrite("update", 1, () => this._editTxn.updateAspect(aspectProps));
    this._elementAspectCleanup.afterWrite();
    Logger.logInfo(
      loggerCategory,
      `Updated ${this.formatElementAspectForLogger(aspectProps)}`
    );
    await this.trackProgress();
  }

  /** Delete the specified ElementAspect from the target iModel.
   * @note A subclass may override this method to customize delete behavior but should call `super.onDeleteElementAspect`.
   */
  protected async onDeleteElementAspect(
    targetElementAspect: ElementAspect
  ): Promise<void> {
    this._elementAspectCleanup.beforeWrite(targetElementAspect.element.id);
    timeAspectWrite("delete", 1, () =>
      this._editTxn.deleteAspect(targetElementAspect.id)
    );
    this._elementAspectCleanup.afterWrite();
    Logger.logInfo(
      loggerCategory,
      `Deleted ${this.formatElementAspectForLogger(targetElementAspect)}`
    );
    await this.trackProgress();
  }

  /** Format an ElementAspect for the Logger. */
  private formatElementAspectForLogger(
    elementAspectProps: ElementAspectProps | AspectRowRef
  ): string {
    return `${elementAspectProps.classFullName} elementId=[${elementAspectProps.element.id}]`;
  }

  /** Import the specified RelationshipProps (each either as an insert or an update) into the target iModel.
   * Existing target relationships are looked up with one batched query per relationship class instead of one query per relationship.
   * Relationships are written one at a time, in input order, through [[onInsertRelationship]] and [[onUpdateRelationship]].
   * @param relationshipProps The relationships to import. The `id` of each relationship that already exists in the target is set to the existing relationship's id.
   * @returns The instance Id of each inserted or updated Relationship, in input order. [Id64.invalid]($bentley) for a relationship with an invalid source or target id, which is ignored.
   */
  public async importRelationships(
    relationshipProps: ReadonlyArray<RelationshipProps>
  ): Promise<Id64String[]> {
    const relationshipIds: Id64String[] = relationshipProps.map(
      () => Id64.invalid
    );
    const validIndices: number[] = [];
    const indicesByClass = new Map<string, number[]>();
    relationshipProps.forEach((props, index) => {
      if (this.hasValidRelationshipEndpoints(props)) {
        validIndices.push(index);
        const indices = indicesByClass.get(props.classFullName);
        if (indices) indices.push(index);
        else indicesByClass.set(props.classFullName, [index]);
      }
    });

    // check for existing relationships
    const existing: Array<Relationship | undefined> = [];
    for (const [classFullName, indices] of indicesByClass) {
      const found = await this.targetDb.relationships.queryInstances(
        classFullName,
        indices.map((index): SourceAndTarget => ({
          sourceId: relationshipProps[index].sourceId,
          targetId: relationshipProps[index].targetId,
        })),
        { usePrimaryConn: true }
      );
      indices.forEach((index, i) => (existing[index] = found[i]));
    }

    const writtenEndpoints = new Set<string>();
    for (const index of validIndices) {
      const props = relationshipProps[index];
      const endpointsKey = relationshipEndpointsKey(
        props.sourceId,
        props.targetId
      );
      // The batched lookup can't see a relationship that an earlier entry in this batch inserted with the same endpoints.
      const relationship = writtenEndpoints.has(endpointsKey)
        ? this.targetDb.relationships.tryGetInstance(props.classFullName, {
            sourceId: props.sourceId,
            targetId: props.targetId,
          })
        : existing[index];
      writtenEndpoints.add(endpointsKey);
      relationshipIds[index] = await this.importRelationshipProps(
        props,
        relationship
      );
    }
    return relationshipIds;
  }

  /** Returns whether a relationship has valid source and target ids, logging why it is ignored if not. */
  private hasValidRelationshipEndpoints(
    relationshipProps: RelationshipProps
  ): boolean {
    if (
      undefined === relationshipProps.sourceId ||
      !Id64.isValidId64(relationshipProps.sourceId)
    ) {
      Logger.logInfo(
        loggerCategory,
        `Ignoring ${relationshipProps.classFullName} instance because of invalid RelationshipProps.sourceId`
      );
      return false;
    }
    if (
      undefined === relationshipProps.targetId ||
      !Id64.isValidId64(relationshipProps.targetId)
    ) {
      Logger.logInfo(
        loggerCategory,
        `Ignoring ${relationshipProps.classFullName} instance because of invalid RelationshipProps.targetId`
      );
      return false;
    }
    return true;
  }

  /** Inserts a relationship, or updates the existing target relationship if it changed. */
  private async importRelationshipProps(
    relationshipProps: RelationshipProps,
    existingRelationship: Relationship | undefined
  ): Promise<Id64String> {
    if (undefined === existingRelationship)
      return this.onInsertRelationship(relationshipProps);
    relationshipProps.id = existingRelationship.id;
    if (hasEntityChanged(existingRelationship, relationshipProps)) {
      await this.onUpdateRelationship(relationshipProps);
    }
    return relationshipProps.id;
  }

  /** Create a new Relationship from the specified RelationshipProps and insert it into the target iModel.
   * @returns The instance Id of the newly inserted relationship.
   * @note A subclass may override this method to customize insert behavior but should call `super.onInsertRelationship`.
   */
  protected async onInsertRelationship(
    relationshipProps: RelationshipProps
  ): Promise<Id64String> {
    try {
      const targetRelInstanceId: Id64String =
        this._editTxn.insertRelationship(relationshipProps);
      Logger.logInfo(
        loggerCategory,
        `Inserted ${this.formatRelationshipForLogger(relationshipProps)}`
      );
      await this.trackProgress();
      return targetRelInstanceId;
    } catch (error) {
      if (!this.targetDb.containsClass(relationshipProps.classFullName)) {
        ITwinError.throwError({
          iTwinErrorId: {
            scope: IModelTransformerErrorScope,
            key: IModelTransformerError.TargetClassNotFound,
          },
          message: `Relationship class "${relationshipProps.classFullName}" not found in the target iModel. Was the latest version of the schema imported?`,
          cause: error,
        });
      }
      throw error;
    }
  }

  /** Update an existing Relationship in the target iModel from the specified RelationshipProps.
   * @note A subclass may override this method to customize update behavior but should call `super.onUpdateRelationship`.
   */
  protected async onUpdateRelationship(
    relationshipProps: RelationshipProps
  ): Promise<void> {
    if (!relationshipProps.id) {
      ITwinError.throwError({
        iTwinErrorId: {
          scope: IModelTransformerErrorScope,
          key: IModelTransformerError.RelationshipIdRequired,
        },
        message: "Relationship instance Id not provided",
      });
    }
    this._editTxn.updateRelationship(relationshipProps);
    Logger.logInfo(
      loggerCategory,
      `Updated ${this.formatRelationshipForLogger(relationshipProps)}`
    );
    await this.trackProgress();
  }

  /** Delete the specified Relationships from the target iModel with one native operation per relationship class.
   * @note A subclass may override this method to customize delete behavior but should call `super.onDeleteRelationships`, which does the deletion.
   */
  protected async onDeleteRelationships(
    relationshipProps: ReadonlyArray<RelationshipPropsForDelete>
  ): Promise<void> {
    // Only passing in what the native delete actually uses, full relationshipProps is not necessary.
    this._editTxn.deleteRelationships(
      relationshipProps.map(
        ({ id, classFullName }) => ({ id, classFullName }) as RelationshipProps
      )
    );
    for (const { id, classFullName } of relationshipProps)
      Logger.logTrace(
        loggerCategory,
        `Deleted relationship ${classFullName} id=${id}`
      );
    Logger.logInfo(
      loggerCategory,
      `Deleted ${relationshipProps.length} relationships`
    );
    await this.trackProgress(relationshipProps.length);
  }

  /** Delete the specified Relationships from the target iModel.
   * Each relationship is deleted at most once, even if it is listed more than once. Relationships that don't exist are skipped.
   */
  public async deleteRelationships(
    relationshipProps: ReadonlyArray<RelationshipPropsForDelete>
  ): Promise<void> {
    const uniqueProps = new Map<Id64String, RelationshipPropsForDelete>();
    for (const props of relationshipProps)
      if (!uniqueProps.has(props.id)) uniqueProps.set(props.id, props);
    if (uniqueProps.size === 0) return;
    await this.flushElementAspectWrites();
    await this.onDeleteRelationships([...uniqueProps.values()]);
  }

  /** Format a Relationship for the Logger. */
  private formatRelationshipForLogger(relProps: RelationshipProps): string {
    return `${relProps.classFullName} sourceId=[${relProps.sourceId}] targetId=[${relProps.targetId}]`;
  }

  /** Tracks incremental progress */
  private async trackProgress(increment = 1): Promise<void> {
    const previousProgressCounter = this._progressCounter;
    this._progressCounter += increment;
    const progressCallbacks =
      Math.floor(this._progressCounter / this.progressInterval) -
      Math.floor(previousProgressCounter / this.progressInterval);
    for (let i = 0; i < progressCallbacks; ++i) await this.onProgress();
  }

  /** This method is called when IModelImporter has made incremental progress based on the [[progressInterval]] setting.
   * @note A subclass may override this method to report custom progress but should call `super.onProgress`.
   */
  protected async onProgress(): Promise<void> {}

  /** Optionally compute the projectExtents for the target iModel depending on the options for this IModelImporter.
   * @note This method is automatically called from [IModelTransformer.process]($transformer).
   * @see [IModelDb.computeProjectExtents]($backend), [[autoExtendProjectExtents]]
   */
  public computeProjectExtents(): void {
    const computedProjectExtents = this.targetDb.computeProjectExtents({
      reportExtentsWithOutliers: true,
      reportOutliers: true,
    });
    Logger.logInfo(
      loggerCategory,
      `Current projectExtents=${JSON.stringify(this.targetDb.projectExtents)}`
    );
    Logger.logInfo(
      loggerCategory,
      `Computed projectExtents without outliers=${JSON.stringify(
        computedProjectExtents.extents
      )}`
    );
    Logger.logInfo(
      loggerCategory,
      `Computed projectExtents with outliers=${JSON.stringify(
        computedProjectExtents.extentsWithOutliers
      )}`
    );
    if (this.options.autoExtendProjectExtents) {
      const excludeOutliers: boolean =
        typeof this.options.autoExtendProjectExtents === "object"
          ? this.options.autoExtendProjectExtents.excludeOutliers
          : false;
      // If excludeOutliers is true, use the extents without outliers.
      // Otherwise prefer extentsWithOutliers, but fall back to extents if it's undefined or a null range.
      const extentsWithOutliers = computedProjectExtents.extentsWithOutliers;
      const useExtentsWithOutliers =
        !excludeOutliers && extentsWithOutliers && !extentsWithOutliers.isNull;
      const newProjectExtents = useExtentsWithOutliers
        ? extentsWithOutliers
        : computedProjectExtents.extents;
      if (!newProjectExtents.isAlmostEqual(this.targetDb.projectExtents)) {
        this._editTxn.updateProjectExtents(newProjectExtents);
        Logger.logInfo(
          loggerCategory,
          `Updated projectExtents=${JSON.stringify(
            this.targetDb.projectExtents
          )}`
        );
      }
      if (
        !excludeOutliers &&
        computedProjectExtents.outliers &&
        computedProjectExtents.outliers.length > 0
      ) {
        Logger.logInfo(
          loggerCategory,
          `${computedProjectExtents.outliers.length} outliers detected within projectExtents`
        );
      }
    } else {
      if (
        !this.targetDb.projectExtents.containsRange(
          computedProjectExtents.extents
        )
      ) {
        Logger.logWarning(
          loggerCategory,
          "Current project extents may be too small"
        );
      }
      if (
        computedProjectExtents.outliers &&
        computedProjectExtents.outliers.length > 0
      ) {
        Logger.logInfo(
          loggerCategory,
          `${computedProjectExtents.outliers.length} outliers detected within projectExtents`
        );
      }
    }
  }

  /** Examine the geometry streams of every [GeometricElement3d]($backend) in the target iModel and apply the specified optimizations.
   * @note This method is automatically called from [[IModelTransformer.process]] if
   * [[IModelTransformOptions.optimizeGeometry]] is defined.
   */
  public optimizeGeometry(options: OptimizeGeometryOptions): void {
    if (options.inlineUniqueGeometryParts) {
      const result = this.targetDb.inlineGeometryParts();
      Logger.logInfo(
        loggerCategory,
        `Inlined ${result.numRefsInlined} references to ${result.numCandidateParts} geometry parts and deleted ${result.numPartsDeleted} parts.`
      );
    }
  }

  private resolveDuplicateCodeValues(): void {
    for (const [elementId, codeValue] of this._duplicateCodeValueMap) {
      const element = this.targetDb.elements.getElement(elementId);
      element.code.value = codeValue;
      this._editTxn.updateElement(element.toJSON());
    }
    this._duplicateCodeValueMap.clear();
  }

  /**
   * Needs to be called to perform necessary cleanup operations.
   * By not calling `finalize` there is a risk that data imported into targetDb will not be as expected.
   *
   * @note [[IModelTransformer.process]] invokes this method automatically. Call it explicitly after
   * composing the transformer's lower-level subset processing methods.
   */
  public finalize(): void {
    this.flushElementAspectWritesSync();
    this.resolveDuplicateCodeValues();
  }
}

/** Returns true if a change within an Entity is detected.
 * @param entity The current persistent Entity.
 * @param entityProps The new EntityProps to compare against
 * @note This method should only be called if changeset information is not available.
 * @internal
 */
export function hasEntityChanged(
  entity: Entity,
  entityProps: EntityProps,
  namesToIgnore?: Set<string>
): boolean {
  let changed: boolean = false;
  const entityClass = entity.iModel.schemaContext.getSchemaItemSync(
    entity.schemaItemKey
  );
  assert(
    EntityClass.isEntityClass(entityClass) ||
      RelationshipClass.isRelationshipClass(entityClass),
    `Cannot get metadata for ${entity.classFullName}.`
  );
  for (const property of entityClass.getPropertiesSync()) {
    const propertyName = property.name;
    if (!changed) {
      if (namesToIgnore && namesToIgnore.has(propertyName)) {
        // skip
      } else if (PropertyType.Binary === property.propertyType) {
        changed = hasBinaryValueChanged(
          entity.asAny[ECJsNames.toJsName(propertyName)],
          (entityProps as any)[ECJsNames.toJsName(propertyName)]
        );
      } else if (property.isNavigation()) {
        changed = hasNavigationValueChanged(
          entity.asAny[ECJsNames.toJsName(propertyName)],
          (entityProps as any)[ECJsNames.toJsName(propertyName)]
        );
      } else {
        changed = hasValueChanged(
          entity.asAny[ECJsNames.toJsName(propertyName)],
          (entityProps as any)[ECJsNames.toJsName(propertyName)]
        );
      }
    }
  }
  return changed;
}

/** Returns true if the specified binary values are different. */
function hasBinaryValueChanged(
  binaryProperty1: any,
  binaryProperty2: any
): boolean {
  const jsonString1 = JSON.stringify(
    binaryProperty1,
    Base64EncodedString.replacer
  );
  const jsonString2 = JSON.stringify(
    binaryProperty2,
    Base64EncodedString.replacer
  );
  return jsonString1 !== jsonString2;
}

/** Returns true if the specified navigation property values are different. */
function hasNavigationValueChanged(
  navigationProperty1: any,
  navigationProperty2: any
): boolean {
  const relatedElement1 = RelatedElement.fromJSON(navigationProperty1);
  const relatedElement2 = RelatedElement.fromJSON(navigationProperty2);
  const jsonString1 = JSON.stringify(relatedElement1);
  const jsonString2 = JSON.stringify(relatedElement2);
  return jsonString1 !== jsonString2;
}

/** Returns true if the specified navigation property values are different. */
function hasValueChanged(property1: any, property2: any): boolean {
  return JSON.stringify(property1) !== JSON.stringify(property2);
}

/** check if element props are a subcategory */
function isSubCategory(props: ElementProps): props is SubCategoryProps {
  return props.classFullName === SubCategory.classFullName;
}

/** check if element props are a subcategory without loading the element */
function isDefaultSubCategory(props: SubCategoryProps): boolean {
  if (props.id === undefined) return false;

  if (!Id64.isId64(props.id))
    ITwinError.throwError({
      iTwinErrorId: {
        scope: IModelTransformerErrorScope,
        key: IModelTransformerError.InvalidSubCategory,
      },
      message: "subcategory had invalid id",
    });
  if (props.parent?.id === undefined)
    ITwinError.throwError({
      iTwinErrorId: {
        scope: IModelTransformerErrorScope,
        key: IModelTransformerError.InvalidSubCategory,
      },
      message: `subcategory with id ${props.id} had no parent`,
    });
  return props.id === IModelDb.getDefaultSubCategoryId(props.parent.id);
}
