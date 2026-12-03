/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/
/** @packageDocumentation
 * @module iModels
 */

import {
  BriefcaseManager,
  ChangeInstance,
  ChangesetReader,
  ChangeUnifier,
  ExternalSourceAspect,
  IModelDb,
  PropertyFilter,
} from "@itwin/core-backend";
import { Id64String, ITwinError } from "@itwin/core-bentley";
import { ChangesetFileProps } from "@itwin/core-common";
import type { ChangedInstanceIds } from "./IModelExporter.js";
import {
  IModelTransformerError,
  IModelTransformerErrorScope,
} from "./IModelTransformerError.js";
import { SourceClassKinds } from "./SourceClassKinds.js";

/**
 * Identity shared by all deletion records.
 * @beta
 */
export interface DeletionRecordBase {
  /** ID of the deleted source instance. */
  ecInstanceId: Id64String;
  /** EC class ID of the deleted source instance. */
  ecClassId: Id64String;
}

/**
 * A deleted source element.
 * @beta
 */
export interface ElementDeletionRecord extends DeletionRecordBase {
  /** Federation GUID used to find the corresponding target element. Undefined when the element had none. */
  federationGuid?: string;
}

/**
 * A deleted source model.
 * @beta
 */
export type ModelDeletionRecord = DeletionRecordBase;

/**
 * A deleted source relationship derived from `BisCore:ElementRefersToElements`, excluding `BisCore:ElementDrivesElement`.
 * @beta
 */
export interface RelationshipDeletionRecord extends DeletionRecordBase {
  /** Source endpoint of the deleted relationship. */
  sourceECInstanceId: Id64String;
  /** Target endpoint of the deleted relationship. */
  targetECInstanceId: Id64String;
}

/**
 * A deleted source ExternalSourceAspect, used to find the target of an element deleted in the same batch.
 * Only aspects of kind `Element` with a scope and identifier are recorded, because only those identify a target element.
 * @beta
 */
export interface ExternalSourceAspectDeletionRecord extends DeletionRecordBase {
  /** Element that owned the deleted aspect. */
  elementId: Id64String;
  /** Scope of the deleted aspect. */
  scopeId: Id64String;
  /** Kind of the deleted aspect. */
  kind: string;
  /** Identifier of the deleted aspect. */
  identifier: string;
}

/**
 * Deleted source instances from one batch of changes.
 * @note Batches are processed in order. An `Element`-kind ExternalSourceAspect deletion is used to identify element deletions in the same batch. An empty array means nothing of that kind was deleted.
 * @beta
 */
export interface DeletionBatch {
  /** Deleted elements. Includes an element whose ID a new element of another class reused in the same changeset, which
   * the changeset records as an update of that ID. */
  elements: ElementDeletionRecord[];
  /** Deleted models. */
  models: ModelDeletionRecord[];
  /** Deleted relationships derived from `BisCore:ElementRefersToElements`, excluding `BisCore:ElementDrivesElement`. */
  relationships: RelationshipDeletionRecord[];
  /** Deleted `Element`-kind ExternalSourceAspects with a scope and identifier. Aspects of other kinds can be omitted. */
  externalSourceAspects: ExternalSourceAspectDeletionRecord[];
}

/**
 * Changes read for [[IModelTransformer.collectChanges]].
 * @note The result must describe every change in the given ranges, as the default implementation does. Changes missing from
 * `changedInstanceIds`, including CodeSpec changes, aren't exported. Every relationship in
 * `changedInstanceIds.relationship.deleteIds` needs a matching deletion record, or its deletion is skipped with a warning.
 * An element or model deletion whose target can't be found through its record or the transformation's provenance is ignored.
 * @beta
 */
export interface CollectedChanges {
  /** Changed instance IDs, including the owning elements of changed aspects. */
  changedInstanceIds: ChangedInstanceIds;
  /** Deletion batches of any granularity: one per changeset, one per range, or one for all ranges. */
  deletionBatches: DeletionBatch[];
}

/**
 * The identifiers of a deleted instance that deletion records are built from, as read from a changeset with
 * `PropertyFilter.InstanceKeyAndIdentifiers`.
 * @internal
 */
export interface DeletedInstance {
  ecInstanceId: Id64String;
  ecClassId: Id64String;
  federationGuid?: string;
  sourceECInstanceId?: Id64String;
  targetECInstanceId?: Id64String;
  /** Owner of a deleted aspect. */
  elementId?: Id64String;
  scopeId?: Id64String;
  kind?: string;
  identifier?: string;
}

interface ScanOptions {
  /** Receives the changes. When undefined, changes are read only for their deletion records. */
  changedInstanceIds?: ChangedInstanceIds;
  /** Whether to collect deletion records. Defaults to true. */
  collectDeletionRecords?: boolean;
}

/**
 * Adds a deleted instance to the deletion batch for its class.
 * @note Throws `IModelStatus.NotFound` when the instance's class is missing from the current schemas, because such a
 * deletion can't be classified.
 * @internal
 */
export function addDeletionRecord(
  batch: DeletionBatch,
  deleted: DeletedInstance,
  classKinds: SourceClassKinds,
  iModel: IModelDb
): void {
  const { ecInstanceId, ecClassId } = deleted;
  switch (classKinds.kindOf(ecClassId)) {
    case "element":
      batch.elements.push({
        ecInstanceId,
        ecClassId,
        federationGuid: deleted.federationGuid,
      });
      return;
    case "model":
      batch.models.push({ ecInstanceId, ecClassId });
      return;
    case "relationship": {
      const { sourceECInstanceId, targetECInstanceId } = deleted;
      if (sourceECInstanceId === undefined || targetECInstanceId === undefined)
        ITwinError.throwError({
          iTwinErrorId: {
            scope: IModelTransformerErrorScope,
            key: IModelTransformerError.ChangedInstanceMetadataMissing,
          },
          message: `Relationship deletion ${ecInstanceId} is missing an endpoint.`,
        });
      batch.relationships.push({
        ecInstanceId,
        ecClassId,
        sourceECInstanceId,
        targetECInstanceId,
      });
      return;
    }
    case "externalSourceAspect": {
      const { elementId, scopeId, kind, identifier } = deleted;
      // Only an Element-kind aspect with these set can identify a target element.
      if (
        elementId !== undefined &&
        scopeId !== undefined &&
        kind === ExternalSourceAspect.Kind.Element &&
        identifier !== undefined
      )
        batch.externalSourceAspects.push({
          ecInstanceId,
          ecClassId,
          elementId,
          scopeId,
          kind,
          identifier,
        });
      return;
    }
    case "aspect":
    case "codeSpec":
    case "skippedRelationship":
      return;
    case undefined:
      // Throws NotFound for a class missing from the current schemas. Other unhandled classes need no records.
      iModel.getClassNameFromId(ecClassId);
      return;
  }
}

/**
 * Reads each changeset once, unifies table changes into EC instance changes in native code with bounded memory,
 * writes all operations to [[ChangedInstanceIds]], and records the deleted instances needed to process deletions.
 * @internal
 */
export class ChangesetScanner {
  /**
   * Downloads the changesets in each range of an iModel.
   * @param iModel the iModel to download changesets for.
   * @param ranges inclusive ranges of changeset indices.
   * @returns one group of changeset files per range, in the order of `ranges`.
   */
  public static async download(
    iModel: IModelDb,
    ranges: readonly (readonly [number, number])[]
  ): Promise<ChangesetFileProps[][]> {
    const iModelId = iModel.iModelId;
    return Promise.all(
      ranges.map(async ([first, end]) =>
        BriefcaseManager.downloadChangesets({
          iModelId,
          range: { first, end },
          targetDir: BriefcaseManager.getChangeSetsPath(iModelId),
        })
      )
    );
  }

  /**
   * Scans each group of changeset files in order with one reader and unifier per file.
   * @param iModel Database used to resolve EC classes.
   * @param csFileGroups Ordered groups of changeset files. Each group produces one deletion batch.
   * @param options Where to write the changes, and whether to collect deletion records.
   * @returns One deletion batch per group, empty when deletion records aren't collected.
   */
  public static async scan(
    iModel: IModelDb,
    csFileGroups: ChangesetFileProps[][],
    { changedInstanceIds, collectDeletionRecords = true }: ScanOptions
  ): Promise<DeletionBatch[]> {
    const classKinds = collectDeletionRecords
      ? await SourceClassKinds.query(iModel)
      : undefined;
    const batches = csFileGroups.map((): DeletionBatch => ({
      elements: [],
      models: [],
      relationships: [],
      externalSourceAspects: [],
    }));
    const readChanges = function* (): Generator<ChangeInstance> {
      for (const [index, csFiles] of csFileGroups.entries()) {
        for (const csFile of csFiles) {
          // Old class IDs of elements whose ID a new element of another class reused in this changeset.
          const reusedElementOldClassIds = new Map<Id64String, Id64String>();
          let previousUpdate: ChangeInstance | undefined;
          for (const change of ChangesetScanner.readFile(iModel, csFile)) {
            if (classKinds !== undefined && change.$meta.op === "Deleted")
              addDeletionRecord(
                batches[index],
                {
                  ecInstanceId: change.ECInstanceId,
                  ecClassId: change.ECClassId,
                  federationGuid: change.FederationGuid,
                  sourceECInstanceId: change.SourceECInstanceId,
                  targetECInstanceId: change.TargetECInstanceId,
                  elementId: change.Element?.Id,
                  scopeId: change.Scope?.Id,
                  kind: change.Kind,
                  identifier: change.Identifier,
                },
                classKinds,
                iModel
              );
            else if (
              classKinds !== undefined &&
              change.$meta.op === "Updated"
            ) {
              // A changeset records deleting an element and inserting another with the same ID as an update. An element's
              // class can't otherwise change, so an update whose old and new snapshots differ in class is such a reuse.
              // The unifier yields both snapshots of an update one after the other.
              const previous = previousUpdate;
              if (
                previous !== undefined &&
                previous.ECInstanceId === change.ECInstanceId &&
                previous.$meta.stage !== change.$meta.stage &&
                previous.ECClassId !== change.ECClassId
              ) {
                const oldClassId =
                  change.$meta.stage === "Old"
                    ? change.ECClassId
                    : previous.ECClassId;
                if (classKinds.kindOf(oldClassId) === "element")
                  reusedElementOldClassIds.set(change.ECInstanceId, oldClassId);
              }
              previousUpdate = change;
            }
            yield change;
          }
          if (reusedElementOldClassIds.size === 0) continue;
          const oldFederationGuids = ChangesetScanner.readOldFederationGuids(
            iModel,
            csFile,
            new Set(reusedElementOldClassIds.keys())
          );
          for (const [ecInstanceId, ecClassId] of reusedElementOldClassIds)
            batches[index].elements.push({
              ecInstanceId,
              ecClassId,
              federationGuid: oldFederationGuids.get(ecInstanceId),
            });
        }
      }
    };
    if (changedInstanceIds !== undefined)
      await changedInstanceIds.addChanges(readChanges());
    // Without an aggregate, the changes are read only to record their deletions.
    else for (const _change of readChanges());
    return batches;
  }

  private static *readFile(
    iModel: IModelDb,
    csFile: ChangesetFileProps
  ): Generator<ChangeInstance> {
    // `using` disposes the unifier and then the reader independently whenever this iteration exits.
    using csReader = ChangesetReader.openFile({
      fileName: csFile.pathname,
      db: iModel,
      propFilter: PropertyFilter.InstanceKeyAndIdentifiers,
    });
    // Merges natively; past the default memory budget, merged instances spill to temporary files.
    using changeUnifier = ChangeUnifier.fromReader(csReader);
    for (const change of changeUnifier.instances()) {
      if (change.ECClassId === undefined)
        ITwinError.throwError({
          iTwinErrorId: {
            scope: IModelTransformerErrorScope,
            key: IModelTransformerError.ChangedInstanceMetadataMissing,
          },
          message: `ECClassId was not found for id: ${change.ECInstanceId}! Table is : ${change.$meta.tables}`,
        });
      yield change;
    }
  }

  /**
   * Reads the federation GUIDs that elements had before an update in a changeset. Only called when the changeset reuses
   * element IDs, because `PropertyFilter.InstanceKeyAndIdentifiers` doesn't return the federation GUIDs of updates.
   * An update only records the columns it changes, so an element whose federation GUID the update didn't change gets
   * the GUID it has in the iModel.
   * @returns the old federation GUID of each requested element that had one.
   */
  private static readOldFederationGuids(
    iModel: IModelDb,
    csFile: ChangesetFileProps,
    elementIds: ReadonlySet<Id64String>
  ): Map<Id64String, string> {
    using csReader = ChangesetReader.openFile({
      fileName: csFile.pathname,
      db: iModel,
      propFilter: PropertyFilter.BisCoreElement,
    });
    csReader.setTableNameFilters(new Set(["bis_Element"]));
    csReader.setOpCodeFilters(new Set(["Updated"]));
    using changeUnifier = ChangeUnifier.fromReader(csReader, {
      propNames: ["FederationGuid"],
    });
    const result = new Map<Id64String, string>();
    const changedIds = new Set<Id64String>();
    for (const change of changeUnifier.instances()) {
      if (!change.FederationGuid || !elementIds.has(change.ECInstanceId))
        continue;
      changedIds.add(change.ECInstanceId);
      if (change.$meta.stage === "Old")
        result.set(change.ECInstanceId, change.FederationGuid);
    }
    for (const elementId of elementIds) {
      if (changedIds.has(elementId)) continue;
      const federationGuid = iModel.withPreparedSqliteStatement(
        "SELECT FederationGuid FROM bis_Element WHERE Id=?",
        (stmt) => {
          stmt.bindId(1, elementId);
          return stmt.nextRow() && !stmt.isValueNull(0)
            ? stmt.getValueGuid(0)
            : undefined;
        }
      );
      if (federationGuid !== undefined) result.set(elementId, federationGuid);
    }
    return result;
  }
}
