/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/

import {
  EditTxn,
  ElementAspect,
  ElementMultiAspect,
  ElementUniqueAspect,
  IModelDb,
} from "@itwin/core-backend";
import { Id64String, IModelStatus } from "@itwin/core-bentley";
import {
  ExternalSourceAspectProps,
  IModelError,
  QueryBinder,
} from "@itwin/core-common";
import type { AspectRowRef } from "./BulkAspectWrites.js";

/** Deletes replaceable ElementAspects of target owners that an owner batch did not reuse, while preserving excluded classes and aspects the caller protects, such as transformer provenance.
 *
 * Usage per owner batch: [[collect]] the aspects the owners have before import, let the importer [[retain]] each aspect it reuses or deletes itself, then [[deleteUnretained]] to delete the rest, or [[discard]] the batch if its export failed.
 * While a batch is active, [[getAspects]] answers target aspect reads for its owners from the aspects loaded by [[collect]], so the importer doesn't query each owner separately.
 * The importer brackets its own aspect writes with [[beforeWrite]] and [[afterWrite]]. If anything else writes to the target during the batch, including direct `EditTxn` calls, the loaded aspects are dropped and reads go to the target for the rest of the batch.
 * @internal
 */
export class ElementAspectCleanup {
  /** IDs of the batch owners' replaceable target aspects that the importer has not yet reused or deleted. [[collect]] fills it, [[retain]] removes from it, and [[deleteUnretained]] deletes what is left. */
  private _candidateIds = new Set<Id64String>();
  /** Every target aspect of each batch owner that has not been written since [[collect]], keyed by owner. */
  private _aspectsByOwner = new Map<Id64String, ElementAspect[]>();
  /** The target connection's change count after [[collect]] or the importer's last write; undefined when no aspects are loaded. */
  private _expectedChangeCount?: number;
  /** Whether a batch was collected and not yet deleted or discarded. */
  private _isActive = false;

  public constructor(
    private readonly _targetDb: IModelDb,
    private readonly _editTxn: EditTxn,
    private readonly _deleteAspect: (aspect: ElementAspect) => Promise<void>,
    /** When it returns a callback, [[deleteUnretained]] deletes all remaining candidates with that one call instead of one at a time through `_deleteAspect`. */
    private readonly _bulkDeleteAspects?: () =>
      ((aspects: readonly AspectRowRef[]) => Promise<void>) | undefined
  ) {}

  /** Records the replaceable unique and multi-aspects owned by the supplied target elements as deletion candidates.
   * Aspects of excluded classes, and aspects for which `isProtected` returns true, are never candidates.
   * @throws Error if the previous batch has not been completed with [[deleteUnretained]] or [[discard]]. Replacing it would silently skip its deletions.
   */
  public async collect(
    targetElementIds: ReadonlySet<Id64String>,
    excludedElementAspectClassFullNames: ReadonlySet<string>,
    isProtected: (aspect: ElementAspect) => boolean = () => false
  ): Promise<void> {
    if (this._isActive) {
      throw new Error(
        "An ElementAspect cleanup batch is already active. Call deleteUnretained or discard before collecting another batch."
      );
    }
    if (targetElementIds.size === 0) {
      this._isActive = true;
      return;
    }

    // Build the batch locally so a failed query leaves no partial batch behind.

    const candidateIds = new Set<Id64String>();
    const aspectsByOwner = new Map<Id64String, ElementAspect[]>();

    const targetExcludedElementAspectClassFullNames = [
      ...excludedElementAspectClassFullNames,
    ].filter((classFullName) => this._targetDb.containsClass(classFullName));
    for (const aspectClassFullName of [
      ElementUniqueAspect.classFullName,
      ElementMultiAspect.classFullName,
    ]) {
      const { ecsql, params } = replaceableAspectQuery(
        aspectClassFullName,
        targetElementIds,
        targetExcludedElementAspectClassFullNames
      );
      for await (const row of this._targetDb.createQueryReader(ecsql, params, {
        usePrimaryConn: true,
      })) {
        candidateIds.add(row.id);
      }
    }

    // Load every aspect, including excluded classes and protected aspects, so
    // reads answer exactly what getAspects would for these owners.
    for (const elementId of targetElementIds) aspectsByOwner.set(elementId, []);
    for await (const aspect of this._targetDb.elements.queryAspects({
      elementIds: [...targetElementIds],
      groupByOwner: true,
      usePrimaryConn: true,
    })) {
      aspectsByOwner.get(aspect.element.id)?.push(aspect);
      if (isProtected(aspect)) candidateIds.delete(aspect.id);
    }

    this._candidateIds = candidateIds;
    this._aspectsByOwner = aspectsByOwner;
    this._expectedChangeCount = this.targetChangeCount();
    this._isActive = true;
  }

  /** Returns the owner's target aspects of exactly `classFullName`, or all of them when it is omitted, in ECInstanceId order, from the aspects loaded by [[collect]].
   * Returns undefined when the owner is not in the active batch or has been written since [[collect]]; the caller must then read the target.
   */
  public getAspects(
    elementId: Id64String,
    classFullName?: string
  ): ElementAspect[] | undefined {
    this.dropLoadedAspectsIfChangedElsewhere();
    const aspects = this._aspectsByOwner.get(elementId);
    if (classFullName === undefined) return aspects;
    return aspects?.filter((aspect) => isSameClass(aspect, classFullName));
  }

  /** Call right before the importer writes an aspect of `elementId`. Later reads for that owner go to the target. */
  public beforeWrite(elementId: Id64String): void {
    this.dropLoadedAspectsIfChangedElsewhere();
    this._aspectsByOwner.delete(elementId);
  }

  /** Call right after the importer's write so that it isn't mistaken for a write made elsewhere. */
  public afterWrite(): void {
    if (this._expectedChangeCount !== undefined)
      this._expectedChangeCount = this.targetChangeCount();
  }

  /** Discards the batch without deleting anything. */
  public discard(): void {
    this._candidateIds = new Set<Id64String>();
    this._aspectsByOwner = new Map<Id64String, ElementAspect[]>();
    this._expectedChangeCount = undefined;
    this._isActive = false;
  }

  /** Drops all loaded aspects if the target changed since [[collect]] or the importer's last write, which means code other than the importer wrote to it. */
  private dropLoadedAspectsIfChangedElsewhere(): void {
    if (
      this._expectedChangeCount === undefined ||
      this.targetChangeCount() === this._expectedChangeCount
    )
      return;
    this._aspectsByOwner = new Map<Id64String, ElementAspect[]>();
    this._expectedChangeCount = undefined;
  }

  /** SQLite's count of rows inserted, updated, or deleted on the target connection since it opened. Reads don't change it. */
  private targetChangeCount(): number {
    return this._targetDb.withPreparedSqliteStatement(
      "SELECT total_changes()",
      (statement) => {
        statement.step();
        return statement.getValue(0).getInteger();
      }
    );
  }

  /** Whether [[deleteUnretained]] would delete the aspect: it was recorded by [[collect]] and not yet retained. */
  public isCandidate(aspectId: Id64String): boolean {
    return this._candidateIds.has(aspectId);
  }

  /** Removes an aspect from the deletion candidates because the importer reused or already deleted it. */
  public retain(aspectId: Id64String): void {
    this._candidateIds.delete(aspectId);
  }

  /** Deletes the remaining candidates through the configured callback and clears them.
   * Requires the target `EditTxn` to be active when there is anything to delete.
   */
  public async deleteUnretained(): Promise<void> {
    const candidateIds = this._candidateIds;
    this.discard();
    if (candidateIds.size === 0) return;

    if (!this._editTxn.isActive) {
      throw new Error(
        "The target EditTxn must be active when deleting ElementAspects."
      );
    }
    const bulkDelete = this._bulkDeleteAspects?.();
    if (bulkDelete !== undefined) {
      // Bulk deletion rejects missing IDs, so delete only candidates that still exist.
      const aspects = await this.queryExistingAspects(candidateIds);
      if (aspects.length > 0) await bulkDelete(aspects);
      return;
    }
    for (const aspectId of candidateIds) {
      // Before iTwin.js 5.16, deleting a unique aspect also deletes unique
      // aspects of derived classes on the same element, so a candidate may
      // already be gone.
      const aspect = tryGetAspect(this._targetDb, aspectId);
      if (aspect !== undefined) await this._deleteAspect(aspect);
    }
  }

  /** Returns the rows of the aspects in `aspectIds` that exist in the target, reading the whole result before returning. */
  private async queryExistingAspects(
    aspectIds: ReadonlySet<Id64String>
  ): Promise<AspectRowRef[]> {
    const aspects: AspectRowRef[] = [];
    const params = new QueryBinder().bindIdSet("aspectIds", aspectIds);
    for (const aspectClassFullName of [
      ElementUniqueAspect.classFullName,
      ElementMultiAspect.classFullName,
    ]) {
      const ecsql = `SELECT aspect.ECInstanceId, aspect.Element.Id, ec_classname(aspect.ECClassId)
        FROM ${aspectClassFullName} aspect
        INNER JOIN IdSet(:aspectIds) ids ON ids.id = aspect.ECInstanceId`;
      for await (const row of this._targetDb.createQueryReader(ecsql, params, {
        usePrimaryConn: true,
      })) {
        aspects.push({
          id: row[0],
          element: { id: row[1] },
          classFullName: row[2],
        });
      }
    }
    return aspects;
  }
}

/** Builds the query for aspects of `aspectClassFullName` owned by `elementIds`, skipping excluded classes. */
function replaceableAspectQuery(
  aspectClassFullName: string,
  elementIds: ReadonlySet<Id64String>,
  excludedClassFullNames: readonly string[]
): { ecsql: string; params: QueryBinder } {
  const params = new QueryBinder().bindIdSet("elementIds", elementIds);
  const whereClause =
    excludedClassFullNames.length > 0
      ? `WHERE aspect.ECClassId IS NOT (${excludedClassFullNames.join(", ")})`
      : "";
  const ecsql = `SELECT aspect.ECInstanceId as id
    FROM ${aspectClassFullName} aspect
    INNER JOIN IdSet(:elementIds) ids ON ids.id = aspect.Element.Id
    ${whereClause}`;
  return { ecsql, params };
}

/** Whether an aspect is exactly of class `classFullName`, which may use either `:` or `.` as the separator.
 * @internal
 */
export function isSameClass(
  aspect: { readonly classFullName: string },
  classFullName: string
): boolean {
  return (
    aspect.classFullName.toLowerCase() ===
    classFullName.replace(".", ":").toLowerCase()
  );
}

/** The natural key of an ExternalSourceAspect on its owner: its kind, scope, and identifier. Distinct triples always produce distinct keys.
 * @internal
 */
export function externalSourceAspectKey(
  aspect: Pick<ExternalSourceAspectProps, "kind" | "scope" | "identifier">
): string {
  return JSON.stringify([aspect.kind, aspect.scope?.id, aspect.identifier]);
}

/** Returns the aspect, or undefined if it no longer exists.
 * @internal
 */
export function tryGetAspect(
  db: IModelDb,
  aspectId: Id64String
): ElementAspect | undefined {
  try {
    return db.elements.getAspect(aspectId);
  } catch (error) {
    if (
      error instanceof IModelError &&
      error.errorNumber === IModelStatus.NotFound
    )
      return undefined;
    throw error;
  }
}
