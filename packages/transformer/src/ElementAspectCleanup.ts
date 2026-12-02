/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/

import {
  EditTxn,
  ElementAspect,
  ElementMultiAspect,
  ElementUniqueAspect,
  ExternalSourceAspect,
  IModelDb,
} from "@itwin/core-backend";
import { Id64String } from "@itwin/core-bentley";
import { QueryBinder } from "@itwin/core-common";
import type { AspectRowRef } from "./BulkAspectWrites.js";

/** Deletes replaceable ElementAspects for target owners while preserving excluded classes and transformer provenance aspects.
 * @internal
 */
export class ElementAspectCleanup {
  public constructor(
    private readonly _targetDb: IModelDb,
    private readonly _editTxn: EditTxn,
    private readonly _deleteAspect: (aspect: ElementAspect) => Promise<void>,
    /** When it returns a callback, each page is deleted with that one call instead of loading and deleting aspects one at a time. */
    private readonly _bulkDeleteAspects?: () =>
      ((aspects: readonly AspectRowRef[]) => Promise<void>) | undefined
  ) {}

  /** Deletes replaceable unique and multi-aspects owned by the supplied target elements.
   * Excluded classes and transformer provenance aspects for `provenanceScopeId` are preserved. Each deletion is performed through the configured callback and requires the target `EditTxn` to be active.
   */
  public async delete(
    targetElementIds: ReadonlySet<Id64String>,
    excludedElementAspectClassFullNames: ReadonlySet<string>,
    provenanceScopeId?: Id64String,
    pageSize = IModelDb.maxLimit - 1
  ): Promise<void> {
    if (!this._editTxn.isActive) {
      throw new Error(
        "The target EditTxn must be active when deleting ElementAspects."
      );
    }
    if (pageSize <= 0 || !Number.isSafeInteger(pageSize)) {
      throw new Error(
        "ElementAspect deletion pageSize must be a positive integer."
      );
    }
    if (targetElementIds.size === 0) return;

    const targetExcludedElementAspectClassFullNames = [
      ...excludedElementAspectClassFullNames,
    ].filter((classFullName) => this._targetDb.containsClass(classFullName));
    const bulkDelete = this._bulkDeleteAspects?.();
    for (const aspectClassFullName of [
      ElementUniqueAspect.classFullName,
      ElementMultiAspect.classFullName,
    ]) {
      const { ecsql, params } = replaceableAspectQuery(
        aspectClassFullName,
        targetElementIds,
        targetExcludedElementAspectClassFullNames,
        provenanceScopeId,
        pageSize
      );
      while (true) {
        // Drain the full page before deleting: mutating a table while a reader is still
        // scanning it is unsafe.
        const candidates: AspectRowRef[] = [];
        for await (const row of this._targetDb.createQueryReader(
          ecsql,
          params,
          { usePrimaryConn: true }
        )) {
          candidates.push({
            id: row[0],
            element: { id: row[1] },
            classFullName: row[2],
          });
        }
        if (candidates.length === 0) break;

        if (bulkDelete) {
          await bulkDelete(candidates);
          continue;
        }
        for (const { id } of candidates) {
          const aspect = this._targetDb.elements.getAspect(id);
          await this._deleteAspect(aspect);
        }
      }
    }
  }
}

/** Builds the page query for aspects of `aspectClassFullName` owned by `elementIds`, skipping excluded classes and provenance aspects for `provenanceScopeId`. */
function replaceableAspectQuery(
  aspectClassFullName: string,
  elementIds: ReadonlySet<Id64String>,
  excludedClassFullNames: readonly string[],
  provenanceScopeId: Id64String | undefined,
  pageSize: number
): { ecsql: string; params: QueryBinder } {
  const params = new QueryBinder().bindIdSet("elementIds", elementIds);
  const conditions: string[] = [];
  if (excludedClassFullNames.length > 0) {
    conditions.push(
      `aspect.ECClassId IS NOT (${excludedClassFullNames.join(", ")})`
    );
  }
  // ExternalSourceAspect is a multi-aspect, so provenance aspects are only found
  // when querying ElementMultiAspect. For each candidate, check whether it is a
  // provenance aspect rather than listing every provenance aspect on each page.
  if (
    provenanceScopeId !== undefined &&
    aspectClassFullName === ElementMultiAspect.classFullName
  ) {
    params.bindId("provenanceScopeId", provenanceScopeId);
    conditions.push(`NOT EXISTS (
      SELECT 1 FROM ${ExternalSourceAspect.classFullName} esa
      WHERE esa.ECInstanceId = aspect.ECInstanceId
        AND (esa.Element.Id = :provenanceScopeId OR esa.Scope.Id = :provenanceScopeId)
    )`);
  }
  const whereClause =
    conditions.length > 0 ? `WHERE ${conditions.join(" AND ")}` : "";
  const ecsql = `SELECT aspect.ECInstanceId, aspect.Element.Id, ec_classname(aspect.ECClassId)
    FROM ${aspectClassFullName} aspect
    INNER JOIN IdSet(:elementIds) ids ON ids.id = aspect.Element.Id
    ${whereClause}
    LIMIT ${pageSize}`;
  return { ecsql, params };
}
