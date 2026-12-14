/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/
/** @packageDocumentation
 * @module iModels
 */

import { EditTxn } from "@itwin/core-backend";
import { Id64String } from "@itwin/core-bentley";
import { ElementAspectProps } from "@itwin/core-common";

/** How [[IModelImporter]] writes ElementAspects.
 * - `off`: one `insertAspect`/`updateAspect`/`deleteAspect` call per aspect (the historical behavior).
 * - `perOwner`: one bulk call per operation kind for each owner's multi-aspects, and per page of aspect cleanup.
 * - `batch`: queue aspect writes (unique, multi, and transformer provenance aspects) across an exporter owner batch and flush them with one bulk call per operation kind.
 * @internal Prototype for the bulk ElementAspect APIs in `@itwin/core-backend`.
 */
export type BulkAspectWriteMode = "off" | "perOwner" | "batch";

/** Environment variable that selects the [[BulkAspectWriteMode]] when the importer option is not set.
 * @internal
 */
export const bulkAspectWritesEnvVar = "TRANSFORMER_BULK_ASPECTS";

/** Resolves the effective bulk aspect write mode from an explicit option, then the environment, defaulting to `batch`.
 * @internal
 */
export function resolveBulkAspectWriteMode(
  option?: BulkAspectWriteMode
): BulkAspectWriteMode {
  if (option !== undefined) return option;
  const env = process.env[bulkAspectWritesEnvVar];
  if (env === undefined || env === "") return "batch";
  if (env === "off" || env === "perOwner" || env === "batch") return env;
  throw new Error(
    `${bulkAspectWritesEnvVar} must be "off", "perOwner", or "batch"; got "${env}"`
  );
}

/** Counters describing the aspect writes issued through the bulk paths, for benchmarking.
 * @internal
 */
export interface BulkAspectWriteStats {
  /** Number of bulk insert/update/delete calls. */
  bulkCalls: number;
  /** Rows passed to bulk calls. */
  bulkRows: number;
  /** Sum over bulk calls of the number of distinct owning elements in the call. */
  bulkOwners: number;
  /** Number of batch-mode queue flushes that wrote at least one row. */
  flushes: number;
  /** Rows written through the batch-mode queue. */
  queuedRows: number;
  /** Aspect rows inserted, updated, and deleted by the importer and transformer provenance, in every mode. */
  insertedRows: number;
  updatedRows: number;
  deletedRows: number;
  /** Wall-clock milliseconds spent inside EditTxn aspect write calls, in every mode. */
  writeMs: number;
}

const stats: BulkAspectWriteStats = {
  bulkCalls: 0,
  bulkRows: 0,
  bulkOwners: 0,
  flushes: 0,
  queuedRows: 0,
  insertedRows: 0,
  updatedRows: 0,
  deletedRows: 0,
  writeMs: 0,
};

/** Runs an EditTxn aspect write, recording its duration and row counts.
 * @internal
 */
export function timeAspectWrite<T>(
  kind: "insert" | "update" | "delete",
  rows: number,
  write: () => T
): T {
  const start = performance.now();
  try {
    return write();
  } finally {
    stats.writeMs += performance.now() - start;
    if (kind === "insert") stats.insertedRows += rows;
    else if (kind === "update") stats.updatedRows += rows;
    else stats.deletedRows += rows;
  }
}

/** Returns a copy of the bulk aspect write counters.
 * @internal
 */
export function getBulkAspectWriteStats(): BulkAspectWriteStats {
  return { ...stats };
}

/** Resets the bulk aspect write counters.
 * @internal
 */
export function resetBulkAspectWriteStats(): void {
  stats.bulkCalls = 0;
  stats.bulkRows = 0;
  stats.bulkOwners = 0;
  stats.flushes = 0;
  stats.queuedRows = 0;
  stats.insertedRows = 0;
  stats.updatedRows = 0;
  stats.deletedRows = 0;
  stats.writeMs = 0;
}

function recordBulkCall(ownerIds: Iterable<Id64String>, rows: number): void {
  stats.bulkCalls++;
  stats.bulkRows += rows;
  stats.bulkOwners += new Set(ownerIds).size;
}

/** Inserts aspects with one bulk call. Throws the `ITwinError` from `EditTxn.insertAspects` on the first problem; the caller must abandon the txn.
 * @internal
 */
export function bulkInsertAspects(
  editTxn: EditTxn,
  props: readonly ElementAspectProps[]
): Id64String[] {
  if (props.length === 0) return [];
  const ids = timeAspectWrite("insert", props.length, () =>
    editTxn.insertAspects(props)
  );
  recordBulkCall(
    props.map((p) => p.element.id),
    props.length
  );
  return ids;
}

/** Updates aspects with one bulk call, changing only the properties in each props like `EditTxn.updateAspect`.
 * Incremental because the props may be partial, for example element provenance props, which omit `jsonProperties`.
 * Throws the `ITwinError` from `EditTxn.updateAspects` on the first problem; the caller must abandon the txn.
 * @internal
 */
export function bulkUpdateAspects(
  editTxn: EditTxn,
  props: readonly ElementAspectProps[]
): void {
  if (props.length === 0) return;
  timeAspectWrite("update", props.length, () =>
    editTxn.updateAspects(props, { incremental: true })
  );
  recordBulkCall(
    props.map((p) => p.element.id),
    props.length
  );
}

/** Deletes aspects with one bulk call. Throws the `ITwinError` from `EditTxn.deleteAspects` on the first problem; the caller must abandon the txn.
 * @internal
 */
export function bulkDeleteAspects(
  editTxn: EditTxn,
  aspects: readonly AspectRowRef[]
): void {
  if (aspects.length === 0) return;
  const ids = aspects.map((a) => a.id);
  timeAspectWrite("delete", ids.length, () => editTxn.deleteAspects(ids));
  recordBulkCall(
    aspects.map((a) => a.element.id),
    aspects.length
  );
}

/** A queued aspect write. `track` marks writes that the importer reports through logging and progress. */
interface QueuedInsert {
  readonly props: ElementAspectProps;
  readonly track: boolean;
  readonly onInserted?: (id: Id64String) => void;
}
interface QueuedUpdate {
  readonly props: ElementAspectProps;
  readonly track: boolean;
}
interface QueuedDelete {
  readonly aspect: AspectRowRef;
  readonly track: boolean;
}

/** The identifying parts of an existing aspect row, satisfied by [ElementAspect]($backend).
 * @internal
 */
export interface AspectRowRef {
  readonly id: Id64String;
  readonly classFullName: string;
  readonly element: { readonly id: Id64String };
}

/** Called for every tracked row after a flush writes it. */
export type QueuedAspectWriteReporter = (
  kind: "insert" | "update" | "delete",
  props: ElementAspectProps | AspectRowRef
) => void;

/** Queues ElementAspect writes for one [[EditTxn]] and writes them with one bulk call per operation kind.
 * Pending writes are not visible to queries until [[flush]].
 * @internal
 */
export class ElementAspectWriteQueue {
  private _deletes: QueuedDelete[] = [];
  private _updates: QueuedUpdate[] = [];
  private _inserts: QueuedInsert[] = [];
  private _insertsByKey = new Map<string, QueuedInsert>();
  private _ownerIds = new Set<Id64String>();
  /** Class full names of pending tracked writes, keyed by owner. */
  private _trackedClassesByOwner = new Map<Id64String, Set<string>>();

  public constructor(private readonly _editTxn: EditTxn) {}

  public get editTxn(): EditTxn {
    return this._editTxn;
  }

  /** Number of pending writes. */
  public get size(): number {
    return this._deletes.length + this._updates.length + this._inserts.length;
  }

  /** Owners of pending writes. */
  public get ownerIds(): ReadonlySet<Id64String> {
    return this._ownerIds;
  }

  /** Whether `ownerId` has a pending tracked write of a class that `isConflict` accepts. Untracked writes are ignored. */
  public hasPendingTrackedWrite(
    ownerId: Id64String,
    isConflict: (classFullName: string) => boolean
  ): boolean {
    const classes = this._trackedClassesByOwner.get(ownerId);
    if (classes === undefined) return false;
    for (const classFullName of classes)
      if (isConflict(classFullName)) return true;
    return false;
  }

  private record(
    aspect: {
      readonly classFullName: string;
      readonly element: { readonly id: Id64String };
    },
    track: boolean
  ): void {
    const ownerId = aspect.element.id;
    this._ownerIds.add(ownerId);
    if (!track) return;
    let classes = this._trackedClassesByOwner.get(ownerId);
    if (classes === undefined) {
      classes = new Set<string>();
      this._trackedClassesByOwner.set(ownerId, classes);
    }
    classes.add(aspect.classFullName.replace(".", ":"));
  }

  /** The props of pending inserts. */
  public get pendingInserts(): readonly ElementAspectProps[] {
    return this._inserts.map((i) => i.props);
  }

  /** Queues an insert. When `key` matches a pending insert, `props` are merged into that insert instead,
   * matching the per-aspect path, where a later lookup finds the inserted row and updates it.
   */
  public enqueueInsert(
    props: ElementAspectProps,
    track: boolean,
    onInserted?: (id: Id64String) => void,
    key?: string
  ): void {
    if (key !== undefined) {
      const pending = this._insertsByKey.get(key);
      if (pending !== undefined) {
        Object.assign(pending.props, props);
        return;
      }
    }
    const insert: QueuedInsert = { props, track, onInserted };
    this._inserts.push(insert);
    this.record(props, track);
    if (key !== undefined) this._insertsByKey.set(key, insert);
  }

  public enqueueUpdate(props: ElementAspectProps, track: boolean): void {
    this._updates.push({ props, track });
    this.record(props, track);
  }

  public enqueueDelete(aspect: AspectRowRef, track: boolean): void {
    this._deletes.push({ aspect, track });
    this.record(aspect, track);
  }

  /** Writes pending deletes, then updates, then inserts. Returns the number of tracked rows written.
   * Pending writes are cleared before writing, so a failed flush does not retry rows.
   */
  public flush(report?: QueuedAspectWriteReporter): number {
    if (this.size === 0) return 0;
    const deletes = this._deletes;
    const updates = this._updates;
    const inserts = this._inserts;
    this.discard();
    stats.flushes++;
    stats.queuedRows += deletes.length + updates.length + inserts.length;

    bulkDeleteAspects(
      this._editTxn,
      deletes.map((d) => d.aspect)
    );
    bulkUpdateAspects(
      this._editTxn,
      updates.map((u) => u.props)
    );
    const ids = bulkInsertAspects(
      this._editTxn,
      inserts.map((i) => i.props)
    );

    let tracked = 0;
    for (const d of deletes) {
      if (!d.track) continue;
      tracked++;
      report?.("delete", d.aspect);
    }
    for (const u of updates) {
      if (!u.track) continue;
      tracked++;
      report?.("update", u.props);
    }
    inserts.forEach((insert, index) => {
      insert.props.id = ids[index];
      insert.onInserted?.(ids[index]);
      if (!insert.track) return;
      tracked++;
      report?.("insert", insert.props);
    });
    return tracked;
  }

  /** Drops pending writes without writing them. */
  public discard(): void {
    this._deletes = [];
    this._updates = [];
    this._inserts = [];
    this._insertsByKey.clear();
    this._ownerIds = new Set<Id64String>();
    this._trackedClassesByOwner = new Map<Id64String, Set<string>>();
  }
}
