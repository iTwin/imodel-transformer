/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/

import { Id64String } from "@itwin/core-bentley";

/** Completes an owner group. `exported` is false when exporting the group's aspects failed; the callback must then discard its state without throwing. */
export type ElementAspectExportCompletion = (
  exported: boolean
) => Promise<void>;

/** Prepares an owner group before its aspects are exported. It may return a completion callback that runs after the group's aspects are exported, or after the export fails. */
export type ElementAspectExportPreparation = (
  excludedElementAspectClassFullNames: ReadonlySet<string>,
  ownerElementIds: ReadonlySet<Id64String>
) => Promise<ElementAspectExportCompletion | void>;

/** Coordinates scoped batches of accepted ElementAspect owners, including preparation before aspect export.
 *
 * Owner deduplication within a scope is bounded: the main element traversal visits each element once, so its owners
 * are not remembered. Only owners exported out of order are remembered: those accepted while a handler callback
 * is running (see [[runHandlerCallback]]), such as  required references that `IModelTransformer.onExportElement`
 * exports early, and owners passed explicitly to [[exportOwners]]. When the traversal reaches such an owner again,
 * its aspects are not exported a second time. An owner that the traversal finished before a handler callback
 * re-exports it does have its aspects exported again.
 * @internal
 */
export class ElementAspectExportCoordinator {
  private readonly _acceptedOwnerIds = new Set<Id64String>();
  private readonly _outOfOrderOwnerIds = new Set<Id64String>();
  private _batchSize: number;
  private _depth = 0;
  private _handlerCallbackDepth = 0;
  private _prepare?: ElementAspectExportPreparation;

  public constructor(
    private readonly _defaultBatchSize: number,
    private readonly _excludedClassFullNames: () => ReadonlySet<string>,
    private readonly _exportAspects: (
      ownerElementIds: ReadonlySet<Id64String>
    ) => Promise<void>,
    private readonly _resetCaches: () => void = () => {}
  ) {
    this._batchSize = _defaultBatchSize;
  }

  /** Whether an accepted-owner collection scope is active. */
  public get isActive(): boolean {
    return this._depth > 0;
  }

  /** Sets the callback that prepares each accepted-owner group before its aspects are exported and optionally completes it afterward. */
  public setPreparation(prepare: ElementAspectExportPreparation): void {
    this._prepare = prepare;
  }

  private _complete?: () => Promise<void>;
  private _discard?: () => void;

  /** Sets callbacks that complete deferred work after each owner group and at the end of the outermost scope, and discard it when a group fails or the scope is aborted. */
  public setCompletion(
    complete: () => Promise<void>,
    discard: () => void
  ): void {
    this._complete = complete;
    this._discard = discard;
  }

  /** Begins an accepted-owner collection scope.
   * Nested scopes share the outer scope's state and batch size.
   */
  public begin(batchSize = this._defaultBatchSize): void {
    if (this._depth === 0) {
      this.resetScopeState();
      this._resetCaches();
      this._batchSize = batchSize;
    }
    this._depth++;
  }

  /** Ends an accepted-owner collection scope.
   * Ending the outermost scope exports pending owners and resets all scope state.
   */
  public async end(): Promise<void> {
    if (this._depth === 0) {
      throw new Error("No scoped element export is active.");
    }

    if (this._depth > 1) {
      this._depth--;
      return;
    }

    // The final flush runs while the scope is still active.
    try {
      if (this._acceptedOwnerIds.size > 0) {
        await this.flush();
      }
      await this._complete?.();
    } catch (error) {
      this._discard?.();
      throw error;
    } finally {
      this.reset();
    }
  }

  /** Discards the active scope and its pending owner state without exporting it. */
  public abort(): void {
    this._discard?.();
    this.reset();
  }

  /** Runs element export within an accepted-owner collection scope.
   * A scope created by this call is aborted if element export fails; an existing outer scope remains responsible for its own failure handling.
   */
  public async run(exportElements: () => Promise<void>): Promise<void> {
    if (this.isActive) {
      await exportElements();
      return;
    }

    this.begin();
    try {
      await exportElements();
    } catch (error) {
      this.abort();
      throw error;
    }
    await this.end();
  }

  /** Runs an export handler callback. Owners accepted while it runs were exported out of traversal order
   * (e.g. a required reference exported by the callback), so they are remembered for the rest of the scope.
   */
  public async runHandlerCallback<T>(callback: () => Promise<T>): Promise<T> {
    this._handlerCallbackDepth++;
    try {
      return await callback();
    } finally {
      this._handlerCallbackDepth--;
    }
  }

  /** Adds an accepted source owner to the current group and exports the group when it reaches the configured batch size. */
  public async addAcceptedOwner(elementId: Id64String): Promise<void> {
    if (!this.isActive || this._outOfOrderOwnerIds.has(elementId)) return;

    if (this._handlerCallbackDepth > 0) this._outOfOrderOwnerIds.add(elementId);
    this._acceptedOwnerIds.add(elementId);
    if (this._acceptedOwnerIds.size >= this._batchSize) {
      await this.flush();
    }
  }

  /** Runs preparation and aspect export for an explicit owner set in bounded groups.
   * While a scope is active, owners already remembered in the scope are skipped and the rest are remembered.
   */
  public async exportOwners(
    ownerElementIds: ReadonlySet<Id64String>
  ): Promise<void> {
    let ownerIds = ownerElementIds;
    if (this.isActive && ownerElementIds.size > 0) {
      const unprocessedOwnerIds = new Set<Id64String>();
      for (const elementId of ownerElementIds) {
        if (!this._outOfOrderOwnerIds.has(elementId)) {
          unprocessedOwnerIds.add(elementId);
          this._outOfOrderOwnerIds.add(elementId);
        }
      }
      if (unprocessedOwnerIds.size === 0) return;
      ownerIds = unprocessedOwnerIds;
    }

    await this.exportOwnerBatches(ownerIds);
  }

  private async exportOwnerBatches(
    ownerIds: ReadonlySet<Id64String>
  ): Promise<void> {
    if (ownerIds.size <= this._defaultBatchSize) {
      await this.exportOwnerBatch(ownerIds);
      return;
    }

    let ownerBatch = new Set<Id64String>();
    for (const elementId of ownerIds) {
      ownerBatch.add(elementId);
      if (ownerBatch.size === this._defaultBatchSize) {
        await this.exportOwnerBatch(ownerBatch);
        ownerBatch = new Set<Id64String>();
      }
    }
    if (ownerBatch.size > 0) {
      await this.exportOwnerBatch(ownerBatch);
    }
  }

  private async exportOwnerBatch(
    ownerElementIds: ReadonlySet<Id64String>
  ): Promise<void> {
    const complete = await this._prepare?.(
      this._excludedClassFullNames(),
      ownerElementIds
    );
    try {
      await this._exportAspects(ownerElementIds);
    } catch (error) {
      try {
        await complete?.(false);
      } catch {
        // Keep the export error; it explains why the group failed.
      }
      this._discard?.();
      throw error;
    }
    try {
      await complete?.(true);
      await this._complete?.();
    } catch (error) {
      this._discard?.();
      throw error;
    }
  }

  private async flush(): Promise<void> {
    const ownerElementIds = new Set(this._acceptedOwnerIds);
    this._acceptedOwnerIds.clear();
    await this.exportOwnerBatches(ownerElementIds);
  }

  private resetScopeState(): void {
    this._acceptedOwnerIds.clear();
    this._outOfOrderOwnerIds.clear();
  }

  private reset(): void {
    this._depth = 0;
    this.resetScopeState();
    this._batchSize = this._defaultBatchSize;
  }
}
