/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/

// Core 4 @itwin/core-backend plus the core 5 EditTxn surface the quick harness uses.
// The quick harness is bundled against this module so it runs unchanged on core 4.
import type { IModelDb } from "@itwin/core-backend-real";

export * from "@itwin/core-backend-real";

/** Core 4 has no EditTxn; writes go straight to the db and saveChanges commits there. */
export class EditTxn {
  private _active = false;

  public constructor(
    public readonly iModel: IModelDb,
    public readonly description?: string
  ) {}

  public get isActive(): boolean {
    return this._active;
  }

  public start(): void {
    if (this._active) throw new Error("EditTxn is already active");
    this._active = true;
  }

  public end(): void {
    this._active = false;
  }

  public saveChanges(description?: string): void {
    this.iModel.saveChanges(description ?? this.description);
  }
}
