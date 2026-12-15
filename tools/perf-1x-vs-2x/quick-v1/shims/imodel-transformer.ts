/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/

// @itwin/imodel-transformer 1.2.0 behind the 2.x construction API used by the quick harness.
// Only argument shapes are adapted; all transformation work is done by 1.2.0 itself.
import * as V1 from "@itwin/imodel-transformer-real";
import { EditTxn } from "./core-backend";

export * from "@itwin/imodel-transformer-real";

type AnyRecord = Record<string, unknown>;

function unwrapTarget(target: unknown): any {
  return target instanceof EditTxn ? target.iModel : target;
}

/** Map 2.x-only options onto their 1.x equivalents. */
function mapOptions(options: AnyRecord | undefined): any {
  if (options === undefined) return undefined;
  const { enableProvenance, sourceEditTxn: _sourceEditTxn, ...rest } = options;
  if (enableProvenance === false) rest.noProvenance = true;
  return rest;
}

function isEndpointArgs(
  value: unknown
): value is { source: unknown; target: unknown } {
  return (
    value !== null &&
    typeof value === "object" &&
    "source" in value &&
    "target" in value
  );
}

export class IModelTransformer extends V1.IModelTransformer {
  public constructor(...args: any[]) {
    if (isEndpointArgs(args[0]))
      super(
        args[0].source as any,
        unwrapTarget(args[0].target),
        mapOptions(args[1])
      );
    else super(args[0], unwrapTarget(args[1]), mapOptions(args[2]));
  }
}

const aspectHooks = [
  "onInsertElementAspect",
  "onUpdateElementAspect",
  "onDeleteElementAspect",
] as const;

/**
 * 2.x importer hooks are async; 1.x calls them synchronously and uses the insert id. Subclass
 * overrides that call super before their first await keep working: the id returned by the 1.x
 * base call is captured and returned in place of the subclass's promise.
 */
export class IModelImporter extends V1.IModelImporter {
  private _lastAspectId: string | undefined;

  public constructor(target: unknown, options?: any) {
    super(unwrapTarget(target), options);
    for (const hook of aspectHooks) {
      const own = (this as any)[hook] as (...a: unknown[]) => unknown;
      if (own === (IModelImporter.prototype as any)[hook]) continue;
      (this as any)[hook] = (...a: unknown[]) => {
        this._lastAspectId = undefined;
        const result = own.apply(this, a);
        if (result instanceof Promise)
          result.catch((error: unknown) => {
            process.stderr.write(`Async importer hook failed: ${String(error)}\n`);
            process.exit(1);
          });
        return hook === "onInsertElementAspect" ? this._lastAspectId : undefined;
      };
    }
  }

  protected override onInsertElementAspect(props: any): string {
    const id = super.onInsertElementAspect(props);
    this._lastAspectId = id;
    return id;
  }
}
