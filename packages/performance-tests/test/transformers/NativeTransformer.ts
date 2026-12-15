/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/

import {
  EditTxn,
  // eslint-disable-next-line @typescript-eslint/no-redeclare
  Element,
  IModelDb,
} from "@itwin/core-backend";
import {
  ExportedRelationship,
  IModelTransformer,
} from "@itwin/imodel-transformer";
import { Logger } from "@itwin/core-bentley";
import {
  ProcessChangesTransformOptions,
  TestTransformerModule,
  TransformRunner,
} from "../TestTransformerModule";

const loggerCategory = "Transformer Performance Tests Identity";

class ProgressTransformer extends IModelTransformer {
  private _count = 0;
  private _increment(count = 1) {
    for (let i = 0; i < count; i++) {
      this._count++;
      if (this._count % 1000 === 0)
        Logger.logInfo(loggerCategory, `exported ${this._count} entities`);
    }
  }
  public override async onExportElement(sourceElement: Element): Promise<void> {
    this._increment();
    return super.onExportElement(sourceElement);
  }
  public override async onExportRelationships(
    relationships: ReadonlyArray<ExportedRelationship>
  ): Promise<void> {
    this._increment(relationships.length);
    return super.onExportRelationships(relationships);
  }
}

const nativeTransformerTestModule: TestTransformerModule = {
  async createIdentityTransform(
    sourceDb: IModelDb,
    targetDb: IModelDb
  ): Promise<TransformRunner> {
    const editTxn = new EditTxn(targetDb, "IModelTransformer");
    editTxn.start();
    const transformer = new ProgressTransformer({
      source: sourceDb,
      target: editTxn,
    });
    return {
      async run() {
        await transformer.processSchemas();
        await transformer.process();
        transformer.dispose();
        editTxn.end();
      },
    };
  },
  async createProcessChangesTransform(
    sourceDb: IModelDb,
    targetDb: IModelDb,
    { startChangesetIndex }: ProcessChangesTransformOptions
  ): Promise<TransformRunner> {
    const editTxn = new EditTxn(targetDb, "IModelTransformer processChanges");
    editTxn.start();
    // Options are explicit so the 1.x port of this case runs the same configuration.
    const transformer = new ProgressTransformer(
      { source: sourceDb, target: editTxn },
      {
        enableProvenance: true,
        danglingReferencesBehavior: "ignore",
        argsForProcessChanges: {
          startChangeset: { index: startChangesetIndex },
        },
      }
    );
    return {
      async run() {
        // Schemas can change within the processed changesets, as in a real synchronization.
        await transformer.processSchemas();
        await transformer.process();
        transformer.dispose();
        editTxn.end();
      },
    };
  },
};

export default nativeTransformerTestModule;
