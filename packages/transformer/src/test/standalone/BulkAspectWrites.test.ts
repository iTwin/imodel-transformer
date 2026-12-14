/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/

import {
  ClassRegistry,
  EditTxn,
  ElementMultiAspect,
  IModelDb,
  OnAspectPropsArg,
  PhysicalModel,
  PhysicalObject,
  Schema,
  Schemas,
  SnapshotDb,
  SpatialCategory,
  withEditTxn,
} from "@itwin/core-backend";
import { Id64, Id64String } from "@itwin/core-bentley";
import {
  Code,
  ElementAspectProps,
  IModel,
  PhysicalElementProps,
} from "@itwin/core-common";
import {
  BulkAspectWriteMode,
  getBulkAspectWriteStats,
  resetBulkAspectWriteStats,
} from "../../BulkAspectWrites.js";
import { IModelImporter } from "../../IModelImporter.js";
import { IModelTransformer } from "../../IModelTransformer.js";
import { IModelTransformerError } from "../../IModelTransformerError.js";
import { IModelTransformerTestUtils } from "../IModelTransformerUtils.js";

const schemaXml = `<?xml version="1.0" encoding="UTF-8"?>
<ECSchema schemaName="BulkAspectTest" alias="bat" version="01.00.00" xmlns="http://www.bentley.com/schemas/Bentley.ECXML.3.2">
  <ECSchemaReference name="BisCore" version="01.00.00" alias="bis"/>
  <ECEntityClass typeName="Record" modifier="Sealed">
    <BaseClass>bis:ElementMultiAspect</BaseClass>
    <ECProperty propertyName="ordinal" typeName="int"/>
    <ECProperty propertyName="token" typeName="string"/>
  </ECEntityClass>
  <ECEntityClass typeName="Note" modifier="Sealed">
    <BaseClass>bis:ElementMultiAspect</BaseClass>
    <ECProperty propertyName="token" typeName="string"/>
  </ECEntityClass>
  <ECEntityClass typeName="Skipped" modifier="Sealed">
    <BaseClass>bis:ElementMultiAspect</BaseClass>
    <ECProperty propertyName="token" typeName="string"/>
  </ECEntityClass>
  <ECEntityClass typeName="Tag" modifier="Sealed">
    <BaseClass>bis:ElementUniqueAspect</BaseClass>
    <ECProperty propertyName="token" typeName="string"/>
  </ECEntityClass>
</ECSchema>`;

const modes: BulkAspectWriteMode[] = ["off", "perOwner", "batch"];
const ownerCount = 12;

describe("Bulk ElementAspect writes (prototype)", () => {
  function createDb(name: string): SnapshotDb {
    return SnapshotDb.createEmpty(
      IModelTransformerTestUtils.prepareOutputFile(
        "BulkAspectWrites",
        `${name}.bim`
      ),
      { rootSubject: { name } }
    );
  }

  function insertOwners(txn: EditTxn, count: number): Id64String[] {
    const modelId = PhysicalModel.insert(txn, IModel.rootSubjectId, "Physical");
    const categoryId = SpatialCategory.insert(
      txn,
      IModel.dictionaryId,
      "Category",
      {}
    );
    const ids: Id64String[] = [];
    for (let i = 0; i < count; i++)
      ids.push(
        txn.insertElement({
          classFullName: PhysicalObject.classFullName,
          model: modelId,
          category: categoryId,
          code: Code.createEmpty(),
          userLabel: `Owner ${i}`,
          placement: { origin: [i, 0, 0], angles: {} },
        } as PhysicalElementProps)
      );
    return ids;
  }

  function record(
    ownerId: Id64String,
    ordinal: number,
    token: string
  ): ElementAspectProps {
    return {
      classFullName: "BulkAspectTest:Record",
      element: { id: ownerId },
      ordinal,
      token,
    } as ElementAspectProps;
  }

  function aspect(
    className: string,
    ownerId: Id64String,
    token: string
  ): ElementAspectProps {
    return {
      classFullName: `BulkAspectTest:${className}`,
      element: { id: ownerId },
      token,
    } as ElementAspectProps;
  }

  /** Owners have 0..4 Records, every other owner a Note, and every third owner a Tag. */
  async function createSource(name: string): Promise<SnapshotDb> {
    const db = createDb(name);
    await db.importSchemaStrings([schemaXml]);
    withEditTxn(db, "create source", (txn) => {
      const owners = insertOwners(txn, ownerCount);
      const rows: ElementAspectProps[] = [];
      owners.forEach((ownerId, i) => {
        for (let j = 0; j < i % 5; j++) rows.push(record(ownerId, j, `r${j}`));
        if (i % 2 === 0) rows.push(aspect("Note", ownerId, "n"));
        if (i % 3 === 0) rows.push(aspect("Tag", ownerId, "t"));
        rows.push(aspect("Skipped", ownerId, "skipped"));
      });
      txn.insertAspects(rows);
    });
    return db;
  }

  /** Removes, edits, and adds source aspects so that a re-sync deletes, updates, and inserts. */
  function mutateSource(db: IModelDb): void {
    withEditTxn(db, "mutate source", (txn) => {
      for (let i = 0; i < ownerCount; i++) {
        const ownerId = queryOwner(db, i);
        const records = db.elements.getAspects(
          ownerId,
          "BulkAspectTest:Record"
        );
        if (i % 3 === 0 && records.length > 0)
          txn.deleteAspect(records[records.length - 1].id);
        else if (i % 3 === 1 && records.length > 0)
          txn.updateAspect({
            ...records[0].toJSON(),
            token: `edited-${i}`,
          } as ElementAspectProps);
        else txn.insertAspect(record(ownerId, 100 + i, `added-${i}`));
        const tags = db.elements.getAspects(ownerId, "BulkAspectTest:Tag");
        if (i % 6 === 0 && tags.length > 0) txn.deleteAspect(tags[0].id);
        else if (i % 4 === 0)
          txn.insertAspect(aspect("Tag", ownerId, `tag-${i}`));
      }
    });
  }

  function queryOwner(db: IModelDb, index: number): Id64String {
    return IModelTransformerTestUtils.queryByUserLabel(db, `Owner ${index}`);
  }

  /** Describes every aspect by owner label and properties, ignoring ids and change-tracking values. */
  async function dumpAspects(
    db: IModelDb,
    sourceDb: IModelDb
  ): Promise<string[]> {
    const rows: string[] = [];
    const stmtRows: Array<[Id64String, string]> = [];
    for (const base of ["bis.ElementMultiAspect", "bis.ElementUniqueAspect"])
      for await (const row of db.createQueryReader(
        `SELECT a.ECInstanceId, e.UserLabel FROM ${base} a JOIN bis.Element e ON e.ECInstanceId = a.Element.Id`
      ))
        stmtRows.push([
          row[0] as Id64String,
          (row[1] as string | undefined) ?? "",
        ]);
    for (const [id, label] of stmtRows) {
      const json = db.elements.getAspect(id).toJSON() as unknown as Record<
        string,
        unknown
      >;
      delete json.id;
      delete json.element;
      delete json.version;
      delete json.jsonProperties;
      rows.push(
        `${label}|${JSON.stringify(json).replace(sourceDb.iModelId, "<source>")}`
      );
    }
    return rows.sort();
  }

  async function transform(
    sourceDb: IModelDb,
    targetDb: IModelDb,
    mode: BulkAspectWriteMode,
    forceEsa: boolean
  ): Promise<void> {
    const editTxn = new EditTxn(targetDb, "bulk aspect test");
    editTxn.start();
    const importer = new IModelImporter(editTxn, { bulkAspectWrites: mode });
    const transformer = new IModelTransformer(
      { source: sourceDb, target: importer },
      { forceExternalSourceAspectProvenance: forceEsa }
    );
    transformer.exporter.excludeElementAspectClass("BulkAspectTest:Skipped");
    let succeeded = false;
    try {
      await transformer.process();
      succeeded = true;
    } finally {
      transformer.dispose();
      editTxn.end(succeeded ? "save" : "abandon");
    }
  }

  for (const forceEsa of [false, true]) {
    it(`produces the same target in every mode (forceExternalSourceAspectProvenance=${forceEsa})`, async () => {
      const dumps = new Map<BulkAspectWriteMode, string[][]>();
      for (const mode of modes) {
        const name = `Equivalence-${forceEsa ? "esa" : "fedguid"}-${mode}`;
        const sourceDb = await createSource(`${name}-source`);
        const targetDb = createDb(`${name}-target`);
        try {
          await targetDb.importSchemaStrings([schemaXml]);
          resetBulkAspectWriteStats();
          await transform(sourceDb, targetDb, mode, forceEsa);
          const first = await dumpAspects(targetDb, sourceDb);

          // A target-only aspect of an excluded class must survive cleanup.
          withEditTxn(targetDb, "target-only aspect", (txn) => {
            txn.insertAspect(
              aspect("Skipped", queryOwner(targetDb, 1), "target-only")
            );
          });
          mutateSource(sourceDb);
          await transform(sourceDb, targetDb, mode, forceEsa);
          const second = await dumpAspects(targetDb, sourceDb);
          expect(
            second.some((row) => row.includes("target-only")),
            "excluded target aspect was deleted"
          ).to.be.true;
          expect(second.some((row) => row.includes("skipped"))).to.be.false;

          const stats = getBulkAspectWriteStats();
          if (mode === "off") expect(stats.bulkCalls).to.equal(0);
          else expect(stats.bulkCalls).to.be.greaterThan(0);
          if (mode === "batch") expect(stats.queuedRows).to.be.greaterThan(0);
          dumps.set(mode, [first, second]);
        } finally {
          sourceDb.close();
          targetDb.close();
        }
      }
      const expected = dumps.get("off");
      expect(expected?.[0].length).to.be.greaterThan(ownerCount);
      expect(dumps.get("perOwner")).to.deep.equal(expected);
      expect(dumps.get("batch")).to.deep.equal(expected);
    });
  }

  for (const mode of modes) {
    it(`importElementMultiAspects returns ids in input order with mixed writes (${mode})`, async () => {
      const db = createDb(`MultiAspectIds-${mode}`);
      try {
        await db.importSchemaStrings([schemaXml]);
        const { ownerId, existingRecords, existingNote } = withEditTxn(
          db,
          "seed",
          (txn) => {
            const [id] = insertOwners(txn, 1);
            const records = txn.insertAspects([
              record(id, 0, "r0"),
              record(id, 1, "r1"),
              record(id, 2, "r2"),
            ]);
            const [note] = txn.insertAspects([aspect("Note", id, "n0")]);
            return {
              ownerId: id,
              existingRecords: records,
              existingNote: note,
            };
          }
        );

        const editTxn = new EditTxn(db, "import");
        editTxn.start();
        const importer = new IModelImporter(editTxn, {
          bulkAspectWrites: mode,
        });
        // Like transformed props, proposals carry the owner's full navigation value, so unchanged ones compare equal.
        const { element } = db.elements.getAspect(existingRecords[1]).toJSON();
        const owned = (props: ElementAspectProps) => ({ ...props, element });
        // Changed aspects have no identity to pair them by, so they are replaced; unchanged ones are reused.
        // Records: r0 replaced, r1 reused, r2 deleted. Notes: n0 replaced, n1 and n2 inserted.
        const proposed = [
          aspect("Note", ownerId, "n0-edited"),
          record(ownerId, 0, "r0-edited"),
          aspect("Note", ownerId, "n1"),
          record(ownerId, 1, "r1"),
          aspect("Note", ownerId, "n2"),
        ].map(owned);
        const ids = await importer.importElementMultiAspects(proposed);
        editTxn.end();

        expect(ids).to.have.length(proposed.length);
        expect(ids[3]).to.equal(existingRecords[1]);
        const replaced = [existingRecords[0], existingRecords[2], existingNote];
        for (const index of [0, 1, 2, 4]) {
          expect(Id64.isValidId64(ids[index])).to.be.true;
          expect([...existingRecords, existingNote]).not.to.include(ids[index]);
        }
        ids.forEach((id, index) => {
          const json = db.elements.getAspect(id).toJSON() as unknown as {
            token: string;
          };
          expect(json.token).to.equal(
            (proposed[index] as unknown as { token: string }).token
          );
        });
        for (const id of replaced)
          expect(() => db.elements.getAspect(id)).to.throw();
        expect(
          db.elements
            .getAspects(ownerId)
            .filter((a) => a instanceof ElementMultiAspect)
        ).to.have.length(5);
      } finally {
        db.close();
      }
    });
  }

  it("falls back when a subclass overrides an aspect write or import entry point", () => {
    const db = createDb("Fallback");
    try {
      const editTxn = new EditTxn(db, "fallback");
      editTxn.start();
      class WriteOverride extends IModelImporter {
        protected override async onInsertElementAspect(
          props: ElementAspectProps
        ): Promise<Id64String> {
          return super.onInsertElementAspect(props);
        }
      }
      class ImportOverride extends IModelImporter {
        public override async importElementUniqueAspect(
          props: ElementAspectProps
        ): Promise<Id64String> {
          return super.importElementUniqueAspect(props);
        }
      }
      expect(
        new IModelImporter(editTxn, { bulkAspectWrites: "batch" })
          .bulkAspectWriteMode
      ).to.equal("batch");
      expect(
        new WriteOverride(editTxn, { bulkAspectWrites: "batch" })
          .bulkAspectWriteMode
      ).to.equal("off");
      expect(
        new ImportOverride(editTxn, { bulkAspectWrites: "batch" })
          .bulkAspectWriteMode
      ).to.equal("perOwner");
      expect(
        new ImportOverride(editTxn, { bulkAspectWrites: "perOwner" })
          .bulkAspectWriteMode
      ).to.equal("perOwner");
      editTxn.end("abandon");
    } finally {
      db.close();
    }
  });

  it("reports a missing target class when a queued insert is flushed", async () => {
    const db = createDb("QueuedMissingClass");
    try {
      const editTxn = new EditTxn(db, "missing class");
      editTxn.start();
      const importer = new IModelImporter(editTxn, {
        bulkAspectWrites: "batch",
      });
      const missing = "BulkAspectTest:DoesNotExist";
      importer.queueUntrackedElementAspectInsert({
        classFullName: missing,
        element: { id: IModel.rootSubjectId },
      });
      let error: unknown;
      try {
        await importer.flushElementAspectWrites();
      } catch (e) {
        error = e;
      }
      expect(error).to.have.nested.property(
        "iTwinErrorId.key",
        IModelTransformerError.TargetClassNotFound
      );
      expect(error).to.have.property("cause");
      importer.discardElementAspectWrites();
      editTxn.end("abandon");
    } finally {
      db.close();
    }
  });

  it("propagates a handler exception from a flush without retrying it", async () => {
    const handlerError = new Error("Note handler rejected the insert");
    class TestSchema extends Schema {
      public static override get schemaName(): string {
        return "BulkAspectTest";
      }
    }
    class RejectingNote extends ElementMultiAspect {
      public static override get className(): string {
        return "Note";
      }
      protected static override onInsert(arg: OnAspectPropsArg): void {
        super.onInsert(arg);
        if ((arg.props as { token?: string }).token === "rejected")
          throw handlerError;
      }
    }
    Schemas.registerSchema(TestSchema);
    ClassRegistry.register(RejectingNote, TestSchema);
    const db = createDb("QueuedHandlerError");
    try {
      await db.importSchemaStrings([schemaXml]);
      const { ownerId, oldNoteId } = withEditTxn(db, "seed", (txn) => {
        const [id] = insertOwners(txn, 1);
        const [note] = txn.insertAspects([aspect("Note", id, "old")]);
        return { ownerId: id, oldNoteId: note };
      });
      const notes = () =>
        db.elements
          .getAspects(ownerId, "BulkAspectTest:Note")
          .map((a) => (a.toJSON() as unknown as { token: string }).token);

      const editTxn = new EditTxn(db, "handler error");
      editTxn.start();
      const importer = new IModelImporter(editTxn, {
        bulkAspectWrites: "batch",
      });
      // Replaces the old note: one queued delete and two queued inserts.
      await importer.queueElementMultiAspects(
        [aspect("Note", ownerId, "kept"), aspect("Note", ownerId, "rejected")],
        undefined,
        () => {}
      );
      let error: unknown;
      try {
        importer.flushElementAspectWritesSync();
      } catch (e) {
        error = e;
      }
      expect(error).to.equal(handlerError);
      // The failed insert call wrote nothing, but the flush's delete call already ran, so the caller must abandon the txn.
      expect(notes()).to.deep.equal([]);
      expect(
        importer.flushElementAspectWritesSync(),
        "a failed flush must not retry its rows"
      ).to.equal(0);
      editTxn.end("abandon");
      expect(notes()).to.deep.equal(["old"]);
      expect(db.elements.getAspect(oldNoteId)).to.exist;
    } finally {
      db.close();
      Schemas.unregisterSchema(TestSchema.schemaName);
    }
  });

  it("merges queued inserts that share a key", () => {
    const db = createDb("QueuedKeyedInsert");
    try {
      const editTxn = new EditTxn(db, "keyed insert");
      editTxn.start();
      const importer = new IModelImporter(editTxn, {
        bulkAspectWrites: "batch",
      });
      const esa = (identifier: string, version: string) => ({
        classFullName: "BisCore:ExternalSourceAspect",
        element: { id: IModel.rootSubjectId },
        scope: { id: IModel.rootSubjectId },
        kind: "Element",
        identifier,
        version,
      });
      importer.queueUntrackedElementAspectInsert(
        esa("0x1", "1"),
        undefined,
        "a"
      );
      importer.queueUntrackedElementAspectInsert(
        esa("0x1", "2"),
        undefined,
        "a"
      );
      importer.queueUntrackedElementAspectInsert(
        esa("0x2", "1"),
        undefined,
        "b"
      );
      importer.flushElementAspectWritesSync();
      const versions = db.elements
        .getAspects(IModel.rootSubjectId, "BisCore:ExternalSourceAspect")
        .map((a) => `${a.asAny.identifier}@${a.asAny.version}`)
        .sort();
      expect(versions).to.deep.equal(["0x1@2", "0x2@1"]);

      // A flush forgets the keys, so a later insert with the same key adds a row.
      importer.queueUntrackedElementAspectInsert(
        esa("0x1", "3"),
        undefined,
        "a"
      );
      importer.flushElementAspectWritesSync();
      expect(
        db.elements.getAspects(
          IModel.rootSubjectId,
          "BisCore:ExternalSourceAspect"
        ).length
      ).to.equal(3);
      editTxn.end("abandon");
    } finally {
      db.close();
    }
  });

  it("discards queued writes", () => {
    const db = createDb("QueuedDiscard");
    try {
      const editTxn = new EditTxn(db, "discard");
      editTxn.start();
      const importer = new IModelImporter(editTxn, {
        bulkAspectWrites: "batch",
      });
      let assigned: Id64String | undefined;
      importer.queueUntrackedElementAspectInsert(
        {
          classFullName: "BisCore:ExternalSourceAspect",
          element: { id: IModel.rootSubjectId },
        },
        (id) => (assigned = id)
      );
      importer.discardElementAspectWrites();
      expect(importer.flushElementAspectWritesSync()).to.equal(0);
      expect(assigned).to.be.undefined;
      expect(
        db.elements.getAspects(IModel.rootSubjectId).length,
        "nothing should be written"
      ).to.equal(0);
      editTxn.end("abandon");
    } finally {
      db.close();
    }
  });
});
