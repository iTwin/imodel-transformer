/*
 * Build a synthetic dataset with HubMock so the harness can be validated without Hub credentials.
 * Usage: node prepare/dist/prepare/src/synthetic.js --out data/synthetic-20k [--elements 20000] [--name synthetic-20k]
 *   [--profile balanced|large-base|deletion-heavy|update-heavy] [--guidless-ratio 0.2]
 *
 * Timeline: #1 schema, #2 base content (base), then the profile's changesets (the last one is head).
 */
import * as fs from "node:fs";
import * as path from "node:path";
import { parseArgs } from "node:util";
import {
  BriefcaseDb,
  BriefcaseManager,
  IModelDb,
  IModelHost,
  PhysicalModel,
  SpatialCategory,
} from "@itwin/core-backend";
import { HubMock } from "@itwin/core-backend/lib/cjs/HubMock";
import { Guid, Id64String } from "@itwin/core-bentley";
import {
  Code,
  CodeScopeSpec,
  ElementAspectProps,
  GeometryStreamBuilder,
  GeometryStreamProps,
  IModel,
  PhysicalElementProps,
  RelationshipProps,
} from "@itwin/core-common";
import { Box, Point3d, Vector3d, YawPitchRollAngles } from "@itwin/core-geometry";
import { freezeDataset } from "./freeze";

const schemaXml = `<?xml version="1.0" encoding="UTF-8"?>
<ECSchema schemaName="PerfTest" alias="pt" version="01.00.00" xmlns="http://www.bentley.com/schemas/Bentley.ECXML.3.2">
  <ECSchemaReference name="BisCore" version="01.00.00" alias="bis"/>
  <ECEntityClass typeName="Widget">
    <BaseClass>bis:PhysicalElement</BaseClass>
    <ECProperty propertyName="Tag" typeName="string"/>
    <ECProperty propertyName="Weight" typeName="double"/>
    <ECProperty propertyName="Revision" typeName="int"/>
  </ECEntityClass>
  <ECEntityClass typeName="WidgetNote">
    <BaseClass>bis:ElementMultiAspect</BaseClass>
    <ECProperty propertyName="Note" typeName="string"/>
  </ECEntityClass>
  <ECRelationshipClass typeName="WidgetFeedsWidget" strength="referencing" modifier="None">
    <BaseClass>bis:ElementRefersToElements</BaseClass>
    <Source multiplicity="(0..*)" roleLabel="feeds" polymorphic="true"><Class class="Widget"/></Source>
    <Target multiplicity="(0..*)" roleLabel="is fed by" polymorphic="true"><Class class="Widget"/></Target>
    <ECProperty propertyName="Rate" typeName="double"/>
  </ECRelationshipClass>
</ECSchema>`;

function box(size: number): GeometryStreamProps {
  const builder = new GeometryStreamBuilder();
  const b = Box.createDgnBox(
    Point3d.createZero(), Vector3d.unitX(), Vector3d.unitY(), new Point3d(0, 0, size),
    size, size, size, size, true
  );
  if (!b) throw new Error("box");
  builder.appendGeometry(b);
  return builder.geometryStream;
}

/** Deterministic PRNG so the same arguments always produce the same content. */
function rng(seed: number) {
  let s = seed >>> 0;
  return () => {
    s = (s + 0x6d2b79f5) >>> 0;
    let t = s;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

interface Context {
  db: BriefcaseDb;
  modelId: Id64String;
  categoryId: Id64String;
  codeSpecId: Id64String;
  random: () => number;
  /** Fraction of widgets inserted without a federation GUID. */
  guidlessRatio: number;
  next: number;
}

function insertWidget(ctx: Context, parentId?: Id64String): Id64String {
  const n = ctx.next++;
  const r = ctx.random();
  const props: PhysicalElementProps & { tag: string; weight: number; revision: number } = {
    classFullName: "PerfTest:Widget",
    model: ctx.modelId,
    category: ctx.categoryId,
    code: r < 0.5
      ? new Code({ spec: ctx.codeSpecId, scope: ctx.modelId, value: `W-${n}` })
      : Code.createEmpty(),
    userLabel: `Widget ${n}`,
    // GUID-less widgets make provenance fall back to ExternalSourceAspects; `r` is drawn either way so the
    // rest of the dataset is identical for every ratio.
    federationGuid: r >= 1 - ctx.guidlessRatio ? Guid.empty : undefined,
    placement: {
      origin: Point3d.create(n % 1000, Math.floor(n / 1000), 0),
      angles: YawPitchRollAngles.createDegrees(n % 360, 0, 0),
    },
    geom: box(1 + (n % 5)),
    tag: `tag-${n % 97}`,
    weight: r * 100,
    revision: 0,
    ...(parentId
      ? { parent: { id: parentId, relClassName: "BisCore:PhysicalElementAssemblesElements" } }
      : {}),
  };
  const id = ctx.db.elements.insertElement(props);
  if (ctx.random() < 0.3) {
    const aspect: ElementAspectProps & { note: string } = {
      classFullName: "PerfTest:WidgetNote",
      element: { id, relClassName: "BisCore:ElementOwnsMultiAspects" },
      note: `note for ${n}`,
    };
    ctx.db.elements.insertAspect(aspect);
  }
  return id;
}

function linkWidgets(ctx: Context, ids: readonly Id64String[], ratio: number): Id64String[] {
  const rels: Id64String[] = [];
  for (let i = 1; i < ids.length; ++i) {
    if (ctx.random() >= ratio) continue;
    const props: RelationshipProps & { rate: number } = {
      classFullName: "PerfTest:WidgetFeedsWidget",
      sourceId: ids[i - 1],
      targetId: ids[i],
      rate: ctx.random(),
    };
    rels.push(ctx.db.relationships.insertInstance(props));
  }
  return rels;
}

/** Insert `count` widgets; every 10th starts an assembly of 3 children. Returns top-level leaf ids and all ids. */
function insertWidgets(ctx: Context, count: number) {
  const all: Id64String[] = [];
  const leaves: Id64String[] = [];
  while (all.length < count) {
    const id = insertWidget(ctx);
    all.push(id);
    if (all.length % 10 === 0) {
      for (let c = 0; c < 3 && all.length < count; ++c) all.push(insertWidget(ctx, id));
    } else {
      leaves.push(id);
    }
  }
  return { all, leaves };
}

type BaseContent = ReturnType<typeof insertWidgets>;

function updateWidget(ctx: Context, id: Id64String): void {
  const element = ctx.db.elements.getElementProps<PhysicalElementProps & { revision: number }>(id);
  ctx.db.elements.updateElement({
    ...element,
    userLabel: `${element.userLabel} (rev)`,
    revision: (element.revision ?? 0) + 1,
    placement: {
      ...element.placement!,
      origin: Point3d.fromJSON(element.placement!.origin).plus(Vector3d.create(0, 0, 1)),
    },
  } as PhysicalElementProps);
}

/**
 * Change profiles pushed after the base changeset. Each returns the dataset description.
 * They mirror the shapes of the quick performance suite's incremental fixtures.
 */
const profiles: Record<string, (ctx: Context, base: BaseContent, baseRels: Id64String[]) => Promise<string>> = {
  async balanced(ctx, base, baseRels) {
    const inserted = insertWidgets(ctx, Math.round(base.all.length * 0.1));
    linkWidgets(ctx, [base.leaves.at(-1)!, ...inserted.all], 0.5);
    await push(ctx.db, "insert 10%");
    for (const id of base.all.filter(() => ctx.random() < 0.1)) updateWidget(ctx, id);
    await push(ctx.db, "update 10%");
    const toDelete = base.leaves.filter(() => ctx.random() < 0.05);
    for (const id of toDelete) ctx.db.elements.deleteElement(id);
    for (const relId of baseRels.filter(() => ctx.random() < 0.05)) {
      const rel = ctx.db.relationships.tryGetInstanceProps("PerfTest:WidgetFeedsWidget", relId);
      if (rel) ctx.db.relationships.deleteInstance(rel);
    }
    await push(ctx.db, "delete 5% widgets and some relationships");
    return "+10% inserts, 10% updates, 5% deletes over 3 changesets";
  },

  // Incremental cost should follow the delta, not the base size.
  async "large-base"(ctx, base) {
    const delta = Math.max(1, Math.round(base.all.length * 0.0005));
    insertWidgets(ctx, delta);
    await push(ctx.db, `insert ${delta}`);
    const stride = Math.floor(base.all.length / delta);
    for (let i = 0; i < delta; ++i) updateWidget(ctx, base.all[i * stride]);
    await push(ctx.db, `update ${delta}`);
    return `tiny delta (${delta} inserts, ${delta} updates) over 2 changesets`;
  },

  async "deletion-heavy"(ctx, base) {
    const toDelete = base.leaves.filter(() => ctx.random() < 0.9);
    for (const id of toDelete) ctx.db.elements.deleteElement(id);
    await push(ctx.db, `delete ${toDelete.length} widgets`);
    return `${toDelete.length} widget deletes (90% of leaves) in 1 changeset`;
  },

  // The same elements change in several changesets, so the transformer must merge repeated changes.
  async "update-heavy"(ctx, base) {
    const inserted = insertWidgets(ctx, Math.round(base.all.length * 0.02)).all;
    await push(ctx.db, "insert 2%");
    const updated = base.all.filter(() => ctx.random() < 0.15);
    for (let round = 1; round <= 3; ++round) {
      for (const id of [...updated, ...inserted]) updateWidget(ctx, id);
      if (round === 3) for (const id of inserted.filter((_, i) => i % 2 === 0)) ctx.db.elements.deleteElement(id);
      await push(ctx.db, `update round ${round}`);
    }
    return "2% inserts, then 15% of the base plus the inserts updated in 3 changesets; half the inserts deleted at the end";
  },
};

async function push(db: BriefcaseDb, description: string) {
  db.saveChanges(description);
  await db.pushChanges({ description, accessToken: "" });
  console.log(`  pushed #${db.changeset.index}: ${description}`);
}

async function main() {
  const { values } = parseArgs({
    options: {
      out: { type: "string" },
      elements: { type: "string", default: "20000" },
      name: { type: "string" },
      seed: { type: "string", default: "1" },
      "guidless-ratio": { type: "string", default: "0.2" },
      profile: { type: "string", default: "balanced" },
    },
  });
  const guidlessRatio = Number(values["guidless-ratio"]);
  if (!(guidlessRatio >= 0 && guidlessRatio <= 1)) throw new Error("--guidless-ratio must be between 0 and 1");
  if (!values.out) throw new Error("--out is required");
  const profile = values.profile;
  if (!(profile in profiles)) throw new Error(`--profile must be one of ${Object.keys(profiles).join(", ")}`);
  const outDir = path.resolve(values.out);
  const elementCount = Number(values.elements);
  const name = values.name ?? path.basename(outDir);
  const workDir = `${outDir}.work`;
  fs.rmSync(workDir, { recursive: true, force: true });
  fs.mkdirSync(workDir, { recursive: true });

  await IModelHost.startup({ cacheDir: path.join(workDir, "cache") });
  HubMock.startup("synthetic", path.join(workDir, "hub"));
  let db: BriefcaseDb | undefined;
  try {
    const iTwinId = HubMock.iTwinId;
    const iModelId = await IModelHost.hubAccess.createNewIModel({
      iTwinId,
      iModelName: name,
      noLocks: true,
      accessToken: "",
    });
    const props = await BriefcaseManager.downloadBriefcase({ accessToken: "", iTwinId, iModelId });
    db = await BriefcaseDb.open({ fileName: props.fileName });

    console.log(`Building ${name} with ${elementCount} widgets`);
    await db.importSchemaStrings([schemaXml]);
    await push(db, "import PerfTest schema");

    const ctx: Context = {
      db,
      modelId: PhysicalModel.insert(db, IModel.rootSubjectId, "Widgets"),
      categoryId: SpatialCategory.insert(db, IModelDb.dictionaryId, "Widgets", {}),
      codeSpecId: db.codeSpecs.insert("PerfTest:Widget", CodeScopeSpec.Type.Model),
      random: rng(Number(values.seed)),
      guidlessRatio,
      next: 0,
    };
    const base = insertWidgets(ctx, elementCount);
    const baseRels = linkWidgets(ctx, base.all, 0.5);
    await push(db, "base content");
    const baseIndex = db.changeset.index!;

    const description = await profiles[profile](ctx, base, baseRels);
    const headIndex = db.changeset.index!;
    db.close();
    db = undefined;

    await freezeDataset({
      accessToken: "",
      iTwinId,
      iModelId,
      baseIndex,
      headIndex,
      outDir,
      name,
      description: `Synthetic HubMock dataset (${profile}): ${elementCount} widgets (+assemblies, aspects, references), ${Math.round(guidlessRatio * 100)}% without federation GUIDs; then ${description}`,
      origin: "synthetic",
    });
  } finally {
    db?.close();
    HubMock.shutdown();
    await IModelHost.shutdown();
    fs.rmSync(workDir, { recursive: true, force: true });
  }
}

main().catch((error: unknown) => {
  console.error(error);
  process.exitCode = 1;
});
