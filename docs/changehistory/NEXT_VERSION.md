# Next release notes

## Unchanged ElementAspects are no longer rewritten

Full, change, and subset transforms no longer delete and reinsert every replaceable ElementAspect of each accepted owner. The importer reconciles each owner's target aspects with its source aspects:

- Target aspects whose properties match a source aspect of the same class on the same owner are kept. Multi-aspects match in any order, so removing, adding, or reordering source multi-aspects doesn't rewrite the others.
- Changed unique aspects and changed `ExternalSourceAspect`s are updated in place and keep their IDs.
- Other changed multi-aspects have no identity to pair them by, so they're replaced and get new IDs. This avoids moving values between aspects of a class with a unique index.
- Target aspects with no source counterpart are deleted, including aspects removed from the source and aspect classes that became empty for an owner.

A rerun with no source changes writes no aspects, and unchanged aspects keep their target IDs, except:

- A unique aspect or `ExternalSourceAspect` with a value for a property only the target schema has is updated on every rerun. It keeps its ID and that value.
- Any other multi-aspect with such a value is replaced once, which drops the value.
- Aspects that a source schema change moves to another class get new target IDs once.

When elements from two source iModels map to the same target element, such as a `SpatialCategory` matched by its code, each transformation reconciles that element's aspects against its own source's aspects only. A full transform from one source therefore deletes the aspects the other source added, and a source with no aspects on that element deletes all of them except aspects of excluded classes and the current target scope's provenance. Provenance that another target scope wrote on that element is also deleted, as before this release. Change processing does the same when the changes include that source element or its aspects.

`IModelImporter.onInsertElementAspect`, `onUpdateElementAspect`, and `onDeleteElementAspect` now run only for actual inserts, updates, and deletes. Code that counted these hooks during a rerun will see fewer calls.

`IModelImporter.importElementUniqueAspect` and `importElementMultiAspects` now match existing target aspects of the exact class only, and `importElementMultiAspects` replaces changed multi-aspects, other than `ExternalSourceAspect`s, instead of updating them by position. Code that calls them directly may see different results; see [Direct `IModelImporter` aspect calls](#direct-imodelimporter-aspect-calls).

See [Processing ElementAspects](../learning/transformer/element-aspect-processing.md) for details.

## Bulk ElementAspect writes

This version requires iTwin.js 5.16 peer dependencies (`^5.16.0`), because it uses the bulk ElementAspect APIs added in 5.16.

`IModelImporter` now batches ElementAspect writes with the bulk `EditTxn.insertAspects`, `updateAspects`, and `deleteAspects` APIs added in `@itwin/core-backend` 5.16. The inserts, updates, and deletes that reconciliation decides on, cleanup's deletes, and transformer provenance `ExternalSourceAspect` writes are queued while the exporter processes a batch of owner elements, then written with one call per operation. Each call updates every owner element in it once, instead of once per aspect. A write makes up to three calls (deletes, then updates, then inserts), so an owner with more than one kind of aspect change receives one `Element.onUpdated` callback per kind, and more if the queue is written early, for example before the importer deletes elements. Updates are incremental, so properties that the transformer does not set, such as provenance `jsonProperties` and checksums, are kept.

Subclasses that override `IModelImporter.onInsertElementAspect`, `onUpdateElementAspect`, or `onDeleteElementAspect` keep the per-aspect behavior so their overrides still see every aspect. See [Bulk writes](../learning/transformer/element-aspect-processing.md#bulk-writes).

## Required-reference import moved into `IModelTransformer.onExportElement`

The `@internal` `IModelExportHandler.preExportElement` hook has been removed. `IModelExporter` now calls only `onExportElement` for each accepted element. `IModelTransformer.onExportElement` imports any required references (such as a category, parent, or model) that are not yet mapped in the target before it transforms the element, which is the work `preExportElement` used to do.

`IModelTransformer` subclasses that override `onExportElement` must call `super.onExportElement` to keep required-reference import. All in-repo overrides already do. Custom `IModelExportHandler` implementations that overrode `preExportElement` should move that logic into `onExportElement`.

## Breaking change: `wasSourceIModelCopiedToTarget` removed

`IModelTransformOptions.wasSourceIModelCopiedToTarget` has been removed. [initializeBranchProvenance]($transformer) is now the only way to set up a branch that was created as a copy of its master.

The option ran a full transformation that mapped every element to itself without importing it, inserted provenance, and recorded the master-to-branch relationship in a scope `ExternalSourceAspect`. `initializeBranchProvenance` inserted the element provenance but not the scope aspect, so a synchronization right after it threw `SynchronizationTypeNotDetermined`. Now `initializeBranchProvenance`:

- Inserts the scope `ExternalSourceAspect` on the target scope element. It records the master's current changeset as the synchronization version and the branch's current changeset as the reverse synchronization version. When both iModels are briefcases, it also records the branch's next changeset as pending, so the first reverse synchronization skips the initialization changes. Push the initialization as a single changeset before any other branch edit.
- Accepts an optional `targetScopeElementId`. When you pass one, it doesn't insert the `RepositoryLink` and `ExternalSource`, and it scopes provenance to the element you pass. It throws `ITwinError` with key `ProvenanceScopeConflict` if that element already has scope provenance for the root subject. In that case, `masterExternalSourceId` and `masterRepositoryLinkId` in the result are `undefined`.
- Uses a different default Target Scope Element than the removed option. Without `targetScopeElementId`, the removed option and `IModelTransformer` scope provenance to the branch's root subject, but `initializeBranchProvenance` inserts a `RepositoryLink` and `ExternalSource` for the master and scopes provenance to the `ExternalSource`. To keep root-subject scoping, pass `targetScopeElementId: IModel.rootSubjectId`. Otherwise, pass the returned `targetScopeElementId` to every later synchronization.
- Uses the master's iModel id as the inserted `RepositoryLink`'s code value instead of `"example-code-value"`. Code that looked up the `RepositoryLink` by `"example-code-value"` should look it up by the master's iModel id, or store the returned `masterRepositoryLinkId`.
- Abandons its provenance changes and ends its `EditTxn` if it throws after starting it. With `createFedGuidsForMaster`, FederationGuids added to the master and branch are saved before that `EditTxn` starts and remain if a later step throws.
- Throws, before changing either iModel, if the `targetScopeElementId` you pass doesn't exist in the branch.
- Throws `ITwinError` with key `ChangesetIndexUnavailable`, before changing either iModel, when both iModels are briefcases and either changeset index is unknown.

Element provenance follows `initializeBranchProvenance`, not `forceExternalSourceAspectProvenance`. It inserts `ExternalSourceAspect`s only for elements and relationships whose provenance can't come from federation guids. The removed option inserted them for every element when `forceExternalSourceAspectProvenance` was set. Later synchronizations with `forceExternalSourceAspectProvenance` still insert aspects for the elements they process.

To migrate, replace the transformation with `initializeBranchProvenance` and push the branch:

**Before:**

```ts
const editTxn = new EditTxn(branchDb, "initialize branch");
editTxn.start();
const transformer = new IModelTransformer(
  { source: masterDb, target: editTxn },
  { wasSourceIModelCopiedToTarget: true, targetScopeElementId }
);
await transformer.process();
transformer.dispose();
editTxn.end();
await branchDb.pushChanges({ description: "initialize branch" });
```

**After:**

```ts
await initializeBranchProvenance({
  master: masterDb,
  branch: branchDb,
  // Omit to insert a RepositoryLink and ExternalSource for the master and scope provenance to the ExternalSource.
  // The removed option used the root subject when targetScopeElementId was omitted; pass IModel.rootSubjectId to keep that.
  targetScopeElementId,
});
await branchDb.pushChanges({ description: "initialize branch" });
```

Pass the same `targetScopeElementId`, or the one `initializeBranchProvenance` returns, to later synchronizations. Don't start an `EditTxn` on the branch before calling `initializeBranchProvenance`. To create a filtered branch instead of a copy, run a full transformation from the master into an empty branch iModel; that path is unchanged.

## Breaking change: ESM-only package

`@itwin/imodel-transformer` now publishes only ES modules. The `lib/cjs` output has been removed, and `lib/` contains the ESM JavaScript and declarations. The package root and `@itwin/imodel-transformer/schema-processing` remain the supported entry points.

CommonJS applications do not need to convert to ESM. The supported Node.js versions (`^22.12.0 || ^24.18.0`) load ES modules synchronously through `require()`, so `require("@itwin/imodel-transformer")` and CommonJS output compiled by TypeScript continue to work.

To migrate:

- Replace imports from `@itwin/imodel-transformer/lib/cjs/*` with imports from the package root or `@itwin/imodel-transformer/schema-processing`.
- If a TypeScript project compiles to CommonJS with `module` set to `node16` or `node18`, change it to `node20` or `nodenext`. Those older settings reject `require()` of ES modules with TS1479. `nodenext` allows it starting with TypeScript 5.8, and `node20` requires TypeScript 5.9 or later. Projects using `module: commonjs` are unaffected.
- Node.js 22.12.x prints a one-time `ExperimentalWarning` when a CommonJS module calls `require()` on an ES module. Node.js 22.13 and later do not print it.
- Test runners and bundlers that implement their own module loader instead of Node's may not support `require()` of ES modules. Configure them to load ESM.

## Breaking change: requires iTwin.js 5.16

`@itwin/imodel-transformer` now requires iTwin.js 5.16.0 or later. All `@itwin/core-*` and `@itwin/ecschema-*` peer dependencies changed from `^5.15.0` to `^5.16.0`.

To migrate, upgrade all of your application's `@itwin/core-*` and `@itwin/ecschema-*` packages together to the same 5.16.0 or later version.

## Recommended `IModelHost` configuration

With the supported `@itwin/core-backend` versions, transformations currently run faster when the thinned native instance workflow is disabled. The transformer cannot configure `IModelHost` for you, so set `disableThinnedNativeInstanceWorkflow` when your application starts the host:

```ts
await IModelHost.startup({
  // ...other options
  disableThinnedNativeInstanceWorkflow: true,
});
```

The option only changes how `getElement()`, `getModel()`, and `getAspect()` read entities. It does not change transformer behavior. The repository's performance suites and test app now use this setting. The transformer's unit tests still use the default so the default read path stays covered.

## Context-based provenance resolution for incremental deletions

`IModelTransformer.process()` now resolves guidless incremental element
deletions from its transformation context, which is populated from matching
federation GUIDs and current-scope element provenance before changes are
processed. This removes the additional per-deletion provenance query while
preserving changeset order, recreation handling, federation-GUID-first
resolution, scope isolation, relationship deletion behavior, and database
error propagation.

ElementAspect deletions, identified by their ECClass, no longer enter element
deletion handling. Aspects are synchronized through their owning elements, and
their IDs are not element IDs, so looking them up as element deletions only
added work and could match an unrelated element with the same numeric ID.

Deletion processing now also honors a valid context remap supplied by
`addCustomChanges()` after provenance initialization. A conflicting remap made
before `process()` can still be replaced while the context is initialized from
the current scope. Context mappings are not target-existence checks, so custom
remaps must identify a valid target element. If duplicate current-scope element
provenance exists for one source identifier, the earliest
`ExternalSourceAspect` remains authoritative.

## Set-based element hierarchy traversal in full exports

`IModelExporter` now discovers element hierarchies during full exports (`exportAll()`, `exportModelContents()`, `exportChildElements()`) with a single streamed recursive ECSQL query per traversal root instead of one `queryChildren()` round trip per visited element. Observable export behavior is unchanged for root order, sibling order (ECInstanceId ascending), depth-first pre-order, element filtering, subtree suppression, and exporter callbacks. The streamed loop yields while consuming every result row, including descendants skipped inside rejected subtrees, so large exports remain responsive.

Changes-mode exports can use the separate sparse changed-element traversal described below. The legacy per-element path remains the fallback for incompatible cases, including subclasses that override `exportElement` or `exportChildElements`, so subclass dispatch semantics are preserved.

The streamed traversal relies on SQLite's documented recursive-CTE queue behavior — an `ORDER BY` inside the recursive member turns the queue into a priority queue, yielding depth-first pre-order — via ECSQL `WITH RECURSIVE`, which is supported across the package's supported `@itwin/core-backend` range. Exporter-level traversal tests exercise the resulting order through the production query.

## Faster element traversal during change processing

`IModelExporter.exportChanges()` now finds elements marked as inserted or updated, elements excluded by ID, and the parents needed to reach them in one query. It visits only those paths instead of checking every element in each changed model. `IModelTransformer.process()` uses the same behavior when `argsForProcessChanges` is set. This reduces traversal work when changes affect a small part of a large iModel. Model discovery and other export phases are unchanged.

Existing export callbacks keep the same arguments and parent-before-child order. Unchanged ancestors are not exported. When the exporter reaches a changed element, it calls `shouldExportElement` once for each unchanged ancestor that has not been checked yet, starting at the top. If an ancestor is rejected, `onSkipElement` is called for it and its descendants are skipped, as in a full export. Unchanged elements excluded by ID still trigger `onSkipElement`, and modeled elements continue through the existing model filters. Custom `IModelExporter` subclasses that override `exportElement` or `exportChildElements` use the previous traversal so those overrides continue to receive every element.

A changed element can require an unchanged element that has no mapping in the target, such as its category. `IModelTransformer` does not insert unchanged elements, so it now throws `ITwinError` with key `DependencyMappingMissing` when it cannot map one. Previously, a required parent that was missing from the target could make change processing recurse until the process ran out of memory. Full transforms such as `processAll()` and change processing also throw this error when an accepted element requires an element that the filter rejects, directly or through an ancestor. Previously, native cloning copied such a category into the target anyway, with a new FederationGuid. A filter that accepts elements must now also accept their categories. See [Filtering and required elements](../learning/transformer/index.md#filtering-and-required-elements) for when this error occurs and how to fix it.

See [Incremental exports](../learning/transformer/index.md#incremental-exports) for callback and customization details.

## Batched relationship export with endpoint FederationGuids

`IModelExporter` now reads relationships in batches. The same query reads the FederationGuids of each relationship's source and target elements. The exporter passes each relationship to `IModelExportHandler.onExportRelationships(relationships)` as an `ExportedRelationship`, `{ relationship, isUpdate, endpointFedGuids? }`. `endpointFedGuids` is a `RelationshipEndpointFederationGuids` object, `{ source?, target? }`. The exporter always supplies this object. A missing `source` or `target` property means that endpoint element has no FederationGuid. `IModelTransformer.onExportRelationships` uses the object to decide whether a relationship needs an `ExternalSourceAspect`, so it no longer looks up both endpoints for every relationship.

If an item has no `endpointFedGuids`, `IModelTransformer` looks up both FederationGuids as before. Overrides that build new items without `endpointFedGuids` keep their previous provenance output and performance, but don't get the speedup.

### Getting the best relationship export performance

For the speedup, an `onExportRelationships` override must pass each item's `endpointFedGuids` to `super`. Passing the received array unchanged does this:

```ts
public override async onExportRelationships(
  relationships: ReadonlyArray<ExportedRelationship>
): Promise<void> {
  // custom logic
  return super.onExportRelationships(relationships);
}
```

Overrides of `IModelExporter.exportRelationshipInstances` should also keep `endpointFedGuids` on the items they pass to `super`. Code that calls `IModelTransformer.onExportRelationships` directly can pass the FederationGuids it already has. A missing property means that endpoint has none. For example, `{ source: sourceDb.elements.getFederationGuidFromId(rel.sourceId), target: sourceDb.elements.getFederationGuidFromId(rel.targetId) }`.

## Overridable change collection

`IModelTransformer` now reads source changes through the protected, beta `collectChanges(ranges, changedInstanceIds)` method. Override it to supply changed instance IDs and deletion records from another source, such as a precomputed cache, instead of downloading and reading changesets. An override can pass the ranges it can't cover to `super.collectChanges()`. `ChangedInstanceIds.addChangeRecord()` adds a change from its instance ID, class ID, operation, and, for an aspect, owning element ID. See [Supplying source changes](../learning/transformer/change-scanning.md) for the contract and an example.

Deletions are now processed in batches of one changeset range instead of one changeset. This fixes a reverse synchronization case. Suppose branch element B is a copy of master element M, and B has no `FederationGuid`, so the only link between them is a provenance aspect on B that stores M's ID. When a reverse synchronization processes B's deletion, it deletes M. If one branch changeset deletes the aspect and a later one deletes B, the transformer previously couldn't find M when it processed B's deletion, so M stayed in the master iModel. Both changesets are now in the same batch, so the transformer reads M's ID from the deleted aspect's record and deletes M. See [Deletion batches](../learning/transformer/change-scanning.md#deletion-batches).

## Breaking change: batched incremental element deletion

Incremental synchronization now deletes elements in one batch. `IModelExporter.exportChanges()` passes all deleted source IDs to `IModelExportHandler.onDeleteElements()`, `IModelTransformer` maps them to target IDs, and `IModelImporter.deleteElements()` deletes the target elements through the native bulk-delete API. Children, sub-model contents, and elements whose code is scoped by a deleted element are still deleted with it.

These callbacks have been removed:

- `IModelExportHandler.onDeleteElement()`
- `IModelTransformer.onDeleteElement()`
- the protected `IModelImporter.onDeleteElement()` hook

Move per-element logic to `onDeleteElements(elementIds: ReadonlySet<Id64String>)`, which receives every deleted ID:

```ts
public override async onDeleteElements(
  sourceElementIds: ReadonlySet<Id64String>
): Promise<void> {
  for (const sourceElementId of sourceElementIds)
    this.recordDeletion(sourceElementId);
  await super.onDeleteElements(sourceElementIds);
}
```

A custom importer's override receives target IDs. `super.onDeleteElements()` does the deletion, so finish any work that reads the elements before calling it:

```ts
protected override async onDeleteElements(
  targetElementIds: ReadonlySet<Id64String>
): Promise<void> {
  for (const targetElementId of targetElementIds)
    this.insertDeleteAuditRecord(targetElementId);
  await super.onDeleteElements(targetElementIds);
}
```

Calls to the public `IModelImporter.deleteElement(elementId)` don't need to change.

If an element outside the batch still uses an element in it through a reference that the importer checks, such as its category, its code scope, or a view definition's display style, the importer keeps the used element, the elements it needs, and the elements that contain it, deletes the rest, and logs a warning listing up to ten kept elements. Later syncs don't try to delete kept elements again. Per-element deletion also kept definitions that were still in use, but without a warning.

If core refuses to delete an element because of a use that the importer doesn't check in advance, for example because geometry outside the batch places a geometry part in it, the importer keeps the refused element and the requested elements that contain it, deletes the rest, and logs a warning that lists them with the reason core gave.

If a native deletion call fails for another reason, such as a database error, `IModelImporter.deleteElements()` throws an `ElementBulkDeleteError` with scope `IModelTransformerErrorScope` and key `IModelTransformerError.ElementBulkDeleteFailed`. Its `status`, `sqlDeleteStatus`, and `failedIds` describe the failed call. Deletions from that call and earlier ones are still pending in the caller's target transaction, so abandon the transaction before fixing the dependency and retrying.

See [Deleting elements](../learning/transformer/element-deletion.md) for details and an error-handling example.

Batched deletion is 8 to 10 times faster than per-element deletion. A batch that deletes both a category and elements that use it takes two native calls, because core refuses to delete a category still used by an element in the same call. Together with the reference checks, that costs 14% to 20% compared with one unchecked call, which throws and leaves the categories behind. Other batches cost 3% to 7% more. These medians come from interleaved runs of `IModelImporter` deletion on core-backend 5.13.0 with 100,000 physical elements and 100 spatial categories, measured before later planning changes that add about 40 ms to a batch like this:

| Requested elements              | Per-element deletion (2.0.0-dev.50)       | One native call without reference checks      | Batched deletion with reference checks |
| ------------------------------- | ----------------------------------------- | --------------------------------------------- | -------------------------------------- |
| Elements, then their categories | 19.4 s                                    | 1.96 s, throws, and the 100 categories remain | 2.35 s                                 |
| Categories, then their elements | 19.3 s, silently keeps all 100 categories | 1.91 s, throws, and the 100 categories remain | 2.18 s                                 |
| Elements only                   | 21.0 s                                    | 1.97 s                                        | 2.03 s                                 |

## Breaking change: batched relationship import and deletion

Relationships are now imported and deleted in batches. `IModelExporter` passes each page of up to 1,000 relationships to `IModelExportHandler.onExportRelationships()` and passes every deleted relationship ID to `IModelExportHandler.onDeleteRelationships()` in one call. `IModelImporter.importRelationships()` finds the existing target relationships for each class with one `Relationships.queryInstances` call instead of one `tryGetInstance` call per relationship. `IModelImporter.deleteRelationships()` deletes the target relationships with one `EditTxn.deleteRelationships` call.

This requires an `@itwin/core-backend` version that provides `Relationships.queryInstances` and `Relationships.queryInstancesProps`.

`IModelExportHandler.shouldExportRelationship()` and relationship class exclusions are still checked for each relationship, before the batch is passed on.

These APIs have been removed:

| Removed                                                                        | Replacement                                                                 |
| ------------------------------------------------------------------------------ | --------------------------------------------------------------------------- |
| `IModelExportHandler.onExportRelationship(relationship, isUpdate, fgs?)`       | `onExportRelationships(relationships: ReadonlyArray<ExportedRelationship>)` |
| `IModelExportHandler.onDeleteRelationship(relInstanceId)`                      | `onDeleteRelationships(relInstanceIds: ReadonlySet<Id64String>)`            |
| `IModelTransformer.onExportRelationship(...)`                                  | `IModelTransformer.onExportRelationships(...)`                              |
| `IModelTransformer.onDeleteRelationship(...)`                                  | `IModelTransformer.onDeleteRelationships(...)`                              |
| `IModelImporter.importRelationship(props)`                                     | `importRelationships(props: ReadonlyArray<RelationshipProps>)`              |
| `IModelImporter.deleteRelationship(props)`                                     | `deleteRelationships(props: ReadonlyArray<RelationshipPropsForDelete>)`     |
| the protected `IModelImporter.onDeleteRelationship(props)` hook                | the protected `onDeleteRelationships(props)` hook                           |
| the protected `IModelExporter.exportRelationshipInstance(rel, isUpdate, fgs?)` | the protected `exportRelationshipInstances(relationships)`                  |

The transformer no longer calls overrides of the removed methods. A subclass that still defines one compiles without error unless the method is marked `override`, and its custom behavior is silently skipped. Rename each override to its replacement. To have the compiler flag overrides of removed methods, mark overrides with `override` and enable `noImplicitOverride` in `tsconfig.json`.

`importRelationships()` returns the target IDs in input order. An item with an invalid source or target ID gets `Id64.invalid`, as `importRelationship()` returned before.

Move per-relationship logic into a loop and pass the batch to `super`:

```ts
public override async onExportRelationships(
  relationships: ReadonlyArray<ExportedRelationship>
): Promise<void> {
  for (const { relationship } of relationships)
    this.recordExport(relationship.id);
  await super.onExportRelationships(relationships);
}

public override async onDeleteRelationships(
  sourceRelInstanceIds: ReadonlySet<Id64String>
): Promise<void> {
  for (const sourceRelInstanceId of sourceRelInstanceIds)
    this.recordDeletion(sourceRelInstanceId);
  await super.onDeleteRelationships(sourceRelInstanceIds);
}
```

A custom importer's `onDeleteRelationships` override receives target relationships. `super.onDeleteRelationships()` does the deletion, so finish any work that reads the relationships before calling it.

Calls to the old single-relationship methods can wrap the argument in an array, for example `await importer.importRelationships([props])` or `await importer.deleteRelationships([props])`.

## Schema-processing strategies

`IModelTransformer.processSchemas()` now accepts a `SchemaProcessingStrategy`. Calls without options use `NewerVersionSchemaImportStrategy`, which preserves the existing newer-version selection and schema hooks. `DynamicSchemaUnionStrategy`, imported from `@itwin/imodel-transformer/schema-processing`, is available for iModels that may contain different compatible additions to the same schema marked with `CoreCustomAttributes.DynamicSchema`. See [Schema processing in a transformation](../learning/transformer/schema-processing.md) for strategy selection, compatibility rules, extension points, and failure handling.

Package-owned schema conflicts and dependency cycles use `IModelTransformerErrorScope` with the `SchemaConflict` and `SchemaDependencyCycle` keys. Upstream and custom failures retain their original error contract.

`IModelExporter.enumerateSchemas()` is now the schema-discovery extension point used by both `exportSchemas()` and transformer schema processing. Overrides of `exportSchemas()` continue to affect direct exporter calls but no longer control transformer schema discovery.

Applications using the optional schema-processing subpath must provide compatible `@itwin/ecschema-editing` and `@itwin/ecschema-locaters` peer dependencies. The new package `exports` map exposes the root package, `schema-processing`, and `package.json`; undocumented deep imports are no longer supported.

## Breaking change: `IModelTransformer.context` exposes a supported transformation contract

`IModelTransformer.context` is now typed as `IModelTransformContext`. The interface supports target lookup, explicit mappings for elements, element aspects, element classes, and CodeSpecs, and SubCategory filtering. Cloning operations, source and target database access, native resource management, context persistence, and other `IModelCloneContext` implementation details are no longer accessible through the public property.

Continue to obtain the context from an `IModelTransformer`:

```ts
import type { IModelTransformContext } from "@itwin/imodel-transformer";

const context: IModelTransformContext = transformer.context;
const targetElementId = context.findTargetElementId(sourceElementId);
```

Tests should mock `IModelTransformContext` instead of constructing or stubbing `IModelCloneContext` directly.

## Breaking change: transformer errors now have stable identifiers

Errors detected and owned by `@itwin/imodel-transformer` now use `ITwinError` with scope `@itwin/imodel-transformer` and a key from `IModelTransformerError`. These errors previously used a mix of `IModelError` and plain `Error`.

| Previous type | `IModelTransformerError` keys                                                                                                                                                                                                                                                                                                                                                                                                                              |
| ------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `IModelError` | `ExportChangesRequiresBriefcase`, `InvalidModelId`, `TargetClassNotFound`, `ElementIdRequired`, `RelationshipIdRequired`, `InvalidSubCategory`, `GeolocationUnavailable`, `GeographicCoordinateSystemUnavailable`, `GeographicCoordinateSystemMismatch`, `DanglingReference`, `RootSubjectNotProcessable`, `ParentModelRequired`, `DependencyMappingMissing`, `ProvenanceSchemaUnsupported`, `ProvenanceScopeConflict`                                     |
| `Error`       | `SchemaLoadFailed`, `ExportHandlerNotRegistered`, `ChangedInstanceMetadataMissing`, `InvalidEntityReference`, `ImporterOptionMismatch`, `InvalidCode`, `ElementIdNotPreservable`, `SynchronizationRangeInvalid`, `EditTxnNotActive`, `ChangesetIndexUnavailable`, `RelationshipClassNotFound`, `SourceEditTxnRequired`, `SynchronizationVersionMissing`, `RelationshipProvenanceNotFound`, `SynchronizationTypeNotDetermined`, `DependencyVersionMismatch` |

`NoChangesets` is a new failure condition rather than a migration from an existing thrown error. It is covered separately below.

Consumers that check `instanceof IModelError`, inspect `errorNumber`, or compare an error message for a transformer-owned condition must switch to `ITwinError.isError`. Check both the exported `IModelTransformerErrorScope` and the expected enum member:

```ts
import { ITwinError } from "@itwin/core-bentley";
import {
  IModelTransformerError,
  IModelTransformerErrorScope,
} from "@itwin/imodel-transformer";

try {
  await transformer.process();
} catch (error) {
  if (
    ITwinError.isError(
      error,
      IModelTransformerErrorScope,
      IModelTransformerError.DanglingReference
    )
  ) {
    // Correct the source reference or choose a different policy before retrying.
    return;
  }
  throw error;
}
```

Errors originating from iTwin.js core, the backend, or the database retain their original type and status. When the transformer translates an upstream failure into a package-owned condition, the new error retains the upstream error as `cause`.

See [Error handling in imodel-transformer](../learning/transformer/error-handling.md) for the complete ownership and handling rules.

## Breaking change: `noProvenance` replaced by `enableProvenance`

`IModelTransformOptions.noProvenance` was removed. Use `IModelTransformOptions.enableProvenance` instead. It has the opposite meaning, so the option is no longer expressed as a negative. It defaults to `true`, so the transformer still records provenance unless you opt out.

| Before                 | After                      |
| ---------------------- | -------------------------- |
| `noProvenance: true`   | `enableProvenance: false`  |
| `noProvenance: false`  | `enableProvenance: true`   |
| `noProvenance` omitted | `enableProvenance` omitted |

```ts
const transformer = new IModelTransformer(
  { source: sourceDb, target: targetEditTxn },
  { enableProvenance: false }
);
```

## Breaking change: `danglingReferencesBehavior` defaults to `"ignore"`

`IModelTransformOptions.danglingReferencesBehavior` now defaults to `"ignore"` instead of `"reject"`. A source element that references an element that doesn't exist in the source no longer fails the transformation by default. As before with `"ignore"`, the transformer doesn't check the source for each unresolved reference.

To keep failing on dangling references with an `ITwinError` whose key is `IModelTransformerError.DanglingReference`, set the option explicitly:

```ts
const transformer = new IModelTransformer(
  { source: sourceDb, target: targetEditTxn },
  { danglingReferencesBehavior: "reject" }
);
```

## Breaking change: `exportChanges()` no longer falls back to `exportAll()`

`IModelExporter.exportChanges()` no longer calls `exportAll()` when the source briefcase has no changesets and no custom changes. It now throws an `ITwinError` with scope `@itwin/imodel-transformer` and key `no-changesets`. `IModelTransformer.process()` propagates this error when `argsForProcessChanges` is specified, before finalizing the transformation or updating its synchronization version.

This makes change processing predictable and prevents configuration errors from silently running a full export or completing an empty transformation. Briefcases with changesets, including changesets without relevant instance changes, and workflows that supply custom changes are unaffected.

If the source briefcase has no changesets and you intend to transform all content, call the explicit full-processing API instead. For `IModelTransformer`, omitting `argsForProcessChanges` makes `process()` call `processAll()` and transform all content; supplying it makes `process()` call `processChanges()` for incremental processing.

```ts
// Direct exporter usage
await exporter.exportAll();

// IModelTransformer usage: omit argsForProcessChanges
const transformer = new IModelTransformer({
  source: sourceDb,
  target: targetEditTxn,
});
await transformer.process();
```

## Breaking changes: EditTxn-based constructors

`IModelTransformer`, `IModelImporter`, and `TemplateModelCloner` constructors now require an explicit [`EditTxn`](https://www.itwinjs.org/reference/core-backend/imodels/edittxn/) from `@itwin/core-backend`from the target iModel. This aligns the transformer with the iTwin.js platform's move toward explicit edit transactions and eliminates the possibility of mismatched db/txn references.

For detailed usage patterns and lifecycle guidance, see the [EditTxn in Transformer learning doc](../learning/EditTxnInTransformer.md).

### `IModelTransformer`

The constructor now takes a single `IModelTransformArgs` object as its first argument, with an optional `IModelTransformOptions` second argument.

**Before:**

```ts
const transformer = new IModelTransformer(sourceDb, targetDb, options);
```

**After:**

```ts
const editTxn = new EditTxn(targetDb, "my transformation");
editTxn.start();
const transformer = new IModelTransformer(
  { source: sourceDb, target: editTxn },
  options
);
await transformer.process();
editTxn.end(); // saves changes; use end("abandon") to roll back
```

The `target` field accepts either:

- An `EditTxn` — the transformer creates a default `IModelImporter` internally (most common).
- A pre-configured `IModelImporter` — for custom import behavior.

The target `IModelDb` is derived from `editTxn.iModel` (or `importer.targetDb`).

#### Reverse sync

Reverse synchronization now requires a `sourceEditTxn` in `IModelTransformOptions`. Without it, the transformer throws at runtime.

**Before:**

```ts
// source = branch, target = master; reverse sync auto-detected from provenance
const transformer = new IModelTransformer(branchDb, masterDb, {
  argsForProcessChanges: {},
});
```

**After:**

```ts
// sourceEditTxn needed so provenance can be written back to the branch
const transformer = new IModelTransformer(
  { source: branchDb, target: masterEditTxn },
  { sourceEditTxn: branchEditTxn, argsForProcessChanges: {} }
);
```

### `IModelImporter`

The `targetDb` parameter has been removed. The importer now derives it from the `EditTxn`.

**Before:**

```ts
const importer = new IModelImporter(targetDb, options);
```

**After:**

```ts
const importer = new IModelImporter(editTxn, options);
// importer.targetDb === editTxn.iModel
```

A new public `editTxn` getter is also available on `IModelImporter`.

### `TemplateModelCloner`

Since template cloning is always an in-place operation (source and target are the same iModel), the constructor now only requires an `EditTxn`.

**Before:**

```ts
const cloner = new TemplateModelCloner(sourceDb);
```

**After:**

```ts
const editTxn = new EditTxn(db, "clone templates");
editTxn.start();
const cloner = new TemplateModelCloner(editTxn);
await cloner.placeTemplate3d(templateModelId, targetModelId, placement);
editTxn.end();
```

> **Note:** The previous optional `targetDb` parameter (which allowed cross-db cloning) has been removed. `TemplateModelCloner` now only supports in-place cloning within `editTxn.iModel`, which was always the documented intent. If you previously passed a separate `targetDb`, use `IModelTransformer` directly instead.

### `initializeBranchProvenance`

The function now uses an `EditTxn` internally, so do not start one for it. It also writes the scope provenance that `wasSourceIModelCopiedToTarget` used to write, and accepts an optional `targetScopeElementId`. See [Breaking change: `wasSourceIModelCopiedToTarget` removed](#breaking-change-wassourceimodelcopiedtotarget-removed).

```ts
await initializeBranchProvenance({ master, branch: branchDb });
```

## Breaking changes: `ChangedInstanceIds.addChange`

`ChangedInstanceIds.addChange` now accepts a
[`ChangeInstance`](https://www.itwinjs.org/reference/core-backend/ecdb/changeinstance/)
from the new iTwin.js changeset APIs instead of the deprecated
`ChangedECInstance`.

If you call `addChange` directly, use `ChangesetReader` and
`PartialChangeUnifier` to produce the input:

```ts
using reader = ChangesetReader.openFile({ db, fileName: changesetPath });
using unifier = new PartialChangeUnifier();

while (reader.step()) {
  unifier.appendFrom(reader);
}

for (const change of unifier.instances) {
  await changedInstanceIds.addChange(change);
}
```

The transformer uses the same reader and unifier to collect changed instance
IDs and deletion metadata in one pass per selected changeset file.

## Breaking changes: `IModelTransformer` provenance APIs reorganized

As part of [the decomposition of `IModelTransformer`](https://github.com/iTwin/imodel-transformer/pull/295), synchronization direction resolution and provenance management were moved into focused internal classes. Most commonly used `IModelTransformer` APIs remain available, including `initElementProvenance()`, `getSynchronizationVersion()`, `tryGetProvenanceScopeAspect()`, `initScopeProvenance()`, and `updateSynchronizationVersion()`.

The following APIs were removed from `IModelTransformer`:

- `determineSyncType()`
- `noEsaSyncDirectionErrorMessage`
- `getProvenanceSourceDb()`
- `forEachTrackedElement()`
- `initElementProvenanceOptions()`
- `initRelationshipProvenanceOptions()`
- `queryScopeExternalSourceAspect()`

Subclasses that need the extracted provenance functionality can use the protected `_provenanceManager`. To determine synchronization direction, use `getIsForwardSynchronization()` or `getIsReverseSynchronization()`.

## Breaking changes: Many synchronous methods are now asynchronous

As part of the upgrade to iTwin.js 5.0, a large number of previously synchronous methods across the public API now return `Promise` and must be `await`ed. If you override any of these methods in a subclass, your override must also be declared `async` (or return a `Promise`).

Affected classes and methods:

#### IModelExportHandler

- `onDeleteElement`
- `onDeleteModel`
- `onDeleteRelationship`
- `onExportCodeSpec`
- `onExportElement`
- `onExportElementMultiAspects`
- `onExportElementUniqueAspect`
- `onExportFont`
- `onExportModel`
- `onExportRelationship`
- `onSkipElement`
- `shouldExportCodeSpec`
- `shouldExportElement`
- `shouldExportElementAspect`
- `shouldExportRelationship`
- `shouldExportSchema`

#### IModelExporter

- `shouldExportElement`

#### IModelImporter

- `deleteElement`
- `deleteModel`
- `deleteRelationship`
- `importElement`
- `importElementMultiAspects`
- `importElementUniqueAspect`
- `importModel`
- `importRelationship`
- `onDeleteElement`
- `onDeleteElementAspect`
- `onDeleteModel`
- `onDeleteRelationship`
- `onInsertElement`
- `onInsertElementAspect`
- `onInsertModel`
- `onInsertRelationship`
- `onProgress`
- `onUpdateElement`
- `onUpdateElementAspect`
- `onUpdateModel`
- `onUpdateRelationship`

#### IModelTransformer

- `completePartiallyCommittedAspects`
- `completePartiallyCommittedElements`
- `getIsForwardSynchronization`
- `getIsReverseSynchronization`
- `getProvenanceDb`
- `getSynchronizationVersion`
- `initElementProvenance`
- `initScopeProvenance`
- `onDeleteElement`
- `onDeleteModel`
- `onDeleteRelationship`
- `onExportCodeSpec`
- `onExportElement`
- `onExportElementMultiAspects`
- `onExportElementUniqueAspect`
- `onExportFont`
- `onExportModel`
- `onExportRelationship`
- `onTransformElement`

- `onTransformElementAspect`
- `shouldDetectDeletes`
- `shouldExportCodeSpec`
- `shouldExportElement`
- `shouldExportElementAspect`
- `shouldExportRelationship`
- `shouldExportSchema`
- `tryGetProvenanceScopeAspect`

#### TemplateModelCloner

- `onTransformElement`

### Synchronization property accessors replaced with async methods

The `isForwardSynchronization` and `isReverseSynchronization` getters on `IModelTransformer` have been replaced with async methods `getIsForwardSynchronization()` and `getIsReverseSynchronization()`.

### Requires iTwin.js 5.16 peer dependencies

This version requires iTwin.js 5.16.0 or later as peer dependencies. See [Breaking change: requires iTwin.js 5.16](#breaking-change-requires-itwinjs-516).

## How to migrate

### 1. Add `async` to overrides

If you override any of the above methods, add the `async` keyword:

```ts
// Before (v1)
protected onInsertElement(elementProps: ElementProps): Id64String {
  // custom logic
  return super.onInsertElement(elementProps);
}

// After (v2)
protected async onInsertElement(elementProps: ElementProps): Promise<Id64String> {
  // custom logic
  return super.onInsertElement(elementProps);
}
```

### 2. Await calls to these methods

Any direct calls to the now-async methods must be awaited:

```ts
// Before (v1)
importer.importElement(elementProps);

// After (v2)
await importer.importElement(elementProps);
```

### 3. Synchronization property accessors replaced with async methods

The `isForwardSynchronization` and `isReverseSynchronization` getters have been replaced with async methods:

```ts
// Before (v1)
if (transformer.isForwardSynchronization) { ... }

// After (v2)
if (await transformer.getIsForwardSynchronization()) { ... }
```

## Breaking changes: ElementAspect processing

In 2.x, ElementAspects are exported separately from element callbacks using bounded, owner-scoped groups. The constructor no longer accepts an aspect-processing selector, and the previous implementation that exported aspects beside their owning elements is removed.

Existing `IModelExportHandler` callbacks and `shouldExportElementAspect` remain available. `IModelExporter` also continues to support `excludeElementAspectClass`. These callbacks retain their filtering and export roles, but aspect callbacks are no longer guaranteed to run next to the callback for their owning element.

For each accepted owner, the transformer reconciles replaceable target aspects with the current source aspects. It keeps unchanged aspects, updates changed ones, inserts new ones, and deletes the rest. Excluded aspect classes and transformer provenance aspects are preserved, with one exception: an included unique aspect replaces an excluded unique aspect of a base or derived class on the same element, because iModels store them in one slot. Custom inserted or updated aspect changes infer the owner while the source aspect exists. Custom deleted or missing aspects require the owning element ID and throw when it is omitted:

```ts
changedInstanceIds.addCustomAspectChange(
  "Deleted",
  deletedAspectId,
  owningElementId
);
```

For the processing entry points, Exporter/Transformer/Importer boundaries, workflow diagram, filtering, batching, and custom-change examples, see the [Processing ElementAspects learning guide](../learning/transformer/element-aspect-processing.md).

### Direct `IModelImporter` aspect calls

`IModelImporter.importElementUniqueAspect` and `importElementMultiAspects` now match by exact class and replace changed multi-aspects, other than `ExternalSourceAspect`s, instead of updating them by position.

They read existing target aspects with `getAspects`, which also returns aspects of derived classes. Before this release, the importer used those derived-class aspects as matches. That could overwrite a derived-class aspect with base-class properties, or delete it as a surplus aspect. The importer now matches, updates, and deletes only existing aspects of exactly the class named by `classFullName`.

| Call                                                                                                             | Before                                                                                                                                                    | Now                                                                                                                                                     |
| ---------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `importElementUniqueAspect` for class `A` when the owner has a unique aspect of derived class `B`                | Treated the `B` aspect as the match and returned its ID. If properties differed, called `onUpdateElementAspect` with the `B` aspect ID and the `A` props. | Deletes the `B` aspect through `onDeleteElementAspect`, then inserts the `A` aspect and returns its new ID.                                             |
| `importElementUniqueAspect` for class `B` when the owner has a unique aspect of base class `A`                   | Inserted `B`, leaving both aspects.                                                                                                                       | Deletes the `A` aspect through `onDeleteElementAspect`, then inserts the `B` aspect.                                                                    |
| `importElementMultiAspects` with aspects of class `A` when the owner also has multi-aspects of derived class `B` | Matched `A` and `B` target aspects in order, so a `B` aspect could be updated with `A` properties or deleted as surplus.                                  | Matches only `A` target aspects. `B` aspects are changed only by props whose `classFullName` is `B`.                                                    |
| `importElementMultiAspects` where an aspect that isn't an `ExternalSourceAspect` changed                         | Updated the target aspect at the same position in place, so it kept its ID.                                                                               | Deletes the unmatched target aspect through `onDeleteElementAspect` and inserts the changed one with a new ID. Unchanged aspects are kept in any order. |

The unique-aspect deletion happens because iModel unique-aspect writes treat a class and its base or derived classes as one slot for an element. Inserting `A` replaces an existing `B`, and deleting `A` also deletes `B`. Deleting the related aspect first runs your deletion hook and keeps later deletes from removing the new aspect.

To migrate code that calls these methods directly:

- Pass each aspect with its concrete `classFullName`. Props read from an iModel with `getAspects` or `getAspect` already have it.
- If you relied on a base-class `importElementMultiAspects` call deleting derived-class aspects, include those aspects in the call under their own class, or delete them with `EditTxn.deleteAspect`.
- If you track IDs returned by `importElementUniqueAspect`, expect a new ID when an owner's unique aspect changes between a base and a derived class, and expect `onDeleteElementAspect` to run for the aspect it replaces.
- If you track IDs returned by `importElementMultiAspects`, expect a new ID when a multi-aspect other than an `ExternalSourceAspect` changes, and expect `onDeleteElementAspect` to run for the aspect it replaces.

`IModelTransformer` already passes concrete classes, so transforms need no changes. See [Calling the importer directly](../learning/transformer/element-aspect-processing.md#calling-the-importer-directly).
