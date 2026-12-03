# Processing ElementAspects

`IModelExporter` processes ElementAspects separately from their owning element callbacks. It collects accepted element owners and exports their aspects in bounded, owner-scoped query batches. Applications must not assume that an aspect callback immediately follows the callback for its owner.

## When processing runs

Owner-batched ElementAspect processing runs whenever `IModelExporter` processes elements: a full export, a change export, or a subset export. Transformer subset methods such as `processElement` and `processSubject` use the same workflow.

`IModelExporter` can run by itself with a registered handler. When `IModelTransformer` drives the exporter, the transformer maps accepted source owners to target owners and `IModelImporter` applies target changes through its active `EditTxn`.

An **owner** is the source `Element` referenced by an ElementAspect's `Element` property. An **accepted owner** is in the current operation's scope and has passed the same element, hierarchy, model, and `shouldExportElement` checks used during element traversal. Accepting an owner does not automatically accept all its aspects. Class exclusion and `shouldExportElementAspect` are applied afterward.

```mermaid
flowchart TD
    A["Public entry point: full, change, or subset operation"] --> B{"Direct export or transform?"}
    B -->|"Direct export"| E["IModelExporter"]
    B -->|"Transform"| T["IModelTransformer"]
    T --> E
    E --> C["Traverse source elements and record accepted owners"]
    C --> CO["ElementAspectExportCoordinator<br/>internal implementation detail, not an API"]
    CO -->|"prepare and complete mapped target owners"| CL["ElementAspectCleanup<br/>internal implementation detail, not an API"]
    CL --> I["IModelImporter and active EditTxn"]
    CO -->|"bounded, deduplicated owner batches"| P["ElementAspectExportProcessor<br/>internal implementation detail, not an API"]
    P -->|"accepted aspect callbacks"| H{"Registered IModelExportHandler"}
    H -->|"consumer handler"| U["Consumer-defined output"]
    H -->|"transformer handler"| T
    T --> I
```

The named coordinator, processor, and cleanup classes explain the implementation. They are internal details and are not customization APIs. Public customization remains on `IModelExporter`, `IModelExportHandler`, `IModelTransformer`, and `IModelImporter`.

## Transformer-backed processing

Full, change, and subset transforms use the same owner-scoped sequence:

```mermaid
sequenceDiagram
    participant C as Caller
    participant T as IModelTransformer
    participant E as IModelExporter
    participant CO as Internal coordinator
    participant P as Internal processor
    participant CL as Internal cleanup
    participant I as IModelImporter

    C->>T: Start full, change, or subset processing
    T->>E: Export source elements

    loop Each bounded accepted-owner batch
        E->>E: Apply element and hierarchy filters
        E->>T: Element callback
        T->>I: Insert or update target element
        E->>CO: Record accepted source owner
        CO->>T: Prepare owner batch
        T->>T: Map source owners to target owners
        T->>CL: Record replaceable target aspects
        CO->>P: Export current source aspects for owner batch
        P->>T: Accepted unique and multi-aspect callbacks
        T->>I: Import aspects, reusing matching target aspects
        I->>CL: Mark reused target aspects
        CO->>T: Complete owner batch
        T->>CL: Delete recorded aspects that were not reused
        CL->>I: Invoke deletion hook with full aspect entity
    end

    T->>T: Complete deferred aspect references
```

Reconciliation uses the same accepted owner set for recording target aspects and exporting source aspects. If an element changes, the exporter exports all accepted current aspects for that owner, including aspects without their own change record. The importer matches each source aspect to an existing target aspect of the same class on the same owner:

- A unique aspect matches the owner's target aspect of the same class.
- Multi-aspects of one class first match target aspects with the same property values, regardless of order, and those are kept unchanged. A changed ExternalSourceAspect matches the remaining target aspect with the same kind, scope, and identifier. Other changed multi-aspects have no identity to match them by, so they're inserted and the remaining target aspects are deleted. Pairing them with arbitrary target aspects could move one aspect's values into another's row, which a unique index on the aspect class would reject. The importer deletes before it updates or inserts, so a value freed by a deleted aspect can be reused.
- A matched aspect is updated only when its properties differ, and it keeps its target ID.

After the owner batch is exported, cleanup deletes the recorded target aspects that the importer did not reuse. That removes aspects deleted from the source, aspects of classes that became empty, and aspects rejected by `shouldExportElementAspect`. A rerun with no source changes therefore inserts, updates, and deletes no aspects, unless a target aspect has a value for a property only the target schema has (see [Schema changes](#schema-changes)). `onInsertElementAspect`, `onUpdateElementAspect`, and `onDeleteElementAspect` run only for those actual writes.

iModel unique-aspect writes treat a class and its base or derived classes as one slot for an element. When a unique aspect has no exact-class match, the importer first deletes the owner's unique aspects of a base or derived class, through the deletion hook, and then inserts the new aspect. That includes a related aspect whose class is excluded: exclusion keeps cleanup from deleting it, but an included aspect of a base or derived class still takes its slot. An element can still hold a unique aspect and one of a base class if they were written in that order, for example by a direct target edit. When the importer matches the derived-class aspect and cleanup would delete the base-class one, the importer deletes the base-class aspect first. If that also deletes the matched aspect, as it does before iTwin.js 5.16, the importer inserts it again with a new ID.

### Schema changes

Matching uses the class of the aspect that the transformer sends to the importer. That is the source aspect's class, unless an `onTransformElementAspect` override changes it. If a source schema change moves aspects to another class, including a base or derived class, the moved aspects have no exact-class match on the next run. The importer inserts them with the new class, and the old ones are deleted through the deletion hook: by cleanup after the batch or, for a unique aspect that moves to a base or derived class, by the importer before the insert. Those aspects get new target IDs once. Later reruns reuse them.

A target schema upgrade that adds a property the source doesn't have causes no writes while that property is unset. If a unique aspect or an ExternalSourceAspect has a value for such a property, each rerun updates that aspect. The change check sees the target-only value as a difference, but the update doesn't include the property, so the value and the aspect ID are kept. Any other multi-aspect with such a value is replaced once, which drops the value, and later reruns reuse the new aspect.

## Customization points

The public customization points are on `IModelExportHandler` and `IModelExporter`:

```ts
[[include:ElementAspectProcessingExamples_handler.code]]
```

```ts
[[include:ElementAspectProcessingExamples_exportAll.code]]
```

The exporter applies owner acceptance first, then class exclusion, then `shouldExportElementAspect`, and finally the export callback.

## Change processing

For an accepted changed owner, the transformer reconciles the owner's replaceable target aspects with its current source aspects through the active `EditTxn`, as described above. Cleanup does not remove excluded classes or transformer provenance aspects.

Custom inserted and updated aspect changes infer the owner while the source aspect exists. Deleted or missing source aspects cannot provide their owner, so `addCustomAspectChange` requires the source owner ID and throws when it is omitted:

```ts
[[include:ElementAspectProcessingExamples_deletedChange.code]]
```

The owner argument is change metadata. It does not select an aspect-processing strategy or customize the owner-batched workflow.

## Query prefilters and early exits

Source reads use two prefilters before querying concrete aspect classes:

1. A populated-class query finds the concrete `ECClassId` values that have rows.
2. Excluded class names are expanded to their class IDs and subclass IDs, and those classes are skipped.

For each owner set, the populated-class query joins the owner IDs through `IdSet(:ownerElementIds)`. A class populated elsewhere in the iModel therefore does not cause an empty concrete query for every batch. Populated-class results are not cached across owner batches.

The processor returns before excluded-class resolution or concrete-class queries when the owner set is empty or the populated-class prefilter finds no rows. Concrete source queries also join the owner set through `IdSet`; they do not build an owner predicate one ID at a time.

A new outermost coordinator scope clears the cached aspect class metadata and expanded excluded class IDs. Nested scopes and batch flushes reuse those caches. The values remain available after the scope ends so internal work that completes the same operation can reuse them. The next outermost scope clears them. Configured excluded class names remain in effect.

## Cleanup and importer hooks

Before an owner batch is exported, target cleanup joins the target owner batch through `IdSet(:elementIds)` and records the IDs of its replaceable unique and multi-aspects. Excluded target classes and transformer provenance aspects are never recorded. Transformer provenance means the current target scope element's `Scope` `ExternalSourceAspect`, and `Element` and `Relationship` aspects scoped to a target scope element: any element that owns a `Scope` aspect, not just the current one. An element shared by several target scopes, such as one source imported in parts or two sources matched by Code, carries each scope's provenance, and a transformation into one scope must keep the others'. A `Scope` aspect on any other element isn't provenance: with `includeSourceProvenance`, a source that was itself a transformation target carries `Scope` aspects on ordinary elements, and the target's copies are reconciled like any other aspect. When `includeSourceProvenance` is set, other cloned source `ExternalSourceAspect`s are reconciled like any other aspect, even if their scope maps to the target scope element. Cloned `Element` and `Relationship` provenance from another transformation, such as the source's own imports, looks exactly like another target scope's provenance. The importer reuses such an aspect only for a source aspect with the same kind, scope, and identifier, and cleanup never deletes it, so a cloned provenance aspect that the source later deletes stays in the target. A cloned aspect that has the same kind, scope, and owner as the current scope's provenance can't be told apart from it, so the importer doesn't match it and each run inserts another copy. Cleanup also loads every target aspect of the batch's owners with one `elements.queryAspects` call, so `importElementUniqueAspect` and `importElementMultiAspects` match against those loaded aspects instead of querying each owner and class. `importElementUniqueAspect` finds related unique-aspect classes from the target schema metadata, not with a query. Once the importer writes an aspect of an owner, later reads for that owner go to the target iModel, and calls made outside an owner batch always do. If the batch's export fails, cleanup discards what it loaded and deletes nothing. The importer marks each recorded aspect it reuses or deletes itself. After the batch is exported, cleanup deletes the remaining aspects. With per-aspect writes (see [Bulk writes](#bulk-writes)), it loads each one with `elements.getAspect` and invokes the importer deletion hook with the full concrete `ElementAspect`. Overrides can inspect class-specific properties before calling the base deletion behavior. Deleting requires an active target `EditTxn`.

Only aspect matches made by `IModelImporter.importElementUniqueAspect` and `IModelImporter.importElementMultiAspects` count as reuse. A custom handler that writes a recorded target aspect some other way does not stop cleanup from deleting it. While a batch is imported, the importer reads its owners' aspects from what cleanup loaded. After the importer writes an owner's aspects, it reads that owner from the target iModel. If anything else writes to the target during the batch, such as a custom handler calling `EditTxn` directly, the importer detects it from SQLite's change count on the target connection and reads from the target iModel for the rest of the batch.

## Bulk writes

By default, the importer writes aspects with the bulk `EditTxn.insertAspects`, `updateAspects`, and `deleteAspects` APIs, which update each owner element once per call instead of once per aspect. During an owner batch, the transformer's aspect imports and its provenance `ExternalSourceAspect` writes are queued instead of written. The importer matches each owner's aspects once against what it read before the queue, so it writes the queue first when an owner already has a queued write of the same aspect class or, for a unique aspect, of a base or derived class. The queue is also written before the importer deletes elements, models, or relationships, and when the batch completes, after cleanup adds its deletes. Each write makes one call for deletes, then one for updates, then one for inserts. Updates are incremental, so properties that the props do not set, such as provenance `jsonProperties` and checksums, are kept. If the batch's export fails, the queued writes are discarded. An error from a queued write surfaces when the queue is written, not from the import call that queued it.

A subclass that overrides `IModelImporter.onInsertElementAspect`, `onUpdateElementAspect`, or `onDeleteElementAspect` gets the per-aspect writes described above, so its overrides see every aspect. A subclass that overrides `importElementUniqueAspect` or `importElementMultiAspects` gets bulk writes per call instead of a queue, so its overrides see each call.

## Calling the importer directly

`IModelImporter.importElementUniqueAspect` and `IModelImporter.importElementMultiAspects` can be called without a transformer. They then compare only against the owner's existing target aspects. No cleanup runs afterward, so a target aspect that the call doesn't match is left as it is.

Matching is by exact class. `getAspects` also returns aspects of derived classes, but the importer ignores those unless the call includes props of that derived class:

- `importElementUniqueAspect` reuses the owner's unique aspect of exactly the given class. It updates that aspect only when its properties differ and returns its ID.
- If there's no exact-class match, `importElementUniqueAspect` deletes the owner's unique aspects of a base or derived class through `onDeleteElementAspect`, then inserts the aspect and returns the new ID. iModel unique-aspect writes treat those classes as one slot, so leaving them would let the insert or a later delete remove data without the hook running.
- `importElementMultiAspects` groups the props by `classFullName`. Within each class, it keeps target aspects of exactly that class whose properties match, updates changed ExternalSourceAspects matched by kind, scope, and identifier, inserts the other props, and deletes the remaining target aspects of that class. Aspects of other classes, including derived classes, aren't touched. The optional filter removes target aspects from matching and deletion.

Pass each aspect with its concrete `classFullName`, as `getAspects` and `getAspect` return it. To remove aspects of a class that the call doesn't include, delete them with `EditTxn.deleteAspect`.

## Scope memory and large models

`processElement`, `processModel`, `processModelContents`, and `processSubject` scope ElementAspect processing to the elements accepted by that operation.

The coordinator limits each source and target query batch, currently to at most 1,000 accepted owners in built-in traversal. The batch bound limits IDs passed to each ECSQL query and avoids a separate query per owner.

Deduplication lasts for the outer scope, not just one query batch. The coordinator retains processed owner IDs so an owner encountered as `A, B, A` across separate batches is processed once. Nested scopes share this set. A later outer scope clears the set and can process the owner again. Query inputs remain bounded by batch size, while processed-owner memory grows with the number of distinct owners visited in the active outer scope.

The processor combines accepted concrete multi-aspect classes into one callback per owner. The transformer retains aspect remaps until deferred references are complete.

Applications should not depend on an ordering relationship between element callbacks and aspect callbacks. Use source and target IDs supplied to callbacks, and keep custom state keyed by those IDs when a workflow needs to correlate them.
