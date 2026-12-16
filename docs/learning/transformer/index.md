# iModel Transformation and Data Exchange

The `@itwin/imodel-transformer` package provides some classes that implement [Extract, Transform, and Load](https://en.wikipedia.org/wiki/Extract,_transform,_load) (ETL) functionality:

- [IModelExporter]($transformer) and [IModelExportHandler]($transformer) are the base classes that implement the _extract_ (or _export_) part of ETL functionality.
- [IModelTransformer]($transformer) is the base class that implements the _transform_ part of ETL functionality.
- [IModelImporter]($transformer) is the base class that implements the _load_ (or _import_) part of ETL functionality.

The above classes contain the lower-level functionality required to implement transformation and data exchange services.
These classes should be considered a framework and not confused with the actual packaged and deployed services that use the framework.

See [Error handling in imodel-transformer](./error-handling.md) for the package's error ownership rules and guidance for handling identified transformer errors.

## IModelExporter

The [IModelExporter]($transformer) and [IModelExportHandler]($transformer) base classes are used when the **source** data in an ETL workflow is contained within an iModel.

While it is possible to export data from an iModel using the standard [IModelDb]($backend) API, the [IModelExporter]($transformer) and [IModelExportHandler]($transformer) base classes offer the following capabilities:

- An implementation of a [visitor](https://en.wikipedia.org/wiki/Visitor_pattern) pattern that makes it easy to iterate the iModel in a prescribed order that attempts to visit dependencies/prerequisites before dependents.
- Visit the entire iModel using [IModelExporter.exportAll]($transformer)
- Visit only changed entities using [IModelExporter.exportChanges]($transformer)
- Visit a subset of the iModel using [IModelExporter.exportModel]($transformer), [IModelExporter.exportModelContents]($transformer), or [IModelExporter.exportElement]($transformer)
- Easily exclude certain entity types to filter the export content using [IModelExporter.excludeElementsInCategory]($transformer), [IModelExporter.excludeElementClass]($transformer), or [IModelExporter.excludeElementAspectClass]($transformer)
- Integration with [IModelTransformer]($transformer)

### Incremental exports

[IModelExporter.exportChanges]($transformer) exports changes collected from the selected changesets or supplied through `ExportChangesOptions.changedInstanceIds`. For inserted and updated elements, the exporter finds each changed element and the parents needed to reach it. It visits only those paths instead of checking every element in each changed model. Deleted element IDs are passed together to [IModelExportHandler.onDeleteElements]($transformer).

Changed elements are visited parent before child. The exporter passes through unchanged ancestors without exporting them. When it reaches a changed element, it calls `shouldExportElement` once for each unchanged ancestor that has not been checked yet, starting at the top. If an ancestor is rejected, `onSkipElement` is called for it and its descendants are skipped, as in a full export. A changed element rejected by `shouldExportElement` also causes its descendants to be skipped. An element excluded by ID triggers `onSkipElement` even when unchanged, and its descendants are skipped. Because unchanged ancestors are filtered only when a changed element is reached, an excluded element can receive `onSkipElement` before a rejected ancestor above it does. Configure exclusions before starting an export operation; changing them while an export is in progress is unsupported.

A custom `IModelExporter` subclass that overrides `exportElement` or `exportChildElements` uses the previous per-element traversal. This preserves calls to those overrides, but the subclass does not receive the faster changed-element traversal.

Learn how `IModelExporter` filters, batches, and exports ElementAspects in the [Processing ElementAspects guide](./element-aspect-processing.md). The guide also covers change handling and the owner metadata required for custom deleted aspect changes.

Below is an example of using [IModelExporter]($transformer) and [IModelExportHandler]($transformer) to export all [Code]($common) values from an iModel:

```ts
[[include:IModelExporter_CodeExporter.code]]
```

## IModelImporter

The [IModelImporter]($transformer) base class is used when the **target** in an ETL workflow is an iModel.

While it is possible to import data into an iModel using the standard [IModelDb]($backend) API, the [IModelImporter]($transformer) class offers the following capabilities:

- Callbacks whenever IModelImporter is used to insert, update, or delete entities. Simply override one of the protected `onInsert*`, `onUpdate*`, or `onDelete*` methods.
- Automatically compute the [IModel.projectExtents]($common) during import via the [IModelImportOptions.autoExtendProjectExtents]($transformer) setting.
- The ability to optionally simplify element geometry to optimize visualization workflows via the [IModelImportOptions.simplifyElementGeometry]($transformer) setting.
- Integration with [IModelTransformer]($transformer)

### Incremental element deletion callbacks

[IModelExporter.exportChanges]($transformer) passes all deleted source element IDs to one [IModelExportHandler.onDeleteElements]($transformer) callback. Custom export handlers and [IModelTransformer]($transformer) subclasses must use this callback because there is no singular deletion callback.

[IModelTransformer]($transformer) maps the source IDs before [IModelImporter]($transformer) deletes the target elements as one batch. The importer keeps elements that something outside the batch still uses, and deletes the rest. A custom importer can inspect, count, or audit the requested elements by overriding `onDeleteElements(elementIds: ReadonlySet<Id64String>)`. Finish any work that needs the elements to exist before calling `super.onDeleteElements()`, which does the deletion. The public `deleteElement()` method goes through the same hook with a one-element set.

See [Deleting elements](./element-deletion.md) for what a deletion removes, which elements it keeps, and how to handle deletion errors.

### IModelImportOptions.autoExtendProjectExtents

[IModelImportOptions.autoExtendProjectExtents]($transformer) provides different options for handling the projectExtents of the target iModel.
See the following for more information about projectExtents:

- [IModel.projectExtents]($common)
- [IModelDb.updateProjectExtents]($backend)
- [IModelDb.computeProjectExtents]($backend)

#### autoExtendProjectExtents = false

This setting should be used when the target iModel projectExtents are being set directly. For example:

- If the target iModel projectExtents will be the same as the source iModel, then it can just be copied over.
- If the target iModel projectExtents are known ahead of time, then it can be directly set.

### autoExtendProjectExtents = true

This setting causes the target iModel projectExtents to be extended to include the range box of **every** element that is imported.
This includes potential _outliers_ (one/few elements that are located far away from the main collection of elements).
_Outliers_ tend to suggest a user modeling problem or a Connector problem, but it is difficult for a program to know for sure what the intent was.
This setting assumes every Element is there for a reason.

#### autoExtendProjectExtents = { excludeOutliers: true }

This setting causes the projectExtents to be extended to include the range box of every element that is imported **except** for _outliers_.
In this case, _outliers_ are assumed to be a mistake and [IModelImporter]($transformer) tries to detect them using _fuzzy logic_ from the [IModelDb.computeProjectExtents]($backend) method in order to exclude them from the projectExtents calculation.

Either of the non-false autoExtendProjectExtents options are useful for consolidation cases or filtering cases where the target iModel will have different optimal projectExtents than the source iModel(s).

## IModelElementCloneContext

The [IModelElementCloneContext]($backend) class provides the core _cloning_ capability required for iModel transformation.
It also maintains the **sourceId --> targetId** mapping which is required to successfully _clone_ [Entity]($backend) instances from the source iModel into the target iModel.
iModel entities are highly related to each other. Therefore, _cloning_ an entity means copying a _graph_ of objects and remapping their source references (Ids) to other target entities.

## IModelTransformer

The [IModelTransformer]($transformer) base class is used when the **source** and **target** in an ETL workflow are both/different iModels and some sort of data transformation is needed in the middle.
An instance of `IModelTransformer` holds instances of `IModelExporter`, `IModelImporter`, and `IModelElementCloneContext`.
This means that customization is possible at the export stage, the transformation stage, and the import stage of the overall ETL process.

Potential transformations include:

- Cloning - copying an entity from the source and remapping its internal Ids for the target
- Filtering - excluding data from the target that is contained in the source
- Augmenting - generating data during transformation for the target that is not part of the source
- Schema Mapping - mapping classes and properties to a new schema during transformation
- Change Squashing - each iModel has its own change ledger, so multiple changesets from the source could be _squashed_ into a single changeset to the target

### Supplying source changes

When processing changes, `IModelTransformer` downloads and reads the source changesets. To supply the changes from another source, such as a cache, instead, see [Supplying source changes](./change-scanning.md).

### Filtering and required elements

The export filter is [IModelExporter.shouldExportElement]($transformer). It applies the exporter's exclusions, such as `excludeElement`, `excludeElementClass`, and `excludeElementsInCategory`, then calls the handler's `shouldExportElement`, which `IModelTransformer` subclasses override. When the filter rejects an element, its descendants are skipped too.

Some elements must be in the target before an element can be imported, such as its category. The transformer exports such a required element first. If the filter rejects it or one of its ancestors, the transformer throws `ITwinError` with key `DependencyMappingMissing` instead of importing the element that needs it. This applies to full transforms, such as `processAll()`, as well as change processing. Accept the required element and its ancestors, or reject the element that needs it. For example, a filter that accepts the elements in a view must also accept their categories.

Change processing exports only changed elements. A parent that is not in the target is the exception. When an unchanged parent of an inserted or updated element is not in the target, because it was deleted there or because the filter rejected it in an earlier run, the transformer marks the parent as inserted before the export starts. The parent is then exported before the changed element, with its aspects and relationships. The same applies to each parent above it that is also not in the target. A parent that is in the target is not exported, and neither is the modeled element of the model that contains the parent, so changes made to them in the target are kept. A parent's unchanged children are not exported, so children that were deleted in the target stay deleted. If the filter rejects a missing parent, the changed element is skipped with the parent's other descendants, without an error.

Only the parent hierarchy is handled this way. A model or modeled element that was deleted in the target is not inserted again. For example, when a partition and its model were deleted in the target and an element in the model is changed in the source, change processing throws `ITwinError` with key `InvalidModelId`.

Missing parents are marked for every inserted or updated element, before the filter runs. If the filter rejects a changed element but accepts its missing parent, the parent is inserted in the target without that child.

In a branch workflow, the next synchronization in the other direction reads the changesets that deleted the parent, but not the changeset that inserted it again, because that one was pushed by a synchronization. The transformer keeps what was inserted again. It does not delete a target element when the source has an element with the same FederationGuid again, or a target relationship when the source has a relationship of the same class between elements with the same FederationGuids again. This is not checked for elements and relationship endpoints that have no FederationGuid.

Parents are marked before `addCustomChanges` is called, so an override sees them in `sourceDbChanges` and can change them. Elements added in `addCustomChanges` are not checked: when adding an element whose parent is not in the target, add the parent too.

For any other unchanged required element, such as a category, the transformer only checks the filter and looks for the element in the target, by FederationGuid and then by Code. It throws `DependencyMappingMissing` in two cases:

- The filter rejects the required element, such as the category of an element that the filter accepts. Accept the required element, or reject every element that needs it.
- The required element isn't in the target, because it was deleted there or because the filter rejected it in an earlier run, for example before the categories or views it filters by changed. To insert it, override `addCustomChanges` and add it with [ChangedInstanceIds.addCustomElementChange]($transformer).

### Processing a subset

`IModelTransformer.process()` finalizes its importer automatically. The subset methods
`processElement`, `processChildElements`, `processModel`, `processModelContents`,
`processRelationships`, and `processSubject` are composable and do not finalize after each call.
After the last subset operation, call [IModelImporter.finalize]($transformer) before saving target
changes:

```ts
try {
  await transformer.processElement(sourceElementId);
  await transformer.processRelationships(relationshipClassName);
  transformer.importer.finalize();
  targetEditTxn.saveChanges();
} finally {
  transformer.dispose();
}
```

See [schema processing](./schema-processing.md) for schema selection, dynamic schema unions, conflict handling, and the schema-processing workflow.

### Aligning geolocation

When the source and target iModels are located differently, set [IModelTransformOptions.tryAlignGeolocation]($transformer) to move spatial elements so that they keep their real-world position in the target:

[[include:GeolocationAlignment.try-align-geolocation]]

The option is off by default. When enabled, the transformer applies one rigid transform to the placement of every 3D geometric element:

- If either iModel has a geographic coordinate system (GCS), both must have the same horizontal and vertical CRS and the same `additionalTransform` (Helmert) scale. The transform accounts for differences in the `additionalTransform`.
- Otherwise, if both iModels have an ECEF location, the transform accounts for the difference between them.
- If the geolocation already matches, or neither iModel has a GCS and at most one has an ECEF location, nothing is moved.

> **Note:** ECEF alignment loses geolocation accuracy as the distance between the two iModels increases. Each ECEF location treats the earth as flat around its own origin, so elements aligned across a large distance end up tilted and offset relative to the target's ground plane.

If the iModels can't be aligned, the constructor throws `ITwinError`. For example:

- `GeographicCoordinateSystemUnavailable`: the source has a GCS but the target has none, or a GCS is missing its horizontal or vertical CRS.
- `GeographicCoordinateSystemMismatch`: the iModels use different coordinate systems, such as two different Transverse Mercator projections, or their `additionalTransform` scales differ, so the transform would not be rigid.
- `GeolocationUnavailable`: the target's ECEF location or `additionalTransform` can't be inverted.

## Logging

With batch processes like iModel transformation and data exchange, logging is often the only way to figure out what is actually happening.
The following logger categories are provided for use with the [Logger]($bentley):

- [TransformerLoggerCategory.IModelExporter]($transformer)
- [TransformerLoggerCategory.IModelTransformer]($transformer)
- [TransformerLoggerCategory.IModelImporter]($transformer)

## Implementing iModel branching workflows through the transformer

Using the transformer as a framework, it is possible to implement the necessary operations for a branching workflow,
where _branch iModels_ from a _master iModel_ form a tree-like change history as branches _synchronize_ at distinct points to
transfer data to the master. The implementation with examples and terminology by the transformer is elaborated in the
[branching iModels article](./branching-imodels.md).

## ETL examples

More samples of using the transformer to export iModels or subsets of iModels to different formats
can be found in the [ETL (Extract-Transform-Load) samples repository](https://github.com/iTwin/etl-samples)
