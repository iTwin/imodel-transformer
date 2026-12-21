# iModel Transformation and iModel Branching

## What is branching

It can be useful in some applications to take iModels and their linear concept of history, and introduce the concept of
_branching_, where an iModel diverges into two separate iModels after a changeset, allowing each to have new distinct changes and
a distinct history. Typically, one of them is referred to as the _master iModel_, and the other as the _branch iModel_,
with the master iModel being the one that existed before the branch was created from it.
Importantly, these branches can often be used to make updates to one branch iModel while the master iModel
can receive updates from other contexts. Usually the intention is to move the changes in the branch's history back into
the master. It can also be useful to update a branch with changes that the master received since their divergence,
to keep them synchronized.

## Provenance

_Provenance_ is the tracking of where an entity originated from in an iModel. All connectors
store provenance as they connect entities from some source format into an iModel. The [IModelTransformer]($transformer) will
also store provenance as it makes changes to a target; provenance will be used during
[synchronizations](#synchronization-implementing-branching) to identify which elements
in the branch correspond to those in the master, in order to find conflicts in changes.

The [IModelTransformer]($transformer) has several options defined in the [IModelTransformOptions]($transformer) type
that configure what provenance is stored, and particular configurations are required for performing each branching operation
with the transformer.

Provenance is stored for entities by adding an [ExternalSourceAspect]($backend) to them, which contains properties referencing the original
repository they came from. The ExternalSourceAspects must reference an element that represents the real-world external source from which
their corresponding entity was derived; in the case of transformation where the external source is an external iModel, the iModel is best
conventionally represented with an [ExternalSource]($backend) element in a [RepositoryLink]($backend) element.

Additional notes on provenance from the connector application viewpoint can be found [here](/learning/writeaconnector/#sync).

### TargetScopeElement

The _Target Scope Element_ is the element in the target iModel of a transformation that represents the source repository as a whole,
and is therefore used as the scope of [ExternalSourceAspect]($backend)s. Typically creating a branch iModel includes inserting a new
[RepositoryLink]($backend) and [ExternalSource]($backend) pair representing the master, and then all forward synchronization transformations
will use the master-representing ExternalSource as the Target Scope Element by setting the `targetScopeElementId` option in the [IModelTransformOptions]($transformer) option.

It is possible to not specify a `targetScopeElementId` for a branch transformation,
which will default to using the target's root subject as the targetScopeElement.
While this works for simple singular branches, it is not recommended because an explicit
external source contains more information, and if you decide to branch your branch iModel,
you will need a unique target scope element for both synchronization directions, one for
the forward synchronizations from master and one for reverse synchronizations from the sub branch.

### Provenance, element Ids, and federation guids

When correlating elements between branches, it is important to know how to tell which elements correspond to each other.
Element Ids are [local to an iModel](/learning/common/id64), and transformations do not preserve them. However, federation guids
(globally-unique-identifiers) are preserved. Neither are a substitute for provenance.
Only provenance can correctly correlate all elements between branches and must be used for any comparisons between them unless restrictions are
used.

Generally, it is not possible to map elements between iModels without provenance, because there is not always a one-to-one relationship of
elements between iModels. It is possible, for example, that a transformation involves operations such as "splitting" an existing element
into multiple different elements. In that case, federation guids and element Ids cannot be used to correlate the new multiple elements to the
original one since they must be unique so it is impossible for the multiple elements to share an Id.

## Synchronization (implementing branching)

The process of transferring change history between iModels is called _synchronization_, and is implemented by the
[IModelTransformer]($transformer) to support branching concepts.

- _First Synchronization_ is the initialization of a new iModel as a branch iModel for some existing master iModel.
  The initialization can filter the master iModel arbitrarily using other transformation techniques.
- _Synchronization_, or _Forward Synchronization_, is the transfer of iModel changes from a master iModel to an existing branch iModel.
- _Reverse Synchronization_ is the transfer of iModel changes from a branch iModel back to the master iModel from which it was created.

![synchronization diagram](./iModelBranching.drawio.svg)

In the above diagram you can see an example change history of a master and its branch. Each arrow is an application submitting
[ChangeSets](/learning/imodelhub/briefcases) to the iModel, and each vertical connection (notably an arrow with with two sources) is
a transformation reading both iModels and submitting a [ChangeSet](/learning/glossary/#changeset) to one of them, _synchronizing_ them.

Synchronization logic is implemented by the [IModelTransformer]($transformer), which can be configured to perform each type of
synchronization, as shown in the samples below.

### Squashing changesets

In the above diagram, the synchronizations occur after several [ChangeSets](/learning/imodelhub/briefcases), each synchronization here _squashes_ several changesets
from the synchronization source into the synchronization target. Alternatively, one could run a synchronization per changeset
in the source of the synchronization, so that the synchronization target has a changeset corresponding to each one in the
synchronization source, keeping the changeset granularity intact in the history. A combination of both can be done, such as
only squashing when reverse synchronizing (squashing branch changes) but keeping changeset data from the master intact during
forward synchronizations.

### Synchronization conflicts

Conflicts during a transformation are resolved in favor of the element which was modified most recently, as stored in the `LastMod` property
of an element. Elements in transformations are considered in conflict when their [code](/bis/fundamentals/foundation/codes) is the same.

You can override the method [IModelTransformer.hasElementChanged]($transformer)
in your transformer implementation to use more specific logic for determining if an element should be considered changed.

Some other data in the iModel follows more specific rules for conflicts:

- [ECSchemas](/bis/ec/ec-schema/) will not be inserted into the target if the same version already exists in it

<!-- (see [dynamic schemas](/docs/bis/fundamentals/schema-evolution/schema-customization.md#Dynamic-Schema-Minor-Change-Considerations)) -->

- File properties<!--missing documentation--> are not carried over through transformations

Synchronization conflicts are not to be confused with concurrent edit conflicts which are handled by the
[ConcurrencyControl API](/learning/backend/concurrencycontrol).

### Known risk: pushes by other users during a synchronization

A synchronization records the changesets it is about to push, so that a later synchronization that reads those changesets skips them instead of processing the synchronization's own changes. The transformer records these changesets before they are pushed, assuming they will be the next changesets in each iModel: the target, and for a reverse synchronization also the branch, which receives provenance updates.

If another user pushes to one of those iModels after the synchronization runs but before its changes are pushed, the synchronization's changeset lands at a later index than recorded. A later synchronization that reads that iModel can then skip the other user's changeset, so its changes are never synchronized, and process the synchronization's own changeset.

Until this is addressed, push a synchronization's changes as soon as it finishes, and avoid other pushes to either iModel in the meantime.

The schema lock reduces this risk. Acquire it with [IModelDb.acquireSchemaLock]($backend) in the target iModel, and for a reverse synchronization also in the branch, before the synchronization runs. Pass `retainLocks: true` to [BriefcaseDb.pushChanges]($backend) until both iModels are pushed, because a push releases the briefcase's locks by default. While the schema lock is held, other briefcases can't acquire any locks, so they can't make edits that require locks, such as inserting, updating, or deleting elements and their aspects. This isn't a guarantee: an iModel that doesn't use the lock server doesn't enforce locks, and some writes don't require them, such as inserting a CodeSpec.

A custom [IModelTransformer.collectChanges]($transformer) receives changeset ranges that already exclude these recorded changesets, so it is subject to the same risk.

## Synchronization examples

### Creating a branch (First Synchronization)

Create the branch iModel as a copy of the master, for example by using a master checkpoint as the branch's seed. Then call
[initializeBranchProvenance]($transformer) on the branch and push its changes as a single changeset before any other branch edit.
It inserts the ExternalSource that represents the master, provenance for elements and relationships without federation guids,
and the scope [ExternalSourceAspect]($backend) that records the master-to-branch relationship. The ExternalSource is in a
[RepositoryLink]($backend) whose code value is the master's iModel id. Pass the returned `targetScopeElementId`
as the `targetScopeElementId` option to later synchronizations. To use an existing element, such as the root subject, as the
Target Scope Element, pass it as `targetScopeElementId` to `initializeBranchProvenance`. Unlike a transformation,
`initializeBranchProvenance` doesn't default to the root subject.

To create a filtered branch instead of a copy, run a full transformation from the master into an empty branch iModel.

```ts
[[include:IModelBranchingOperations_initialize]]
```

### Update branch with master changes (Forward Synchronization)

```ts
[[include:IModelBranchingOperations_forwardSync]]
```

### Update master with branch changes (Reverse Synchronization)

```ts
[[include:IModelBranchingOperations_reverseSync]]
```

### Synchronization workflow examples

More in depth samples exist in the [tests](https://github.com/iTwin/imodel-transformer/blob/main/packages/transformer/src/test/standalone/IModelTransformerHub.test.ts) for the `@itwin/imodel-transformer` package.

### Preserving editing channels

[Editing channels](/learning/backend/Channel/) identify application-owned element and model hierarchies through
[ChannelRootAspect]($backend) instances. They are separate from transformer provenance: provenance correlates source and target entities,
while channel roots control how applications recognize and edit data in an iModel.

By default, `IModelTransformer` does not copy source channel roots because source channel boundaries are not relevant to many transformed
targets. A synchronization that must preserve the source's channel ownership can opt in:

```ts
const transformer = new IModelTransformer(
  { source: branchDb, target: masterEditTxn },
  {
    argsForProcessChanges: {},
    includeSourceChannelRootAspects: true,
    sourceEditTxn: branchEditTxn,
  }
);
```

Use this option when a branch may introduce channel-owned data that should remain in the same editing channel after it is merged.
