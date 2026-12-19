# Canonical DAG topology reuse

**Status:** Implemented additively  
**Owner:** Gamelan  
**Related:** [Typed graph contract](typed-graph-contract.md)

## Runtime flow

1. `WorkflowDefinitionValidator` performs mandatory structural validation and DAG acyclicity checks.
2. If the definition is valid and optional DAG policy plugins are enabled, `WorkflowValidator` creates a `CompiledWorkflowDefinition` through the package-private `compileValidated` path.
3. The compiled topology is adapted into the framework-neutral `WorkflowValidatorPlugin.DependencyTopology` SPI view.
4. `DagValidatorPlugin` consumes this immutable snapshot for root, connectivity, orphan, depth and width policies. It does not rebuild adjacency or repeat cycle detection.
5. Standalone/legacy plugin callers that do not provide a topology snapshot continue to use explicit dependencies, or the legacy transition fallback.

## Contract

`DependencyTopology` contains immutable string-keyed predecessor and successor maps, root IDs and deterministic topological order. The SPI has no dependency on `NodeId`, `CompiledWorkflowDefinition`, or runtime implementation classes.

Existing `WorkflowDefinitionInfo` implementations remain source-compatible through the default `dependencyTopology()` accessor returning `Optional.empty()`.

## Validation ownership

- The canonical validator remains the authority for mandatory DAG acyclicity.
- The compiled artifact is created only after canonical validation succeeds.
- `CompiledWorkflowDefinition.compile(...)` retains its validating public behavior.
- `compileValidated(...)` is package-private and is used only by the runtime validation flow after successful canonical validation. It is not a caller-controlled validation bypass.
- Optional policy plugins must prefer a supplied compiled topology and must not substitute conditional control-flow transitions for execution dependencies.
- Legacy cycle detection remains for standalone callers that have no compiled topology.

## Compatibility and tests

The implementation adds an SPI accessor rather than changing existing methods. Tests cover:
- runtime adaptation of predecessor/successor maps, roots and topological order;
- preferring compiled topology over cyclic conditional transition metadata;
- policy diagnostic parity between compiled topology and legacy adjacency construction.

The compiled topology is a snapshot. Plugin code must treat it as immutable and must not cache it beyond the validation request unless it independently manages lifecycle and versioning.
