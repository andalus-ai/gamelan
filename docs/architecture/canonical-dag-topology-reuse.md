# Canonical DAG topology reuse

**Status:** implementation gate for the next topology-consolidation increment  
**Owner:** Gamelan  
**Related:** [Typed graph contract](typed-graph-contract.md)

## Confirmed current behavior

- `WorkflowDefinitionValidator` owns mandatory definition and DAG-cycle validation in the framework-neutral engine SPI.
- `CompiledWorkflowDefinition` builds immutable `nodesById`, `dependenciesByNode`, `dependentsByNode`, `startNodeIds`, and deterministic DAG `orderedNodes`.
- Runtime `WorkflowValidator` runs canonical validation, then adapts the original definition to the optional validator-plugin SPI.
- `DagValidatorPlugin` currently rebuilds incoming/outgoing adjacency sets from the SPI dependency list. It then independently traverses that graph for connectivity and depth/width policy checks.
- Legacy callers of `DagValidatorPlugin` may still expose graph edges through `TransitionInfo`; that fallback must remain supported.
- The deprecated `DefaultDagSchedulerService` is not the active compiled-topology owner and is outside this change.

## Design decision

Reuse the compiled topology for runtime policy validation, but do not make the plugin SPI depend on `CompiledWorkflowDefinition`, `NodeId`, or runtime module classes.

The next code change should add a small immutable, language-neutral topology view to the existing validator SPI. It should expose only stable string node identifiers and immutable predecessor/successor relations (plus roots and, where needed, topological order). Existing SPI methods remain intact and default methods preserve compatibility.

The runtime adapter should supply this view from the canonical compiled artifact. `DagValidatorPlugin` should consume the supplied view when present and retain its current adjacency construction as a compatibility fallback for standalone/legacy callers. It must not re-interpret conditional control transitions when explicit dependencies are authoritative.

## Required implementation sequence

1. Add the immutable topology view and an additive default accessor to `WorkflowValidatorPlugin.WorkflowDefinitionInfo`.
2. Add an adapter from `CompiledWorkflowDefinition` to that view. Keep the adapter in the runtime module; do not add a runtime dependency to plugin SPI.
3. Avoid validating and compiling the same definition twice in one admission request. Reconcile the current validation-then-plugin flow with the compiler so the runtime can carry one successful compiled artifact forward. Do not add a public “already validated” boolean or trust caller-supplied validation claims.
4. Update `DagValidatorPlugin` to use the supplied immutable topology for roots, reachability, and depth/width analysis. Retain the existing fallback for callers without topology.
5. Preserve direct plugin behavior, including legacy transition fallback and deterministic diagnostic rule identifiers.
6. Add parity tests comparing supplied-topology and fallback policy results for chains, multiple roots, disconnected nodes, diamonds/shared descendants, and wide/deep DAGs.
7. Verify that no plugin SPI package imports runtime compiler classes and that no second graph compiler or topology cache is introduced.

## Important constraints

- `dependsOn` remains the authoritative prerequisite graph for DAG compilation and scheduling.
- `transitions` remains conditional control-flow metadata; it is not interchangeable with prerequisites.
- Core validation remains responsible for mandatory acyclicity even if the DAG policy plugin is disabled or absent.
- Optional root/connectivity/depth/width policies must not become mandatory compiler semantics accidentally.
- Topology objects must be immutable snapshots; plugins must not receive mutable runtime collections.
- Preserve old `WorkflowDefinitionInfo` implementations through default methods and preserve the legacy transition fallback when no explicit topology is supplied.

## Validation and CI note

PR #364 merged the dependency/transition distinction. Its Protocol Compatibility and Dependency Boundaries workflows passed. The main CI test job compiled the modules successfully but failed during the engine test phase with six errors in unrelated areas: one MicroProfile ThreadContextProvider service-loading error and five PostgreSQL node-failure-operation outcome check-constraint violations. The new `WorkflowValidatorTest` suite itself passed (11 tests). These failures need independent triage; do not attribute them to the graph-edge change without reproducing evidence.
