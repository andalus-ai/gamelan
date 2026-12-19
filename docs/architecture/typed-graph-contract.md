# Typed Graph Contract and Compiler Design

**Status:** Partially implemented — typed node-port and node-to-node binding SPI foundation  
**Owner:** Gamelan  
**Related:** [Runtime modes and framework boundary](runtime-modes.md), [Andalus integration boundary](andalus-integration-boundary.md)

## 1. Purpose

Define the target contract for typed, composable workflow graphs without introducing a second workflow model or compiler. This design is intentionally additive and language-neutral. It takes inspiration from typed graph workflows such as Google ADK Java 2.0, but Gamelan remains the authoritative general-purpose workflow engine.

The design does not authorize an immediate public API rewrite. Before implementation, map current declarations, serializers, compiler/validator consumers, plugins, SDKs, persisted definitions, and external consumers. Evolve existing contracts compatibly wherever possible.

## 2. Ownership and invariants

- Gamelan owns executable workflow definitions, graph validation, compilation, immutable compiled topology, scheduling inputs, and durable workflow state.
- Andalus owns agent reasoning, agent plans, memory, model/provider selection, tools, and agent-specific policies. An agent's internal reasoning/provenance graph is not a Gamelan workflow graph.
- Wayang owns visual authoring and business-facing composition. It serializes through versioned Gamelan workflow contracts; it does not implement a competing compiler or execution lifecycle.
- DAG, FLOW, and STATE remain the workflow modes. Agentic is a workload/qualification profile, not a fourth mode.
- There is exactly one authoritative workflow compiler and one canonical compiled topology per workflow definition revision.
- Mandatory graph correctness is enforced by the core compiler. Plugins may contribute named policy diagnostics or scheduling strategies; they must not independently redefine graph correctness or compile a competing topology.
- Framework contracts remain language-neutral and free of Quarkus/hosting types.

## 3. Definition model

A workflow definition contains:
- Stable workflow identity and explicit definition revision.
- Workflow mode and declared input/output ports.
- Node definitions with stable node identity, node type, configuration schema/version, input/output ports, and execution policy.
- Directed control/data-flow edges with explicit source and target endpoints.
- Optional named subworkflow references with pinned revision or an explicit resolution policy.
- Definition-level resource and execution limits.

A node port is a named, directional contract. Its persisted representation must not require Java class names or class loading.

### 3.1 Port contract

The conceptual port fields are:

| Field | Meaning |
|---|---|
| name | Stable name unique within the node and direction |
| direction | INPUT or OUTPUT |
| schemaRef | Versioned language-neutral schema identifier |
| required | Whether a value must be supplied |
| nullable | Whether an explicit null value is valid |
| contentType | Optional media/content type |
| cardinality | SINGLE or MANY |
| defaultValue | Optional schema-valid default, distinguished from absent |
| constraints | Portable declarative constraints |
| sensitivity | Optional classification used by policy/redaction |

JSON Schema is the default interchange schema format. Other schema systems may be supported through explicit adapters. Java record/class types may be mapped locally by SDK adapters but must not be persisted as runtime class names.

Required and nullable are separate dimensions: a required port must be present, but may accept null only when nullable is true. An optional port may be absent. A default is applied only under explicitly documented semantics and must not silently turn an absent required value into a value.

### 3.2 Edge and binding contract

An edge identifies:
- Source node and source output port.
- Target node and target input port.
- Optional transformation/binding expression reference.
- Optional delivery/cardinality semantics.

Control dependency and data binding must be distinguishable. A node may depend on another node's completion without consuming its output; conversely, a data binding implies the required execution dependency unless a future streaming contract explicitly defines otherwise.

Expressions must use a constrained, versioned expression language or registered transformation capability. Do not evaluate arbitrary Java, JavaScript, reflection, or user-supplied executable code in the compiler.

## 4. Validation and compilation pipeline

The canonical compiler should perform deterministic phases and return structured diagnostics:

1. **Envelope validation** — supported definition/schema version, required metadata, size/depth limits, unique identifiers.
2. **Reference validation** — node types, schema references, subworkflow revisions, registered transformation identifiers.
3. **Port validation** — direction, existence, required-port coverage, duplicate bindings, cardinality and nullability.
4. **Schema compatibility** — conservative static assignability checks; report UNKNOWN when full compatibility cannot be proven and retain runtime validation.
5. **Control-flow validation** — edge endpoints, reachability policy, terminal-node rules, mode-specific cycle constraints.
6. **Execution-policy validation** — retry/deadline/resource constraints and supported executor capabilities.
7. **Dependency analysis** — canonical predecessor/successor indexes and scheduling metadata.
8. **Compilation** — immutable compiled topology and execution plan.

Validation diagnostics should include stable code, severity, definition path (node/port/edge), concise message, and optional remediation metadata. Do not make callers parse exception strings.

The compiler must not invoke executors, model providers, external services, or user code.

## 5. Workflow-mode semantics

- **DAG:** cycles are rejected by the canonical core validator. The compiled topology provides a deterministic topological order and dependency indexes.
- **FLOW:** cycles are permitted only through explicitly defined loop/iteration semantics with bounded iteration, deadline, and resource policy. An arbitrary directed cycle must not imply an unbounded loop.
- **STATE:** event/state transitions are validated against declared state and event contracts. State-machine semantics must remain explicit and must not be inferred from graph cycles alone.

Mode-specific validation is part of the same compiler pipeline. Modes must not grow independent, conflicting graph representations.

## 6. Compiled workflow artifact

The compiler returns an immutable artifact containing at least:
- Workflow identity and pinned definition revision.
- Canonical normalized definition or lossless reference to it.
- Deterministic graph fingerprint.
- Node/edge indexes and canonical predecessor/successor relations.
- Port schemas and resolved bindings.
- Mode-specific validated execution metadata.
- Required executor/plugin capability declarations.
- Compiler and contract version metadata.

The fingerprint must be deterministic for semantically equivalent normalized definitions and must include all execution-relevant configuration/schema revisions. It must exclude volatile fields such as compile timestamp, process identity, and map iteration order.

A compiled artifact is not mutable run state. Runtime run state, attempts, leases, signals, checkpoints, and outputs remain owned by the workflow run manager and persistence contracts.

## 7. Dynamic fan-out and nested execution

Dynamic fan-out must not mutate the immutable parent graph. A running node may request bounded child executions through a generic engine capability. The engine validates and persists the child request and parent-child relationship before dispatch.

Required controls:
- Maximum children per parent and per run.
- Maximum nesting depth.
- Deadline and resource budget inheritance/attenuation.
- Stable child identity and idempotency key.
- Parent cancellation propagation.
- Durable child result and failure state.
- Duplicate request and late-result reconciliation.
- Tenant and execution identity propagation.

Nested workflows use explicit versioned workflow references and input/output signature validation. The selected revision must be pinned for a durable run unless an explicit, auditable resolution policy says otherwise.

## 8. Join semantics

Join policy is explicit configuration, not inferred from predecessor count. Candidate generic policies:

- ALL_SUCCESS — all required branches succeed.
- ALL_COMPLETED — all branches reach a terminal outcome.
- ANY_SUCCESS — at least one branch succeeds.
- FIRST_SUCCESS — first successful branch wins; remaining branches follow an explicit cancellation policy.
- QUORUM — configured number/ratio of branches succeeds.
- DEADLINE — resolve at a deadline using a declared partial-result/failure policy.

Each join contract must define branch membership, duplicate completion handling, timeout behavior, cancellation propagation, partial-result aggregation, and durable recovery. Do not implement these policies until current join and scheduler semantics have been inventoried.

## 9. Runtime validation and security

Static compilation cannot prove every runtime value. Validate input and output values at trust boundaries using the pinned schema version. Apply bounded payload sizes, recursion limits, and safe codecs.

Schema validity is not authorization. Before a dynamic child or executor request is admitted, the runtime independently checks tenant identity, caller/worker authority, capability policy, resource budget, deadline, and idempotency. User data must not be allowed to supply or override trusted execution identity.

Sensitive port metadata is advisory input to policy/redaction; it does not replace authorization or secret management.

## 10. Compatibility and migration

Before changing public APIs:
1. Inventory existing `NodeDefinition`, `InputDefinition`, `OutputDefinition`, workflow edge/transition models, serializers, compiler, validators, schedulers, plugins, SDKs, examples, and persisted workflow records.
2. Record the exact semantics and consumers of each existing field.
3. Identify which current types can be extended additively and which require a versioned representation.
4. Add round-trip serialization and old-definition compatibility fixtures.
5. Introduce adapters from existing definitions to the canonical compiled representation.
6. Keep old entry points delegating to the canonical compiler during a documented compatibility window.
7. Remove duplicate topology algorithms only after all callers use the canonical compiled artifact and parity tests prove equivalent behavior.

Do not add a parallel `GraphDefinition`, `GraphCompiler`, or `GraphValidator` merely to match another framework's naming. Reconcile the current Gamelan compiler and DAG plugin first.

## 11. Required tests

- Deterministic compile/fingerprint across map ordering and process runs.
- Duplicate IDs, missing nodes/ports, dangling edges, invalid references.
- Required/optional/null/default semantics.
- Schema assignability: exact, safe widening, incompatible, and unknown.
- DAG cycle detection and stable topological ordering.
- FLOW bounded loops and unbounded-loop rejection.
- STATE transition and event validation.
- Join policy behavior under duplicate, late, failed, and missing branch completion.
- Dynamic fan-out limits, duplicate child requests, parent cancellation, and restart recovery.
- Nested workflow revision pinning and signature compatibility.
- Legacy definition deserialization and compile parity.
- Framework-only compilation without Quarkus artifacts on the classpath.

## 12. Exit criteria

This proposal is implementation-ready only after:
- The existing type/consumer inventory is complete.
- One canonical compiler and compiled topology owner are selected.
- Existing DAG validator and scheduler overlap is resolved with tests.
- Definition compatibility and migration strategy is approved.
- Framework-only dependency checks pass.
- Public API changes have conformance tests and documented compatibility impact.


## 13. Current-source inventory (2026-12-19)

The following distinctions were confirmed in the current `main` source. This inventory corrects the initial broad overlap hypothesis; it does not authorize removing any API.

| Current implementation | Confirmed responsibility | Disposition |
|---|---|---|
| `WorkflowDefinition.validate()` in engine SPI | Synchronous structural checks, node uniqueness/start-node checks, executor selection validation, dependency/transition/I/O validation, and DAG dependency-cycle check | Existing mandatory validation entry point; preserve compatibility while extracting/reusing canonical validation logic |
| `CompiledWorkflowDefinition.compile(...)` | Calls `WorkflowDefinition.validate()`, then builds immutable ordered-node and dependency/dependent indexes | Current canonical compiled-topology candidate; extend rather than create another compiled graph |
| `WorkflowDefinitionCompiler` in runtime | Bounded cache around `CompiledWorkflowDefinition.compile(...)`, with metrics/configuration | Runtime cache/hosting concern; retain distinct from pure compilation |
| `WorkflowValidator` in runtime | Calls the canonical validator, records metrics, and invokes optional DAG policy plugins only after core validation succeeds | Runtime orchestration; malformed definitions never reach policy plugins, avoiding duplicate mandatory diagnostics and unsafe policy traversals |
| `DagValidatorPlugin` | Rebuilds graph analysis and retains a cycle diagnostic for direct/standalone SPI callers; additionally applies configurable single-root, orphan/connectivity, depth/width policies | Standalone compatibility only; runtime admission relies on core acyclicity and invokes policy plugins only for valid definitions |
| `DefaultDagSchedulerService` | Deprecated legacy compatibility service; its own topological ordering is documented as unused by the current runtime | Do not treat it as an active competing scheduler. Retain/deprecate per compatibility policy; do not invest in it as the canonical ordering implementation |

### Canonical validation implementation update

The mandatory definition checks now have one framework-neutral implementation: `WorkflowDefinitionValidator.validate(WorkflowDefinition)` in engine SPI.

- `WorkflowDefinition.validate()` remains source-compatible and delegates to the canonical validator.
- `CompiledWorkflowDefinition.compile(...)` invokes the canonical validator before building topology.
- Runtime `WorkflowValidator` invokes the same canonical validator before adding optional plugin diagnostics and metrics.
- The iterative DAG cycle check and existing structural/executor/I/O checks live in the canonical validator; optional plugins cannot replace or disable them.
- A parity test asserts that the compatibility facade returns the same result as the canonical validator for valid and invalid DAG definitions.

This is an extraction, not a new graph model or compiler. It preserves the current validation result shape and existing diagnostic strings. Build/test execution is not claimed until CI reports a result for this branch.

### Immediate consolidation direction

1. Keep `WorkflowDefinition.validate()` source/binary compatibility while moving toward one canonical validator implementation used by both direct callers and runtime admission.
2. Keep mandatory DAG cycle correctness in the core validation/compiler path; runtime validation must reject a cyclic DAG even when the optional DAG plugin is disabled, absent, or unavailable. The plugin's existing cycle diagnostic may remain for standalone SPI compatibility during migration, but it is never the authority for admission or compilation.
3. Reclassify plugin checks: retain configurable root-count, orphan/connectivity, depth and width checks as optional policies only where their product semantics are explicit. Avoid presenting duplicate plugin cycle diagnostics as a second mandatory validation phase.
4. Ensure `WorkflowValidator` composes diagnostics and metrics around canonical validation instead of recomputing graph facts.
5. Keep `CompiledWorkflowDefinition` as the canonical topology consumed by runtime scheduling. The deprecated `DefaultDagSchedulerService` is not a reason to create a replacement topology.
6. Preserve the distinction between execution dependencies and conditional control transitions. `NodeDefinition.dependsOn()` is the authoritative prerequisite relation used by DAG compilation and scheduling; `NodeDefinition.transitions()` is the directed conditional control-flow relation. Do not silently substitute one for the other in plugin adapters.
7. Add parity tests proving direct validation, runtime admission, and compilation agree on mandatory correctness, including when the DAG plugin is disabled or unavailable.

### Consolidation progress

The first parity-test increment is in place on `architecture/typed-graph-contract`: runtime validation is covered for cyclic DAGs with the DAG plugin explicitly disabled and with no plugin service available, and canonical compilation is covered for rejection of a cyclic DAG. The public `WorkflowDefinition.validate()` and `WorkflowValidatorPlugin` contracts remain unchanged. These tests establish the non-negotiable core invariant before any extraction or plugin behavior change. CI results are tracked by the pull request; no local build result is claimed.

The current model still lacks explicit typed input/output ports on each `NodeDefinition`: its fields are identity/type/executor/configuration/dependencies/transitions/retry/timeout/criticality. `InputDefinition` and `OutputDefinition` currently describe workflow-level I/O with string `type` fields. This is the concrete gap the typed-port proposal addresses, but any node-port/edge extension must preserve serialized workflow compatibility.


### Runtime plugin admission gate

Runtime validation now invokes optional DAG validator plugins only when
`WorkflowDefinitionValidator` succeeds. This is an admission-ordering rule,
not a weakening of validation: malformed definitions are already rejected by
the canonical validator, and plugin failures or duplicate policy diagnostics
cannot obscure that result. The public `WorkflowValidatorPlugin` SPI and the
DAG plugin's direct/standalone cycle diagnostic remain compatible. A runtime
regression test verifies that a cyclic DAG is rejected by core validation
without invoking a deliberately failing optional plugin.


### Dependency and control-transition adapter contract

The current node model contains two different edge concepts:

- `dependsOn` is a prerequisite relation: the source dependency must complete before the target node is eligible to execute. It drives canonical DAG validation and the compiled dependency/dependent indexes.
- `transitions` is a conditional control-flow relation: an outcome from the source node may select a target node, with a condition and transition type.

The validator plugin SPI now exposes these separately. Its additive
`WorkflowDefinitionInfo.dependencies()` and `hasExplicitDependencies()`
default methods preserve existing plugin implementations. Legacy definitions
that do not advertise explicit dependencies continue to have their
`TransitionInfo` list interpreted as the graph for backward compatibility.
The runtime adapter advertises explicit dependencies and maps actual
`NodeDefinition.transitions()` to `TransitionInfo`, including condition and
transition type.

The DAG policy plugin uses explicit dependencies when available and falls
back to legacy transitions only for older SPI callers. This keeps optional
DAG topology policies aligned with the same prerequisite graph used by
compilation without discarding conditional control-flow metadata for other
validator plugins. Regression tests cover both compatibility fallback and the
new explicit-dependency path.


## 14. Typed node-port implementation increment (2026-12-19)

The first additive API increment introduces:

- NodeDefinition.inputs and NodeDefinition.outputs, reusing the existing workflow-level InputDefinition and OutputDefinition contracts rather than creating parallel port DTOs.
- A compatibility constructor retaining the original ten-argument NodeDefinition signature. Existing builder methods remain; inputs, outputs, addInput, and addOutput are additive.
- DataBinding, which identifies a source node/output port and target node/input port.
- WorkflowDefinition.bindings, with the original twelve-argument constructor retained for old callers and persisted definitions.
- Canonical validation for node-to-node binding references, exact declared type matching, duplicate target bindings, and required input coverage. A non-null input default satisfies required-input coverage.
- Data bindings are added to the prerequisite topology used by DAG cycle validation and CompiledWorkflowDefinition.

This increment intentionally does not yet provide workflow-input-to-node bindings, constants, expressions/transforms, schema assignability beyond exact type identifiers, runtime payload mapping, or output publication. A data binding currently establishes scheduling prerequisite topology; the runtime execution path must be wired to materialize the bound values before this contract is considered executable. These are explicit follow-up gates, not implied capabilities.
