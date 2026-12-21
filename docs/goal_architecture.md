# Gamelan architecture

**Status:** Current architecture and implementation boundary  
**Last reconciled:** 2026-12-19  
**Source of truth:** current module catalog, Maven/Gradle declarations, implementation notes and linked contract documents. This document replaces the older EngineContext-centric proposal below this file's history; it is not a claim that every target boundary is complete.

## 1. System responsibility

Gamelan is a general-purpose workflow execution engine. It owns the workflow execution domain and durable orchestration, not agent intelligence or business-facing workflow authoring.

Its core responsibilities are:

- Workflow definitions and execution modes: DAG, FLOW and STATE.
- Definition validation, canonical compilation and immutable compiled topology.
- Typed ports, bindings and dependency/control-flow contracts.
- Workflow run identity, lifecycle transitions and authoritative run state.
- Scheduling, dispatch, executor placement, worker lifecycle and coordination.
- Persistence, execution history, checkpoints, leases, fencing and recovery.
- Generic retries, deadlines, cancellation, suspension/resumption, joins and bounded child executions.
- Generic plugin/executor extension points and workflow-level observability.

Agentic workloads are the first production qualification priority. **Agentic is not a fourth workflow mode.**

## 2. Cross-project ownership

```mermaid
flowchart LR
  wayang["Wayang<br/>Authoring · composition · publishing"]
  andalus["Andalus<br/>Agent lifecycle · reasoning · tools · memory"]
  gamelan["Gamelan<br/>Workflow compilation · durable orchestration"]
  wayang --> gamelan
  andalus -->|"generic, versioned executor adapter"| gamelan
```

| Capability | Owner | Gamelan integration |
|---|---|---|
| Agent identity, definitions and lifecycle | Andalus | Opaque invocation reference |
| Reasoning, planning, delegation and model routing | Andalus | Generic executor invocation |
| Tools, MCP/A2A semantics and agent memory | Andalus | No agent-specific kernel dependency |
| Conversation/context and agent budgets/policies | Andalus | Propagate trusted metadata only where contractually required |
| Workflow definitions, DAG/FLOW/STATE and compilation | Gamelan | Native |
| Workflow run state, history and recovery | Gamelan | Native |
| Scheduling, dispatch, workers and joins | Gamelan | Native |
| Business-facing authoring and product UX | Wayang | Consumes Gamelan APIs/SDKs |

The projects remain independently usable. Gamelan must work for non-agent workflows without Andalus; Andalus must work without Gamelan. Agent invocation lifecycle is not workflow run lifecycle, agent memory is not workflow execution state, and agent reasoning/provenance graphs are not executable workflow topology.

See [Andalus integration boundary](architecture/andalus-integration-boundary.md).

## 3. Module architecture

```mermaid
flowchart TB
  subgraph framework["Framework layer — target portable boundary"]
    spi["gamelan-engine-spi"]
    pluginspi["gamelan-plugin-spi"]
    core["gamelan-engine-core"]
    dag["gamelan-dag"]
    sdkcore["SDK core contracts"]
    spi --> core
    pluginspi --> core
    core --> dag
    sdkcore --> spi
  end

  subgraph runtime["Runtime and adapters"]
    engine["gamelan-engine"]
    runtimecore["gamelan-runtime-core"]
    registry["gamelan-executor-registry"]
    grpc["gamelan-protocol-grpc"]
    kafka["gamelan-protocol-kafka"]
    standalone["gamelan-runtime-standalone"]
    distributed["gamelan-runtime-distributed"]
    plugins["runtime plugins"]
  end

  subgraph sdk["Client/executor SDKs"]
    local["Local SDKs"]
    remote["Remote SDKs"]
  end

  framework --> runtime
  runtime --> local
  runtime --> remote
```

The module catalogs are authoritative:

- `gradle/gamelan-modules.properties` defines Gradle project names and directories.
- `gradle/gamelan-profiles.properties` defines reusable profile composition.
- Maven aggregators and profiles are maintained independently and must be checked separately.

Do not infer that a directory or profile name implies framework purity. The module boundary is a target contract; dependency declarations and resolved dependency graphs determine the actual state.

## 4. Framework portability: target versus current state

The intended direction is ports-and-adapters:

- Portable workflow domain and execution contracts are independent of Quarkus hosting.
- Runtime modules own CDI composition, Quarkus lifecycle, transport servers, persistence-provider integration and infrastructure clients.
- Persistence, queues, discovery, transports, telemetry and clocks are replaceable behind explicit contracts.
- Embedded operation does not inherently require Kafka, Redis, Consul, gRPC or a network listener.

**Current status is transitional, not complete.** The framework Maven declarations show that:

- `gamelan-engine-core` no longer declares Quarkus Arc or Quarkus Vert.x as direct production dependencies in its current POM, but it still declares CDI API, MicroProfile Config API and Mutiny; Quarkus JUnit dependencies remain test-scoped.
- `gamelan-engine-spi` still declares Mutiny, CDI/Inject, Jackson annotations, Jakarta Validation and MicroProfile OpenAPI.
- `gamelan-plugin-spi` and local SDKs require their own current source and resolved dependency review.
- Runtime modules intentionally use Quarkus 4.x integrations.

Therefore, do not describe the current framework as fully Quarkus/CDI/MicroProfile-free, and do not claim a complete plain-JVM workflow execution path until dependency checks and end-to-end tests prove it. See [dependency boundaries](architecture/dependency-boundaries.md) and [framework decoupling audit](architecture/framework-decoupling-audit.md).

## 5. Canonical compilation and topology

There must be one authoritative compilation path and one immutable compiled topology representation.

Current documented behavior:

1. `WorkflowDefinitionValidator` owns mandatory structural validation and DAG acyclicity.
2. Runtime `WorkflowValidator` runs canonical validation before optional policy plugins.
3. `CompiledWorkflowDefinition` provides the immutable indexed topology and deterministic DAG ordering.
4. Runtime validation adapts the compiled topology to the framework-neutral `WorkflowValidatorPlugin.DependencyTopology` view.
5. Optional DAG policy plugins may enforce root/connectivity/orphan/depth/width policies. They must not repeat mandatory cycle detection when the compiled snapshot is supplied.
6. Legacy standalone plugin callers without a compiled topology may retain their compatibility adaptation path.

`DefaultDagSchedulerService` is deprecated and is not the runtime hot-path topology authority. Do not introduce a second graph representation or remove compatibility SPI without consumer and serialization evidence.

See [canonical DAG topology reuse](architecture/canonical-dag-topology-reuse.md).

## 6. Workflow lifecycle and execution ownership

The workflow run is the durable orchestration unit. The run manager owns lifecycle arbitration and authoritative run state; execution engines/workers perform stateless or bounded execution work according to the runtime contract.

The design must preserve:

- Conditional/versioned state transitions and stale-write rejection.
- Idempotent handling of duplicate results and signals.
- Queue/task leases and fencing against stale workers.
- Durable event/history records as the recovery source of truth.
- Explicit timeout, cancellation, retry and wait/resume semantics.
- At-least-once delivery assumptions and idempotency/compensation for external side effects.

Do not create a second run manager, compiler, scheduler, checkpoint store or recovery coordinator. Before changing one, map all consumers, adapters, persisted formats and compatibility surfaces.

## 7. Runtime modes

```mermaid
flowchart TB
  subgraph embedded["Embedded — target"]
    host["Host JVM"] --> portable["Portable workflow engine"]
    portable --> localexec["In-process executor"]
    portable --> localstore["Host-selected persistence"]
  end
  subgraph standalone["Standalone"]
    client["Client / SDK"] --> qhost["Quarkus 4.x application"]
    qhost --> engine1["Shared Gamelan workflow semantics"]
    engine1 --> store1["Single-node persistence"]
  end
  subgraph distributed["Distributed"]
    clients["Clients"] --> api["Quarkus runtime instances"]
    api --> state["Shared durable state"]
    api --> dispatch["Task dispatch / queue"]
    dispatch --> workers["Executor workers"]
    workers --> state
  end
```

| Mode | Current interpretation |
|---|---|
| Embedded | Target mode; in-memory/local adapters exist, but complete plain-JVM execution and classpath qualification remain open |
| Standalone | Quarkus-hosted single-node runtime; optional integrations must be selected/configured deliberately |
| Distributed | Quarkus-hosted multi-instance runtime with shared persistence, queues/leases and remote executors; production qualification remains a separate matrix |

A mode is not qualified merely because its modules compile. See [runtime modes](architecture/runtime-modes.md) and [roadmap](ROADMAP.md).

## 8. Security boundaries

Keep these concerns distinct:

- Authentication proves the caller identity.
- Role/scope authorization permits an operation category.
- Tenant isolation constrains every repository and operation to the verified tenant.
- Executor ownership binds an executor ID to a verified workload identity.
- Queue leases/fencing prevent stale task owners from committing.
- Workflow execution tokens authorize workflow/task operations.

The current executor ownership migration is incremental. Portable ownership domain/SPI, PostgreSQL persistence work, caller resolution and additive executor identity fields in ACK/result messages have been introduced. The distributed configuration remains strict per-executor JWT mode. Workload-scoped mode must remain disabled until both gRPC service implementations enforce ownership on every relevant RPC and concurrency/integration tests pass.

Never treat a role claim as proof of executor ownership, use mutable executor metadata as the ownership authority, or let missing ownership storage fail open.

## 9. Quarkus and Java baseline

- Compiler target: Java 25.
- Quarkus platform: 4.0.1 is centrally aligned in the current Maven/Gradle build configuration.
- Quarkus is a production hosting/integration layer, not the workflow programming model.
- Keep Quarkus, Vert.x and gRPC hosting details out of portable public contracts.
- Validate Maven and Gradle independently and review Quarkus 4 breaking changes rather than mechanically changing imports.

Official references: [Quarkus 4 release](https://quarkus.io/blog/quarkus-4-0-released/) and [Quarkus 4 migration guide](https://github.com/quarkusio/quarkus/wiki/Migration-Guide-4.0).

## 10. Qualification priorities

1. Complete the evidence-based framework and local SDK dependency-boundary audit.
2. Consolidate compiler, validator and topology behavior without breaking plugin compatibility.
3. Complete portable orchestration/run-submission and worker lifecycle boundaries.
4. Finish executor ownership enforcement in both gRPC service implementations before enabling workload mode.
5. Prove embedded start/submit/execute/fail/cancel/close in a plain JVM.
6. Qualify standalone restart/recovery, security defaults, health and observability.
7. Qualify distributed crash consistency, leases/fencing, duplicate delivery, worker loss, recovery and tenant isolation.
8. Add cross-project Andalus adapter conformance tests; keep product concerns outside the engine.

This is the current architecture and ordered qualification direction, not a declaration that all acceptance criteria have passed.
