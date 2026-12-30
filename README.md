# Gamelan

**Gamelan is an independent, general-purpose workflow execution engine** for embedded, standalone and distributed applications.

It owns workflow semantics and durable orchestration: workflow definitions and compilation, run lifecycle, scheduling and dispatch, executor coordination, persistence contracts, recovery, retries, deadlines, cancellation, suspension/resumption, joins and workflow-level observability.

Gamelan is not an agent framework, workflow designer, BPMN authoring product or business application platform. It can execute agentic workloads through generic, versioned executor contracts without depending on an agent framework.

- **Repository:** [andalus-ai/gamelan](https://github.com/andalus-ai/gamelan)
- **Language/runtime target:** Java 25
- **Production hosting target:** Quarkus 4.x (currently aligned to 4.0.1 in the build)
- **License:** Apache-2.0

> **Implementation status matters:** the architecture below describes the current direction and module boundaries, not a claim that every target is complete. The framework extraction from container/runtime APIs and a complete plain-JVM end-to-end execution path are still in progress. See [the roadmap](docs/ROADMAP.md) and [dependency-boundary status](docs/architecture/dependency-boundaries.md).

## What Gamelan owns

- Workflow definitions, validation, compilation and the DAG, FLOW and STATE execution modes.
- Typed workflow/node inputs, outputs, ports, bindings and immutable compiled topology.
- Workflow run identity, lifecycle arbitration and authoritative workflow state.
- Scheduling, task dispatch, executor placement, worker coordination and backpressure.
- Durable workflow history, checkpoints, leases, fencing and recovery.
- Generic retry, timeout, deadline, cancellation, suspension/resumption and joins.
- Bounded dynamic child executions and workflow-level idempotency/reconciliation primitives.
- Generic executor contracts, versioned request/result envelopes and workflow-level observability.

## What Gamelan deliberately does not own

Agent definitions and lifecycle, reasoning/planning, model/provider routing, tools, MCP/A2A semantics, agent memory, conversation state, RAG, prompts and agent-specific safety/budget policies belong to an agent framework such as [Andalus](https://github.com/andalus-ai).

The boundary is intentional:

| Project | Owns |
|---|---|
| **Gamelan** | Workflow semantics, compiled workflow topology, durable run lifecycle, scheduling/dispatch, workers, persistence and recovery |
| **Andalus** | Agent definitions/lifecycle, reasoning, models, tools, memory, conversations and agent-specific policies |
| **Wayang** | Business-facing authoring, composition, publishing and product experience |

Andalus and Gamelan must remain independently usable. Gamelan invokes an agent as a generic executor and treats its result as an execution result; it does not become the source of truth for agent reasoning or conversation state. See [the integration boundary](docs/architecture/andalus-integration-boundary.md).

## Runtime and deployment modes

All modes use the same workflow model and execution semantics. They differ in hosting and adapters.

| Mode | Intended use | Infrastructure |
|---|---|---|
| **Embedded library** | A host JVM owns Gamelan lifecycle and supplies local adapters | No broker, listener or distributed infrastructure is inherently required |
| **Standalone runtime** | One separately deployed Gamelan service | Quarkus-hosted runtime; single-node persistence and optional remote APIs |
| **Distributed runtime** | Independently scaled coordinators and executor workers | Shared durable state, task claiming/leases and selected transport/discovery adapters |

The embedded mode is an architectural target, not yet a fully qualified plain-JVM product path. Current framework modules still expose some CDI, MicroProfile, Mutiny and serialization/API annotations, and the end-to-end plain-JVM lifecycle and execution proof remains open. In-memory persistence is ephemeral; restart recovery requires a durable adapter.

Distributed execution uses at-least-once delivery assumptions. Durable state is authoritative; leases/fencing and idempotency protect state transitions and retries. Gamelan does **not** promise exactly-once execution of arbitrary external side effects.

## Architecture at a glance

```mermaid
flowchart TB
  subgraph products["Consumers — independent"]
    wayang["Wayang — authoring and composition"]
    andalus["Andalus — agent runtime and intelligence"]
    other["Other JVM applications / services"]
  end

  subgraph framework["Gamelan framework — portable by design; extraction in progress"]
    model["Workflow model and definitions"]
    validation["Canonical validation and compilation"]
    topology["Compiled workflow topology"]
    lifecycle["Run lifecycle and orchestration contracts"]
    executor["Executor / plugin contracts"]
    model --> validation --> topology
    topology --> lifecycle
    lifecycle --> executor
  end

  subgraph adapters["Adapters and runtime hosting"]
    persistence["Memory / file / PostgreSQL persistence"]
    queue["Local / file / Redis task queues"]
    protocol["gRPC / Kafka protocols"]
    host["Quarkus 4.x standalone / distributed hosts"]
  end

  wayang --> framework
  andalus -->|"generic versioned executor adapter"| framework
  other --> framework
  framework --> adapters
```

### Dependency direction

- Framework contracts and execution semantics must not depend on Andalus, Wayang or a specific business domain.
- Quarkus, CDI lifecycle, transport servers, persistence providers and infrastructure integrations belong in runtime/adapters.
- Optional protocols and infrastructure must not become mandatory for embedded execution.
- One canonical compiler/compiled topology and one authoritative run lifecycle must serve every hosting mode.
- Never add a second scheduler, run manager, graph model or recovery subsystem without first mapping existing owners and consumers.

The current module map and hosting boundary are documented in [runtime modes](docs/architecture/runtime-modes.md) and [dependency boundaries](docs/architecture/dependency-boundaries.md).

## Repository layout

| Path | Responsibility |
|---|---|
| `framework/` | Workflow model, engine/plugin SPIs, engine core and DAG extension |
| `runtime/` | Quarkus hosting, runtime orchestration, persistence, executor registry, protocols and runtime plugins |
| `sdk/` | Local and remote client/executor SDKs |
| `examples/` | Example applications, test executors and plugin demonstrations |
| `build-logic/`, `gradle/` | Gradle conventions, module catalog and generated build profiles |
| `docs/` | Architecture, security, build/deployment guides and roadmap |

The Gradle module catalog in `gradle/gamelan-modules.properties` and profile catalog in `gradle/gamelan-profiles.properties` are the source of truth for Gradle project inclusion and profile composition. Maven aggregators/profiles are maintained separately; verify both build systems when changing module boundaries.

## Build and development

**Toolchain:** JDK 25 is the selected compiler target. Quarkus 4 has a Java 21 minimum and recommends Java 25.

Useful Gradle entry points:

```bash
./gradlew gamelanProfiles
./gradlew gamelanCoreCompile
./gradlew gamelanCoreTest
./gradlew gamelanAgenticLocalCheck
./gradlew gamelanRuntimesCheck
```

The generated profile task names come from `gradle/gamelan-profiles.properties`. Use `./gradlew tasks --group=verification` and `./gradlew gamelanProfiles` to confirm the active tasks and module catalog before relying on a profile name.

Maven is also maintained:

```bash
./mvnw -Pcore test
./mvnw -Pruntimes test
```

Run Maven and Gradle verification independently. A passing profile or build does not establish that all modules, optional infrastructure adapters, standalone runtime, distributed runtime or a plain-JVM embedded execution path are qualified. Report exactly which commands and tests were run.

## Current security posture

- Keep executor authorization in strict per-executor identity mode by default.
- Workload-scoped executor identity types, ownership persistence contracts and protocol identity fields are being introduced incrementally.
- Do not enable workload-scoped authorization until both gRPC service implementations enforce persisted ownership for registration, heartbeat, streams, ACK, result, unregister and bidirectional RPC paths, with concurrency and integration tests.
- Tenant isolation, executor ownership, queue lease/fencing and workflow execution-token validation are separate controls; none substitutes for another.
- Never log bearer tokens, secrets or secret-bearing workflow payloads.

See [executor workload identity security contract](docs/security/release-scoped-executor-workload-identity.md) and the [roadmap](docs/ROADMAP.md).

## Documentation map

- [Architecture overview](docs/goal_architecture.md)
- [Runtime modes and framework boundary](docs/architecture/runtime-modes.md)
- [Andalus integration boundary](docs/architecture/andalus-integration-boundary.md)
- [Canonical DAG topology reuse](docs/architecture/canonical-dag-topology-reuse.md)
- [Dependency boundary status](docs/architecture/dependency-boundaries.md)
- [Current implementation conformance](docs/architecture/current-implementation-conformance.md)
- [Workflow-run cursor consistency contract](docs/architecture/workflow-run-cursor-consistency-contract.md)
- [Framework decoupling audit](docs/architecture/framework-decoupling-audit.md)
- [Build profiles](docs/BUILD_PROFILES.md)
- [Deployment guide](docs/DEPLOYMENT_GUIDE.md)
- [Roadmap and qualification gaps](docs/ROADMAP.md)
- [Contributor and coding-agent instructions](AGENTS.md)

## Contributing

Read [AGENTS.md](AGENTS.md) before changing code. Keep changes focused, preserve existing APIs unless a migration is explicit, add tests for behavioral changes, and update the relevant architecture/contract documentation when ownership or behavior changes.
