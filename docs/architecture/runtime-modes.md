# Gamelan runtime modes and framework boundary

## Product identity

Gamelan is a generic workflow execution engine. It owns workflow execution semantics, run lifecycle, scheduling contracts, execution state, recovery contracts, and executor coordination. It is not a workflow designer, ESB, BPMN authoring environment, agent framework, or business application platform.

Gamelan must support three first-class deployment modes with the same workflow model and execution semantics:

1. **Embedded library** — Gamelan is started and managed inside a host JVM process. No Quarkus runtime, HTTP server, gRPC server, Kafka broker, Redis, or Consul is required. The host application owns process lifecycle and may supply persistence, executor, scheduler, and event adapters.
2. **Standalone runtime** — a separately deployable Gamelan process, with a Quarkus-based production runtime, local or external persistence, and optional HTTP/gRPC interfaces. It can run as a single-node service without distributed infrastructure.
3. **Distributed runtime** — multiple Gamelan runtime instances, with shared durable state, distributed task claiming/leases, remote executors, and pluggable transports/discovery. Quarkus supplies production integration and hosting, not workflow semantics.

These are packaging and hosting choices, not different workflow languages or engines.

## Dependency rule

The dependency direction is one-way:

```mermaid
flowchart TB
  subgraph framework["Framework — plain Java, no Quarkus runtime dependency"]
    spi["Engine SPI / domain contracts"]
    core["Execution core / DAG / scheduler contracts"]
    plugin["Plugin and executor SPI"]
    sdk["Local SDK"]
    spi --> core
    spi --> plugin
    core --> sdk
  end
  subgraph adapters["Adapters — optional"]
    persistence["Persistence adapters"]
    transport["gRPC / Kafka / HTTP"]
    discovery["Consul / Kubernetes / static discovery"]
  end
  subgraph hosting["Hosting runtimes"]
    embedded["Embedded host integration"]
    standalone["Quarkus standalone runtime"]
    distributed["Quarkus distributed runtime"]
  end
  framework --> adapters
  framework --> hosting
  adapters --> hosting
```

**Hard rules**

- framework/** must not depend on io.quarkus:*, Quarkus deployment APIs, Quarkus Arc runtime, or Quarkus-specific configuration/runtime classes.
- Framework contracts may use standard Java and carefully selected portable APIs. Prefer constructor injection and explicit builders in the framework; CDI integration belongs in an adapter.
- runtime/** may depend on Quarkus and platform extensions.
- Protocols, persistence, discovery, metrics, and event transports are optional adapters. The engine must not require Kafka, Redis, Consul, PostgreSQL, or gRPC merely to execute an in-process workflow.
- No Quarkus types may leak through public framework/SPI signatures.
- Quarkus BOM and plugin configuration must be centrally aligned. Modules must not pin their own Quarkus platform versions.

## Mode topology

### Embedded library

```mermaid
flowchart LR
  host["Host application"] --> builder["Gamelan embedded bootstrap"]
  builder --> engine["Engine core"]
  engine --> scheduler["Local scheduler"]
  engine --> registry["In-process executor registry"]
  engine --> store["Persistence SPI"]
  store --> db[("Host-selected store")]
  engine --> hooks["Host callbacks / event SPI"]
```

- The host creates, starts, observes, and closes the engine.
- Default local execution should require no network listener or broker.
- Provide a lightweight in-memory option for tests and ephemeral use; document that it is not crash durable.
- Durable embedded operation uses a selected local or external persistence adapter.
- The host may supply an executor implementation directly or discover extensions through the Gamelan plugin SPI.
- Shutdown must stop new admissions, drain or cancel active work according to policy, persist state, and release resources.

### Standalone runtime

```mermaid
flowchart TB
  client["SDK / REST client / CLI"] --> api["Quarkus API and runtime host"]
  api --> engine["Shared Gamelan engine core"]
  engine --> scheduler["Single-node scheduler"]
  engine --> executors["Built-in / local executors"]
  engine --> store["Persistence adapter"]
  store --> db[("Embedded or external database")]
  engine --> events["Optional event adapters"]
```

- One deployable application with a simple operational footprint.
- Embedded H2/SQLite-like storage may be offered for local development or small single-node deployments where supported; PostgreSQL is recommended for durable production workloads.
- No distributed scheduler or broker is mandatory for single-node mode.
- Expose remote APIs only when enabled/configured.

### Distributed runtime

```mermaid
flowchart TB
  clients["Clients / control plane"] --> gateway["API instances"]
  gateway --> control["Run coordinator / admission"]
  control --> db[("Shared durable state + event journal")]
  control --> queue["Task dispatch / transport"]
  queue --> w1["Worker / executor pool A"]
  queue --> w2["Worker / executor pool B"]
  queue --> wn["Worker / executor pool N"]
  w1 --> db
  w2 --> db
  wn --> db
  discovery["Service discovery / leases"] -.-> control
  discovery -.-> w1
  discovery -.-> w2
  discovery -.-> wn
  telemetry["Metrics / traces / logs"] -.-> gateway
  telemetry -.-> w1
  telemetry -.-> w2
  telemetry -.-> wn
```

- Shared persistence is the source of truth; broker messages are delivery signals, not the sole record of execution state.
- Task claims require leases and fencing/version tokens to prevent stale workers from committing after lease expiry.
- Workers are stateless with respect to authoritative workflow state.
- Scaling API/coordinator and executor pools independently must be supported.
- Kafka, Redis, Consul, and Kubernetes integrations remain optional deployment choices.

## Lifecycle and failure contract

```mermaid
sequenceDiagram
  participant C as Client / Host
  participant E as Engine
  participant P as Persistence
  participant S as Scheduler
  participant X as Executor
  C->>E: submit(definition, input, idempotencyKey)
  E->>P: persist run + initial event
  P-->>E: committed run id
  E->>S: schedule ready task
  S->>P: claim task with lease/fencing token
  P-->>S: claim granted
  S->>X: execute(task, attempt, token)
  X-->>S: result
  S->>P: commit result + state transition (conditional on token)
  P-->>S: committed
  S-->>E: task completion
  E-->>C: run status / event
```

Required guarantees and explicit limits:

- Persist a run before acknowledging successful admission.
- Idempotency keys protect duplicate submissions; task-level idempotency is required for at-least-once dispatch.
- A database transaction cannot make arbitrary external side effects exactly-once. External executors must support idempotency keys or compensating actions.
- State transitions are validated and versioned; stale writes are rejected.
- Recovery scans or resumes non-terminal runs from persisted state after restart.
- Retry policy, timeout, cancellation, and compensation are explicit workflow/task policies.
- Event delivery is at-least-once unless a specific adapter documents stronger semantics.

## Public API shape (target contract)

The embedded API should be a plain Java API with no Quarkus annotations or runtime types. Names below are illustrative until reconciled with the existing public API:

```java
try (GamelanEngine engine = GamelanEngine.builder()
        .persistence(persistenceAdapter)
        .executors(executorRegistry)
        .scheduler(scheduler)
        .build()) {
    engine.start();
    WorkflowRunId runId = engine.submit(definition, input, idempotencyKey);
}
```

- GamelanEngine is the lifecycle facade.
- EngineConfiguration is immutable and validated before startup.
- SPI interfaces define persistence, scheduling, executor selection, clock, event publication, and plugin loading.
- An embedded bootstrap module provides convenient defaults without a mandatory Quarkus dependency.
- Quarkus integration modules adapt CDI/config/lifecycle/health/metrics to these framework contracts.

Do not introduce this API verbatim if an equivalent public API already exists; evolve the existing API compatibly.

## Build and verification matrix

| Target | Required verification |
|---|---|
| Framework only | Compile/test without Quarkus artifacts on the classpath |
| Embedded | Start/submit/complete/close in one JVM; restart recovery with durable adapter |
| Standalone | Quarkus JVM build, API smoke tests, graceful shutdown |
| Distributed | Multi-instance claim/lease tests, worker loss, duplicate delivery, recovery |
| Native | Native build and smoke tests for supported runtime modules |
| Compatibility | Public SPI/API binary compatibility and executor SDK compatibility |

A framework-only dependency check should fail CI if a framework module introduces a Quarkus artifact. Add a Maven Enforcer or equivalent dependency-boundary check once module dependency cleanup is complete.
