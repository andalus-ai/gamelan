# Framework decoupling audit

**Status: audit and extraction plan — not yet Quarkus-independent.**

This document records the current dependency boundary before code is moved. The target is a framework that runs in an ordinary JVM without Quarkus, CDI container, MicroProfile Config implementation, HTTP server, or message broker. Mutiny may remain an optional API choice only if its use is deliberate and does not force Quarkus into the framework.

## Current findings

The current Maven module `framework/gamelan-engine-core` has these direct dependencies:

| Dependency | Current role | Target location |
|---|---|---|
| `gamelan-engine-spi` | Public engine contracts | Framework |
| `gamelan-plugin-spi` | Plugin contracts | Framework |
| `microprofile-config-api` | Config implementation | Optional config adapter |
| `mutiny` | Async return types | Framework only if retained as a deliberate portable API |
| `slf4j-api` | Logging facade | Framework |
| `quarkus-arc` | CDI container implementation | Quarkus integration module |
| `quarkus-vertx` | Vert.x runtime integration | HTTP/Vert.x adapter |
| `quarkus-junit` and `quarkus-junit-mockito` | Tests | Runtime integration tests only |

The core source currently contains CDI/Quarkus-oriented classes that demonstrate the coupling:

- `MicroProfileConfiguration` uses `ConfigProvider` and `@ApplicationScoped`.
- `WebClientProducer` produces a Mutiny Vert.x WebClient using CDI.
- `EngineBootstrap` relies on CDI injection and `@PostConstruct`.
- `DefaultExecutorClientFactory` injects CDI `Instance<ExecutorClient>`.
- `RpcExecutorDispatcher` is a CDI-managed bean.

The `gamelan-engine-spi` POM also directly declares Jakarta CDI, Jakarta Inject, MicroProfile Config, Jackson Databind 2, and Mutiny. These are not Quarkus artifacts, but they still make the SPI less neutral and should be reviewed individually. Do not remove them mechanically: public types and source imports must be migrated with compatibility in mind.

## Target module boundaries

```mermaid
flowchart TB
  subgraph portable["Portable framework — ordinary JVM"]
    model["workflow model / state"]
    spi["engine + plugin SPI"]
    core["execution core"]
    local["embedded bootstrap / local scheduler"]
    model --> spi
    spi --> core
    core --> local
  end

  subgraph adapters["Optional adapters"]
    config["configuration adapters"]
    persistence["persistence adapters"]
    http["HTTP / Vert.x adapter"]
    cdi["CDI integration"]
    remote["gRPC / Kafka adapters"]
  end

  subgraph hosts["Hosts"]
    app["Plain JVM host"]
    quarkus["Quarkus standalone runtime"]
    cluster["Quarkus distributed runtime"]
  end

  portable --> app
  portable --> adapters
  adapters --> quarkus
  adapters --> cluster
```

The intended dependency direction is:

- Portable framework modules do not depend on Quarkus, Vert.x, CDI implementations, MicroProfile Config implementations, Kafka, Redis, Consul, or a server.
- Optional adapter modules depend inward on framework SPI.
- Runtime modules compose the framework and selected adapters.
- No Quarkus or Vert.x types appear in public framework API signatures.
- Embedded bootstrap must not start network listeners or background infrastructure unless explicitly configured.

## Extraction plan

### M2.1 — SPI neutrality

1. Inventory every public SPI type that imports CDI, Inject, MicroProfile Config, Jackson, Mutiny, Vert.x, or Quarkus types.
2. Classify each dependency as domain contract, portable third-party API, serialization implementation, or hosting concern.
3. Move hosting annotations and config-provider lookups out of SPI.
4. Introduce plain Java constructor/builder configuration contracts where public APIs currently depend on provider lookup.
5. Preserve binary/source compatibility where practical; document any intentional API break.

### M2.2 — Core extraction

1. Move `MicroProfileConfiguration` to a dedicated config adapter module.
2. Move `WebClientProducer` and HTTP client wiring to an optional Vert.x adapter.
3. Replace CDI `Instance<T>` discovery in core with an explicit executor registry/provider contract.
4. Replace `EngineBootstrap` CDI lifecycle with an explicit engine lifecycle facade.
5. Keep CDI producer/observer/lifecycle glue in the Quarkus host module.
6. Move Quarkus test dependencies and Quarkus integration tests out of the framework core test classpath.

### M2.3 — Embedded bootstrap

Provide an explicit plain-Java lifecycle:

```java
try (GamelanEngine engine = GamelanEngine.builder()
        .configuration(configuration)
        .executorRegistry(executorRegistry)
        .persistence(persistence)
        .build()) {
    engine.start();
    WorkflowRunId runId = engine.submit(definition, input);
}
```

This is a target API sketch, not a new API to introduce without reconciling the existing public interfaces. The implementation must own and close only resources it creates; caller-supplied resources remain caller-owned unless ownership is explicitly transferred.

### M2.4 — Verification and enforcement

- Build the portable framework modules with no Quarkus dependencies on their compile or runtime classpaths.
- Add a dependency-boundary CI check that rejects `io.quarkus:*` and `io.vertx:*` in portable modules.
- Test embedded startup, submit, execution, failure, cancellation, and shutdown in a plain JVM.
- Test durable restart recovery using a durable adapter; keep in-memory mode explicitly ephemeral.
- Test that no network port is opened in embedded mode unless a network adapter is enabled.
- Test standalone and distributed Quarkus composition independently.

## Important distinction

Removing `quarkus-arc` from a POM is not enough if source classes still rely on CDI annotations or injection. Similarly, moving a producer class is not enough if a framework public interface still exposes Quarkus or Vert.x types. The extraction is complete only when dependency analysis and plain-JVM integration tests prove the boundary.

## Quarkus 4 implications

Quarkus 4 uses Vert.x 5 and changes its gRPC integration to use the Vert.x gRPC stack. The gRPC server is hosted on the main HTTP server rather than a separate server/port. Keep protocol contracts and executor SDKs independent of that hosting detail. See the official [Quarkus 4 release notes](https://quarkus.io/blog/quarkus-4-0-released/) and [Quarkus 4 migration guide](https://github.com/quarkusio/quarkus/wiki/Migration-Guide-4.0).

## Acceptance criteria

This audit phase is complete when the module move plan is mapped to exact source files and owners. Framework decoupling itself is complete only after M2.1–M2.4 pass. Do not mark the framework as Quarkus-independent before then.


## Implementation progress — executor registry boundary

The first incremental extraction is implemented in the core module:

- `ExecutorClientRegistry` is an immutable plain-Java registry. It accepts an explicit collection, rejects null/blank executor types and duplicate registrations, and exposes read-only lookup.
- `ConfiguredExecutorClientFactory` implements the existing `ExecutorClientFactory` contract using only explicit executor instances and the portable `Configuration` SPI.
- `DefaultExecutorClientFactory` is now a thin CDI adapter. It performs CDI discovery and delegates selection/mapping to the plain-Java factory.
- Unit tests cover explicit resolution, duplicate registration, and missing mappings.

This is a boundary-separation step, **not** completion of M2.2: the core module still contains CDI/Quarkus/Vert.x integrations and still declares Quarkus dependencies. The next extraction tranche should move hosting integrations into dedicated adapter modules, beginning with the CDI/Vert.x event and orchestration paths. A full Maven build and test run remains required before merge.


## Implementation progress — explicit embedded bootstrap

The next additive slice introduces:

- `EmbeddedEngineContext`: a constructor/builder supplied implementation of the engine context contract. Required ports are explicit; application services are resolved from a local typed registry. No CDI lookup, automatic plugin discovery, or listener startup occurs.
- `EmbeddedEngine`: a minimal lifecycle facade that initializes the supplied `WorkflowEngine` once and records NEW/STARTED/FAILED state.
- Unit tests for idempotent start, service lookup, required dependencies, and failed initialization.

This provides a real embedded bootstrap seam while preserving the existing Quarkus-managed bootstrap. It does not yet make the `gamelan-engine-core` artifact Quarkus-free: the module still contains CDI/Quarkus/Vert.x classes and dependencies. The host must also own the lifecycle of the supplied persistence, dispatch, event, and executor services. Full build and test verification is still required.



## Implementation progress — embedded shutdown contract

The embedded facade now implements `AutoCloseable` and has a terminal `STOPPED` state.
On close it stops only registry entries marked `STARTED`, in deterministic reverse
plugin-id order; it continues cleanup when an individual plugin throws and reports
all stop failures as suppressed exceptions. Repeated close is idempotent and restart
after close is rejected. The host continues to own all caller-supplied infrastructure
services. This deliberately does not claim a general `WorkflowEngine.shutdown()`
contract: the current workflow-engine interface has no such method, and no portable
engine-level shutdown semantics have been established yet.

Tests cover plugin stop ordering, inactive-plugin exclusion, failure aggregation,
idempotent close, and restart rejection. CI/build verification is still required.


## Implementation progress — plugin registry neutrality (M2.1)

The plugin registry has been changed from a CDI-managed SPI class into a plain Java component:

- Removed the CDI scope annotation and SLF4J logger from PluginRegistry.
- Kept registration, lookup, unregister, immutable snapshots, and plugin state in the registry.
- Made duplicate registration atomic with putIfAbsent, avoiding the previous check-then-put race.
- Added null validation for plugin metadata and state transitions.
- Added a Quarkus/CDI producer in gamelan-engine-core so the existing Quarkus bootstrap continues to receive an application-scoped registry.
- Added plain JUnit tests for registration, duplicate rejection, lookup, and idempotent unregister.

This removes CDI and logging-provider usage from this specific SPI class; it does not make the entire gamelan-engine-spi artifact neutral. Other SPI types and the module POM still depend on Mutiny, MicroProfile Config, Jakarta APIs, Jackson, and other libraries. Continue the dependency inventory before changing those contracts.


## Implementation progress — portable configuration implementation

The configuration SPI now has an immutable `MapConfiguration` implementation in
`gamelan-engine-spi`. It allows embedded/plain-JVM hosts and tests to supply
configuration without MicroProfile Config or a container. It supports scoped
views and explicit scalar conversion for strings, booleans, numeric primitives
and wrappers, big numbers, durations, URIs, UUIDs, and enums. Unsupported target
types and malformed values fail with an `IllegalArgumentException`; missing
values remain empty and `require` reports a missing key.

The MicroProfile-backed implementation remains in the runtime/core integration
layer. This change does **not** yet remove MicroProfile Config from the SPI
artifact POM: the full SPI source inventory must be checked for provider-specific
annotations and types before that dependency can be safely removed. It also
does not change `PluginConfig` or Quarkus runtime property binding.

Focused JUnit tests cover conversion, nested scopes, missing/invalid values,
unsupported types, and invalid configuration input. CI/build verification is
still required.


## Implementation progress — Jackson SPI dependency narrowing

The SPI source uses Jackson annotations on workflow/model and API DTO types (for
example, `WorkflowDefinition` uses `@JsonProperty`, `@JsonIgnore`, and
`@JsonIgnoreProperties`; response DTOs use `@JsonInclude`). Those annotations
currently define part of the serialized contract, so this tranche deliberately
retains the small `jackson-annotations` dependency for compatibility.

`ExecutorInfo` previously coupled the SPI model to Jackson Databind and JSR-310
by naming concrete `DurationSerializer` / `DurationDeserializer` classes in
annotations. Those implementation annotations have now been removed. The
portable model continues to expose `java.time.Duration`; JSON adapters should
register Jackson's Java-time module (or an equivalent codec) at the boundary
and use its standard ISO-8601 representation. The SPI source should not select
or instantiate a serializer implementation.

The SPI POM no longer exports `jackson-databind` or
`jackson-datatype-jsr310`. Concrete JSON encoding, ObjectMapper configuration,
and Java-time module registration belong in transport/persistence adapters,
not the public SPI.

This is dependency narrowing, not complete serializer neutrality: Jackson
annotations remain embedded in public model types. A later compatibility
migration can move wire DTOs/annotations to a transport module and leave the
core workflow model serializer-agnostic. Maven/CI verification is required;
no local build was run for this change.


## Implementation progress — MicroProfile Config removal

The SPI now defines its own read-only `Configuration` contract and includes
`MapConfiguration` as a plain-Java implementation. The SPI POM no longer
declares `microprofile-config-api`; runtime integrations should adapt their
configuration source to the Gamelan `Configuration` port rather than requiring
MicroProfile Config on the consumer classpath.

This is a dependency declaration cleanup only. The remaining CDI, Mutiny,
validation, OpenAPI, logging, and Jackson-annotation dependencies still require
individual source-level extraction or explicit justification. In particular,
`ReactiveContextPropagator` currently combines Mutiny and CDI APIs and should
move behind a runtime integration boundary before Mutiny can be removed from
the SPI. Full Maven/CI verification is required.


## Implementation progress — request context hosting boundary

The request identity holder is an ordinary Java object. It stores request ID,
optional tenant ID, and optional user ID, but does not declare a CDI scope.
The CDI producer is colocated with `DefaultSecurityContext` in
`gamelan-plugin-spi`, because that module owns the CDI/JWT security adapter and
is present in executor applications that do not depend on the full engine-core
runtime. The producer is an integration adapter; it does not add CDI APIs to the
`RequestContext` type itself.

`ReactiveContextPropagator` is moved from the SPI source set into the runtime/core
source set. It is a Mutiny + CDI integration utility, not a portable engine
contract. Its package name remains stable for source compatibility within
runtime consumers, but the class is no longer provided by the SPI artifact.

The SPI now also provides immutable `RequestContextSnapshot` values. A request
holder can capture a snapshot and restore it into a distinct holder. The snapshot
contains request ID, optional tenant ID, and optional user ID; it has no CDI,
Mutiny, thread-local, or executor dependency. It is an explicit hand-off value,
not an automatic propagation mechanism. A runtime adapter must still define
scope installation and cleanup for success, failure, and cancellation, and must
never share a mutable request holder across concurrent tasks.


## Implementation progress — scoped Quarkus request context tasks

The unsafe `ReactiveContextPropagator` in `gamelan-engine-core` has been removed. Its implementation installed values into a request-scoped bean on a deferred worker thread, did not restore prior values, and did not terminate an owned request context.

The replacement `QuarkusRequestContextTaskDecorator` is located in `runtime/gamelan-engine`, where Quarkus Arc is an intentional runtime dependency. It decorates individual `Runnable`, `Callable`, and `Supplier` tasks with an immutable `RequestContextSnapshot`:

- When no Arc request context is active, it activates one, installs the snapshot, runs the task, and terminates the context in `finally`.
- When a request context is already active, it captures the prior snapshot, installs the nested snapshot, runs the task, and restores the prior identity in `finally`.
- The task wrapper creates no scope until the task actually executes, so cancellation before execution does not leak a scope.

The adapter also provides `withContext(snapshot, pipeline)` for Mutiny `Uni` pipelines. The runtime engine includes `quarkus-smallrye-context-propagation` so Arc/CDI context is propagated through Mutiny operator callbacks while the request scope remains alive until terminal cleanup. Tests cover thread hops, success, failure, and cancellation in addition to nested scope restoration, worker-thread reuse, and concurrent tenant isolation. The task wrappers remain available for executor callbacks outside a Mutiny subscription.

See [request-context-propagation.md](request-context-propagation.md) for the runtime contract and usage.


## Implementation progress — remove Quarkus runtime dependencies from engine core

The engine-core source inventory no longer imports Quarkus or Vert.x implementation
types. The module now keeps the Jakarta CDI and MicroProfile Config APIs it uses
for its existing managed-bean integration, but no longer declares Quarkus Arc or
Quarkus Vert.x as compile/runtime dependencies.

- Removed `quarkus-arc` and `quarkus-vertx` from the Maven dependency graph.
- Removed the matching Gradle API dependencies so consumers do not inherit either
  runtime implementation from engine-core.
- Kept Quarkus JUnit test dependencies because the existing integration tests
  intentionally run under Quarkus. This is a test-host dependency, not a runtime
  dependency of the published core artifact.

This is a dependency-boundary increment only. It does not yet make the entire
framework Quarkus-free: other framework modules and SDKs still need their own
source and dependency audits, and the plain-JVM end-to-end acceptance example
remains outstanding.


## R1 implementation checkpoint — 2026-12-10

The initial dependency table and source inventory above describe an earlier repository snapshot. The following is the current state after PRs #164 and #166 and supersedes conflicting dependency claims in the earlier sections.

### Current engine-core dependency boundary

| Concern | Current state | Remaining work |
|---|---|---|
| Quarkus Arc implementation | Removed from engine-core Maven and Gradle compile dependencies | Keep CDI implementation in runtime host only |
| Quarkus Vert.x implementation | Removed from engine-core Maven and Gradle compile dependencies | Keep Vert.x transport and hosting in runtime adapters |
| Jakarta CDI API | Still a direct engine-core dependency; source includes CDI annotations and field injection | Replace framework bean discovery/injection with explicit construction; move producers/observers to runtime |
| MicroProfile Config API | Still a direct engine-core dependency | Replace provider access with portable configuration SPI; keep MP adapter in runtime |
| Mutiny | Still part of SPI/core async API | Deliberate portability decision; do not claim a JDK-only dependency surface |
| Quarkus test libraries | Remain test-scoped in engine-core | Later move integration-only tests to runtime adapter modules where practical |

### Concrete orchestration blockers

1. `framework/gamelan-engine-core/.../core/orchestration/WorkflowOrchestrator` is in the framework artifact but uses `@ApplicationScoped` and field-level `@Inject`. It reads run updates and drives node execution, so its orchestration role is not merely an optional web adapter.
2. `runtime/gamelan-engine/.../workflow/WorkflowOrchestrator` is a second implementation. It uses Quarkus `@Startup`, CDI, Vert.x event-bus consumers and runtime dispatch/admission services. The two classes have overlapping names and responsibilities; establish one portable orchestration driver and keep transport/event subscriptions as adapters.
3. `runtime/gamelan-engine/.../engine/impl/DefaultWorkflowRunManager` implements the SPI run manager but is CDI-managed and relies on Vert.x Mutiny event bus, runtime commit services, CDI-managed repositories/services, Micrometer and retry management. It is not currently a plain-JVM composition root.
4. `DefaultEngineContext` is a runtime CDI implementation and calls `CDI.current()` for service lookup. It must remain in the Quarkus adapter; embedded mode must use the explicit `EmbeddedEngineContext` service registry.
5. `EmbeddedEngine` only initializes a supplied `WorkflowEngine` and stops started plugins. It does not currently submit a workflow, run the orchestrator, or own a local task/result loop. Treat it as a lifecycle seam, not proof of embedded workflow execution.

### Required next extraction

Do not add a sample that mocks `WorkflowEngine` or only asserts lifecycle transitions. First introduce a portable, constructor-wired orchestration driver and a runtime-side adapter for event-bus/startup wiring. Then extract run submission and local dispatch/result delivery behind explicit contracts. The plain-JVM example follows only when it can execute the same workflow model and state transitions as the Quarkus runtime.

Validation evidence for this checkpoint: source and dependency declarations were inspected on main after PRs #164 and #166. No plain-JVM end-to-end execution test has been run yet.


## R1 queue contract extraction (in progress)

- The queue API now has a portable SPI home at `tech.kayys.gamelan.engine.queue.TaskQueuePort`.
- Delivery ownership (message ID, lease ID, lease expiry, fencing token), delivery-attempt metadata, defer/acknowledge/renew operations, and queue statistics are part of that contract.
- Runtime queue implementations remain adapters. The old `tech.kayys.gamelan.scheduler.TaskQueue` and `TaskQueueMetadata` types are compatibility aliases/facades; new consumers should depend on the SPI package.
- `TaskWorker` and the queue stats resource consume the portable port. This does not yet make the worker portable: its scheduling, executor selection, dead-letter policy, lifecycle, and Quarkus configuration still live in the runtime.
- Follow-up: add a portable worker coordinator and adapter conformance tests without moving Redis, filesystem, JSON serialization, CDI, or Quarkus concerns into SPI.


## R1 worker decomposition — lease renewal coordinator

- Extracted the per-delivery dispatch/lease state machine from `TaskWorker` into `TaskLeaseRenewalCoordinator`.
- The coordinator owns dispatch timeout, periodic lease renewal, rejection/error handling, and cancellation of stale dispatch subscriptions when lease ownership is lost.
- `TaskWorker` now delegates dispatch lifecycle and retains queue consumption, admission/selection, dead-letter policy, worker controls, and in-flight drain tracking.
- The worker still controls shutdown ordering: stop accepting new deliveries, drain accepted work, then stop the renewal scheduler. The coordinator also has an idempotent container shutdown hook.
- This is a runtime decomposition, not yet a portable worker. Scheduler configuration and Quarkus lifecycle remain runtime-owned.
