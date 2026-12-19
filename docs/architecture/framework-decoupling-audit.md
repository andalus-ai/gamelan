# Framework decoupling audit

**Status: audit and extraction plan — not yet Quarkus-independent.**

**Current snapshot pointer (2026-12-19):** use [dependency-boundaries.md](dependency-boundaries.md) for the latest reconciled Maven declaration-level status. Sections below include dated/historical inventories and incremental implementation notes; do not treat an older class/dependency list as current without checking the current POMs, Gradle files and source tree.

This document records the current dependency boundary before code is moved. The target is a framework that runs in an ordinary JVM without Quarkus, CDI container, MicroProfile Config implementation, HTTP server, or message broker. Mutiny may remain an optional API choice only if its use is deliberate and does not force Quarkus into the framework.

## Historical baseline findings (superseded)

The following dependency list and source inventory were recorded during the initial audit and are historical, not a statement of the current repository state. In particular, the old claim that `gamelan-engine-core` directly depends on Quarkus Arc and Quarkus Vert.x is no longer accurate for its current Maven compile/runtime dependency declarations. Use the current snapshot below as the source of truth.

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

## Current repository snapshot — 2026-12-17

This snapshot was refreshed against the current `main` branch's Maven and Gradle module declarations and selected source files. It supersedes the initial dependency table above and any older progress note that conflicts with it.

### Dependency declarations: Maven versus Gradle

| Module | Maven direct dependencies relevant to portability | Gradle direct dependencies relevant to portability | Assessment |
|---|---|---|---|
| `gamelan-engine-core` | `gamelan-engine-spi`, `gamelan-plugin-spi`, `jakarta.enterprise.cdi-api`, `microprofile-config-api`, `mutiny`, `slf4j-api`; Quarkus JUnit artifacts are test-scoped | Same API/runtime categories; Quarkus JUnit artifacts are test-scoped | No direct Quarkus Arc or Quarkus Vert.x dependency is declared in the current engine-core Maven or Gradle dependency block. CDI, MicroProfile Config, Mutiny and logging remain direct framework compile/API dependencies. |
| `gamelan-engine-spi` | `mutiny`, `slf4j-api`, `jakarta.enterprise.cdi-api`, `jakarta.inject-api`, `jackson-annotations`, `jakarta.validation-api`, `microprofile-openapi-api` | `mutiny`, `slf4j-api`, `jakarta.enterprise.cdi-api`, `jakarta.inject-api`, `microprofile-config-api`, `microprofile-openapi-api`, Jackson annotations/databind/JSR-310, Jakarta Validation | The Maven and Gradle declarations are materially inconsistent. The Gradle SPI currently exports additional MicroProfile Config, Jackson Databind and Jackson JSR-310 dependencies that are not listed in the Maven SPI dependency block. This is a release and consumer-classpath risk, not merely a documentation discrepancy. |

The table describes declared direct dependencies, not a resolved transitive dependency tree. A final portability gate must inspect resolved Maven and Gradle runtime/compile classpaths for each published framework artifact, including dependency scopes and optionality.

### Source-level evidence confirmed in this snapshot

- `framework/gamelan-engine-core/.../core/orchestration/WorkflowOrchestrator` is constructor-wired and has no CDI annotations or field injection in the inspected source. The earlier audit's claim that this class itself is CDI-managed is stale.
- `framework/gamelan-engine-core/.../core/executor/RpcExecutorDispatcher` is a plain constructor-wired Java class, not a CDI bean.
- `framework/gamelan-engine-core/.../core/metrics/PluginMetricsCollector` still carries `@ApplicationScoped`, so CDI remains in framework core source and its direct dependency is not currently removable without moving or adapting this component.
- SPI model types such as `WorkflowDefinition` and `ExecutorInfo` still use Jackson annotations. These annotations are part of the current public model contract and need a compatibility plan before being removed or relocated.
- `EmbeddedEngine` remains a lifecycle seam; it is not by itself evidence of complete plain-JVM workflow submission and execution.


### Additional SPI source evidence — plugin management and public API leakage

A targeted inspection of the current `gamelan-engine-spi` production sources confirms that the portability issue is not limited to dependency declarations:

- `engine/plugin/PluginManager.java` is a concrete `@ApplicationScoped` class with field-level `@Inject` dependencies, including CDI `Instance<EventBus>` and `Instance<EventPublisher>`. It imports Mutiny and SLF4J.
- The same `PluginManager` performs filesystem directory creation and scanning, JAR class-loader management, and `ServiceLoader` discovery. Its discovery path blocks inside a Mutiny supplier using `.await().indefinitely()`. These are plugin-host/runtime implementation concerns, not SPI contract responsibilities.
- `engine/plugin/PluginService.java` already declares a plugin-management interface, but the inspected concrete `PluginManager` declaration does not implement it. This is a contract/implementation alignment issue to resolve before relocating the manager.
- `engine/plugin/PluginRegistry.java` and `engine/plugin/impl/DefaultPluginContext.java` are constructor-wired Java implementations in SPI. They need separate review; their existence alone does not justify moving all plugin types.
- Mutiny is part of the public API, not merely an implementation dependency: `WorkflowRunManager`, `EventPublisher`, `PluginService`, `NodeTypePlugin` and `WorkflowDefinitionService` expose `Uni` in signatures. A Mutiny removal therefore requires a deliberate compatibility/versioning plan.
- Jackson annotations appear directly on the public `WorkflowDefinition` and `ExecutorInfo` models. Their current wire shape must be protected by serialization fixtures before annotations are relocated.
- The inspected `ValidationResult` is a plain Java record and does not itself use Jakarta Validation. This is not sufficient evidence to remove the Jakarta Validation dependency; a complete source scan is still required.

**Recommended first extraction:** move the concrete plugin host/manager implementation and its filesystem/class-loader lifecycle to an engine implementation or runtime module, while retaining the plugin contracts and plain Java registry primitives in the portable layer where appropriate. First align `PluginManager` with `PluginService`, identify all consumers, and preserve package/API compatibility intentionally. Do not move `PluginRegistry`, `PluginContext`, or all plugin SPI types as a bulk operation.

This is a targeted source inspection, not an exhaustive import scan of every SPI source file. It records confirmed blockers and narrows the next implementation task without overstating the inventory.

### Dependency families still requiring source-level disposition

The current SPI Maven declaration directly exposes CDI, Inject, Mutiny, Jackson annotations, Jakarta Validation, MicroProfile OpenAPI and SLF4J. The Gradle declaration additionally exposes MicroProfile Config and Jackson Databind/JSR-310. Engine core directly exposes CDI, MicroProfile Config, Mutiny and SLF4J in both build systems. These are confirmed declaration-level facts; this audit does not yet claim that every declared API is used by production source or that every source import has been exhaustively mapped.

For each API, the next source inventory must identify exact production files and public signatures, then classify it as:

1. **Domain contract** — replace with JDK-only validation/metadata or a Gamelan-owned abstraction where practical.
2. **Serialization contract** — move transport annotations to wire DTOs/adapters, with compatibility fixtures for existing JSON.
3. **Async contract** — decide explicitly whether Mutiny is an accepted portable API dependency or whether the framework should expose `CompletionStage`/JDK Flow and keep Mutiny in adapters. Do not mix return types casually or break public APIs without a versioned migration.
4. **Hosting concern** — move CDI scopes, injection, producers, observers and lifecycle annotations to runtime integration modules; keep plain constructor factories in framework.
5. **Documentation concern** — keep OpenAPI annotations and generated API descriptions at the HTTP/API adapter boundary, not in the engine domain model.

### Corrected next steps

1. Reconcile Maven and Gradle declarations for every `framework/*` module. Add a parity check so the two published build paths cannot silently expose different APIs.
2. Generate and archive resolved dependency reports for compile and runtime classpaths, rather than inferring the tree from POM declarations.
3. Complete an exhaustive production-source import inventory for CDI, Inject, MicroProfile Config/OpenAPI, Mutiny, Jackson, Validation, SLF4J, Quarkus and Vert.x. Exclude test sources from production findings and report them separately.
4. Move the remaining CDI-managed framework-core components (starting with `PluginMetricsCollector`) to explicit construction or runtime adapters, based on their actual consumers.
5. Establish the serialization migration plan for Jackson annotations and API DTOs before changing the SPI surface.
6. Add ordinary-JVM compile and end-to-end execution tests for the portable framework artifacts, with no Quarkus container or test harness on their classpath.
7. Enforce the intended dependency policy in CI against both Maven and Gradle resolved graphs.

**Status:** framework portability is not yet achieved. The current snapshot corrects stale claims but does not claim a complete source inventory, resolved dependency-tree audit, Maven/Gradle parity, or plain-JVM end-to-end proof.


## Plugin host port extraction — staged migration

The first code step introduces `PluginHost` as the lifecycle/discovery port in engine SPI. `PluginService` remains the aggregate API exposed to plugin clients and now composes that port with service registration and event publication. The existing CDI-managed `PluginManager` implements the port, while `DefaultPluginService` depends on the port rather than importing the concrete manager.

This is an inversion seam, **not yet a completed framework extraction**. The concrete manager still resides in `gamelan-engine-spi` and still owns filesystem scanning, JAR/classloader lifecycle, ServiceLoader discovery, CDI field injection and blocking Mutiny waits. `PluginClassLoader` is also still exposed by `PluginRegistry.LoadedPlugin`; that coupling must be removed or deliberately adapted before relocating the loader implementation.

Next migration gates:

1. Inventory every production and test consumer of `PluginManager`, `PluginClassLoader`, `DefaultPluginContext` and `PluginRegistry.LoadedPlugin`.
2. Replace the concrete classloader reference in registry state with a host-neutral lifecycle handle or keep loader ownership wholly inside the host.
3. Move `PluginManager`, `PluginClassLoader` and filesystem discovery into a dedicated runtime/plugin-host implementation module; keep plugin contracts and the registry portable.
4. Relocate CDI wiring and `DefaultPluginService` to the runtime integration layer without creating a dependency from plugin SPI back to runtime.
5. Replace nested `.await().indefinitely()` calls in discovery with composed asynchronous operations or an explicitly isolated blocking boundary.
6. Verify Maven and Gradle module graphs, plugin lifecycle behavior, JAR isolation/unload behavior, and downstream source/binary compatibility before removing the old concrete package.

No plugin-host implementation has been moved in this step, and no compatibility break is intended by the new port.


## Plugin registry host-neutral state

`PluginRegistry.LoadedPlugin` now contains only the plugin instance, plugin metadata and lifecycle state. It no longer stores or exposes `PluginClassLoader`. The plugin host remains the sole owner of classloader instances and their close/unload lifecycle, using its existing host-side map.

This removes an implementation-type dependency from registry state without moving the classloader implementation yet. The registry still holds a plugin instance, which is part of its purpose as the in-memory index of loaded plugins. A later extraction must map any consumers of `PluginClassLoader` and `PluginManager` before relocating the host implementation.

The constructor and getter change is a source/binary API change for consumers that directly instantiated `LoadedPlugin` with a classloader or called `getClassLoader()`. This is an internal nested runtime record in the current codebase, but downstream use has not been exhaustively proven absent. Treat release compatibility as requiring a migration note and compile verification against known consumers; do not claim binary compatibility.


## Implementation progress — plugin host implementation moved to runtime

The concrete plugin-host implementation has been moved out of `gamelan-engine-spi` and into `runtime/gamelan-engine` while preserving its Java package:

- `PluginManager` and `PluginClassLoader` now live in the Quarkus runtime module, where CDI injection, filesystem/JAR discovery, classloader lifecycle and runtime logging belong.
- `PluginHost`, `PluginRegistry`, plugin contracts and the `DefaultPluginService` delegation seam remain in the framework-facing modules.
- The runtime module already depends on engine SPI and plugin SPI and already provides the CDI/Quarkus runtime dependencies required by the moved implementation; no new framework dependency was added.

This is an intentional artifact-boundary change: consumers that instantiate `PluginManager` or `PluginClassLoader` must depend on the runtime artifact, not only `gamelan-engine-spi`. The package names are unchanged, but the classes are no longer present in the SPI artifact. The plugin host still exposes Mutiny in `PluginHost`, and its discovery implementation still contains blocking waits; those are separate follow-up items. Consumer compilation and plugin JAR load/unload tests must pass before release. No local build was run for this change.


## Implementation progress — CDI plugin service composition moved to runtime

The CDI-managed plugin service composition has been moved from the framework plugin API artifact into `runtime/gamelan-engine`, preserving its Java package names:

- `DefaultPluginService` now lives in the Quarkus runtime module and composes the `PluginHost`, `DefaultServiceRegistry`, and `DefaultEventBus` beans there.
- `DefaultServiceRegistry` and `DefaultEventBus` are runtime-provided CDI implementations rather than classes shipped by the plugin SPI artifact.
- `PluginService`, `PluginHost`, `ServiceRegistry`, and `EventBus` remain the framework-facing contracts.
- The implementation classes retain their existing package and class names to reduce source changes for runtime consumers, but their artifact location changes. Consumers using these concrete classes must depend on `gamelan-engine`; they are no longer supplied by `gamelan-plugin-spi` alone.

This change intentionally does not remove CDI from the entire `gamelan-plugin-spi` dependency graph: other classes in that artifact still require a separate source inventory. Nor does it make `PluginService` a framework-neutral contract while it extends Mutiny-based APIs. Verify Maven and Gradle builds, CDI bean discovery/ambiguity, plugin service injection, and downstream consumers before release. No local build was run for this change.
