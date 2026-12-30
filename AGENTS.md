# Gamelan — Agent and contributor guide

## Project identity

Gamelan is a generic, embeddable and distributed workflow execution engine. It provides workflow execution semantics, lifecycle management, scheduling, persistence contracts, recovery, executor coordination, and extension points.

Gamelan is independent of Andalus, Wayang, and any particular agent framework or workflow designer. Integrations consume Gamelan through its stable APIs and SDKs; Gamelan must not import those products or embed their domain models.

## Non-negotiable architecture

1. **Framework is plain Java.** Framework modules must be usable in an ordinary JVM application without Quarkus being present.
2. **Quarkus is an optional production host/integration layer.** Quarkus provides application lifecycle, CDI integration, configuration, HTTP/gRPC hosting, persistence integrations, messaging, health, metrics, tracing, and native packaging.
3. **Three first-class modes:** embedded library, standalone runtime, and distributed runtime. All share the same workflow model and execution semantics.
4. **Ports and adapters:** persistence, scheduler, executor registry, transport, service discovery, clock, and event publication are SPI contracts. Concrete integrations live in adapters/runtime modules.
5. **No infrastructure is mandatory for embedded mode.** In-process execution must not require Kafka, Redis, Consul, gRPC, or a network listener.
6. **Durability is explicit.** In-memory persistence is ephemeral; crash recovery requires a durable persistence adapter.
7. **No exactly-once claims for arbitrary side effects.** Use idempotency keys, conditional state transitions, leases/fencing tokens, and compensation where required.
8. **One Quarkus version source.** Maven and Gradle platform/plugin versions must align; no child module may pin a different Quarkus BOM or extension version.

See docs/architecture/runtime-modes.md for diagrams, deployment contracts, and lifecycle sequence.

## Repository layers

- framework/: portable domain, engine SPI, execution core, DAG contracts, plugin/executor SPI, and local SDK primitives.
- runtime/: Quarkus hosting, orchestration services, persistence adapters, executor registry implementations, protocols, and optional integrations.
- sdk/: local and remote client/executor SDKs.
- examples/: examples and integration/system tests.
- build-logic/, gradle/: Gradle conventions and module catalog.

Do not move Quarkus-specific runtime behavior into framework/ to simplify wiring. Add a runtime adapter instead.

## Development conventions

- Use Java 25 for compilation (Quarkus 4 requires Java 21 minimum; Java 25 is the project target).
- Preserve existing public API compatibility unless a breaking change is explicitly planned and documented.
- Prefer Java records for immutable DTOs where appropriate; avoid introducing Lombok into new framework APIs.
- Keep reactive and blocking boundaries explicit. Never block an event-loop thread.
- Keep node-level typed ports (NodeDefinition.inputs/outputs) distinct from workflow-level inputs/outputs. Model data flow with WorkflowDefinition.bindings; never overload dependsOn or conditional transitions to represent a value mapping. Canonical validation and CompiledWorkflowDefinition must account for binding prerequisites. Do not claim runtime value materialization until executor input mapping consumes the compiled binding plan.
- Validate configuration and workflow definitions at boundaries. Keep mandatory definition invariants in `WorkflowDefinitionValidator`; `WorkflowDefinition.validate()` remains a compatibility facade, while runtime admission and compilation call the same canonical validator. Plugins may add policy diagnostics but must not replace core correctness checks. Runtime validation invokes optional policy plugins only after canonical validation succeeds; malformed definitions must not be sent through plugin policy traversals. Keep execution dependencies (`NodeDefinition.dependsOn()`) distinct from conditional control transitions (`NodeDefinition.transitions()`); plugin adapters must expose both without substituting one for the other. After canonical DAG validation, runtime validator adapters should pass the immutable `DependencyTopology` snapshot from `CompiledWorkflowDefinition` to policy plugins; plugins must consume it when present and retain legacy dependency/transition graph adaptation only for standalone callers without a compiled snapshot. Do not repeat canonical cycle detection when a compiled topology is supplied, and do not make framework SPI depend on runtime compiler classes.
- Use structured errors and stable error codes; do not expose secrets or internal stack traces in API responses.
- Keep modules small and dependency direction acyclic.
- Add unit tests for domain/state-machine behavior and integration tests for adapters and runtime behavior.
- Use Testcontainers only for tests that genuinely require external infrastructure.
- Ensure graceful shutdown and resource ownership are explicit.

## Quarkus 4 migration rules

- Central platform target is Quarkus 4.0.1 for this migration branch.
- Read the official Quarkus 4 migration guide: https://github.com/quarkusio/quarkus/wiki/Migration-Guide-4.0
- Review Jackson 3 changes, Vert.x 5/Mutiny bindings, reactive SQL drivers, Hibernate ORM/Reactive, and the Quarkus gRPC stack.
- Do not mechanically replace imports without checking semantics.
- Keep the gRPC protocol contract independent from the Quarkus server/client adapter.
- For the separate Quarkus gRPC server, authenticate bearer metadata with a `GrpcSecurityMechanism` and a dedicated `IdentityProvider` that verifies tokens with SmallRye `JWTParser`; do not assume the HTTP `quarkus-smallrye-jwt` mechanism authenticates separate-server gRPC calls. Keep `mp.jwt.verify.*` configuration and the SmallRye JWT index dependency explicit in runtime hosts.
- Validate all extension availability before adopting Quarkus-specific extensions.
- Run Maven and Gradle verification separately; one build succeeding does not establish the other.

## Required checks for changes

1. Identify affected modules and confirm dependency direction.
2. Add/update unit tests for changed behavior.
3. Run the narrowest relevant module tests, then the root profile/build.
4. Verify embedded framework modules without Quarkus dependencies.
5. Verify standalone and distributed profiles separately.
6. Update architecture/API docs and examples when contracts change.
7. Report commands run, tests passed/failed/skipped, and known limitations accurately.

## Pull request expectations

- Keep changes phase-scoped and reviewable.
- Describe architectural impact and compatibility implications.
- Include migration notes for dependency or SPI changes.
- Never claim a build or test passed unless it was actually run.


## Agentic workload priority and Andalus boundary

See [Andalus integration and capability ownership boundary](docs/architecture/andalus-integration-boundary.md).

Gamelan prioritizes agentic workloads for engineering and production qualification while remaining a semantics-neutral workflow engine.

- Agentic is a workload/qualification profile, **not** a new workflow mode. Keep DAG, FLOW and STATE as the workflow modes; do not add an AGENTIC mode.
- Andalus owns agent definitions, reasoning, planning, agent lifecycle, model/provider routing, tools, MCP/A2A, memory, conversation context and agent-specific policies.
- Gamelan owns workflow compilation, graph/port contracts, run lifecycle, scheduling/dispatch, durable state, recovery, generic retries/deadlines/cancellation/suspension, joins and worker coordination.
- Gamelan MUST NOT depend on Andalus, an LLM provider, agent memory, MCP or agent-specific domain types. Invoke agents only through generic executor contracts and explicit versioned envelopes.
- Andalus MUST remain usable without Gamelan. Gamelan MUST remain useful for non-agent workflows without Andalus.
- Before introducing a run manager, scheduler, compiler, graph model, checkpoint store, retry/cancellation coordinator or recovery service, search existing modules and adapters. There must be one authoritative implementation per semantic responsibility.
- Test Gamelan's generic guarantees first with demanding agentic workloads: dynamic bounded fan-out, joins, human signals, long-running tasks, duplicate delivery, worker loss, restart, cancellation races, deadlines, idempotency and recovery.


The cross-project capability inventory and consolidation register is maintained in [Andalus Framework](https://github.com/andalus-ai/andalus-framework/blob/main/docs/architecture/CROSS_PROJECT_CAPABILITY_CONSOLIDATION.md). Use it to check ownership and existing overlaps before adding new workflow or execution abstractions. Gamelan's internal compiler/validator/topology overlaps must also be consolidated under one authoritative compiled workflow representation.


## Executor workload ownership security

- Keep executor ownership as a separate immutable security binding; never encode it only in mutable `ExecutorInfo.metadata`.
- The portable ownership model and repository contract belong in `framework/gamelan-engine-spi`; JWT claim extraction, persistence, transactions, and gRPC enforcement belong in runtime adapters.
- A release-scoped workload identity must be created only from verified issuer/subject/tenant/release/workload claims. The `gamelan-executor` role alone never authorizes arbitrary executor IDs.
- Ownership claims must be atomic across replicas, idempotent only for the same stable owner and executor type, and must never transfer a retained or revoked ID to another owner implicitly.
- Preserve the existing strict `executor_id` token mode until release-scoped persistence and all RPC authorization tests are complete. Fail closed when the ownership store is unavailable.
- Keep task broker ownership, queue fencing, and workflow execution-token validation independent from executor ownership.

## PostgreSQL executor ownership persistence

- In distributed mode, PostgreSQL is the sole authority for workload-to-executor ownership. Redis executor discovery/cache data must never be used to authorize ownership.
- Claims use a unique executor ID and an insert-first transaction; never implement check-then-insert with an application lock or upsert that rewrites the owner.
- A conflict is idempotent only for the same issuer, subject, tenant, release, workload, and normalized executor type while the binding is ACTIVE.
- Revocation is owner-checked and leaves a permanent tombstone. Workload-mode unregister revokes the binding; do not delete or recycle ownership rows as part of ordinary executor unregister/cleanup.
- Persist successful claim/revocation audit events in the same transaction as the ownership transition. Never persist bearer tokens or mutable endpoint metadata in the ownership record.
- Keep this adapter in the distributed runtime; do not pull PostgreSQL/Quarkus dependencies into framework SPI or plain embedded mode.

## Workload-scoped executor RPC identity

- Workload-scoped mode must remain explicitly opt-in until every executor RPC in both runtime service implementations enforces persisted ownership and the complete integration suite passes.
- Both engine and distributed executor service implementations must call the shared asynchronous authorization policy before registry, broker, or run-state access. Registration claims ownership before registry publication.
- Capture verified JWT claims once at RPC entry and retain that immutable caller identity for the lifetime of streaming callbacks; authorize every heartbeat, ACK, and result message in client/bidirectional streams.
- ACK and result protocol messages must carry the executor ID in workload-scoped mode; never infer which of several workload-owned executors sent a message.
- New protobuf identity fields must use unused field numbers and remain backward-compatible with strict per-executor JWT clients.
- Registration must atomically claim ownership before publishing the executor to the registry. All other RPCs must verify an ACTIVE binding before touching registry, broker, or run state.
- Ownership checks do not replace queue lease/fencing validation or workflow execution-token validation.


## Documentation accuracy and current architecture

- Treat current source, tests, Maven/Gradle module catalogs and active runtime configuration as the source of truth. Historical roadmap/audit snapshots must be labeled with their date and must not be repeated as current facts without rechecking.
- Keep README, architecture, roadmap and contributor instructions synchronized. The root README is the public orientation; `docs/goal_architecture.md` is the architecture overview; `docs/ROADMAP.md` is the implementation/status authority; `docs/next-step.md` is only a pointer.
- Do not claim the framework is fully Quarkus/CDI/MicroProfile-free or that plain-JVM embedded end-to-end execution is proven until dependency-boundary checks and real workflow integration tests establish it. Current Maven declarations still include CDI/MicroProfile/Mutiny APIs in framework modules; verify Gradle and resolved dependency graphs independently.
- Java 25 is the selected compiler target and Quarkus 4.0.1 is the current centrally aligned platform version. Check both Maven and Gradle configuration when changing either.
- Gamelan owns workflow semantics and durable orchestration. Andalus owns agent identity, reasoning, models, tools, memory and agent lifecycle. Wayang owns authoring and composition. Keep all three independently usable and avoid duplicate run managers, compilers, schedulers, graph models or recovery systems.
- DAG, FLOW and STATE remain the workflow modes. Agentic is a workload qualification profile, not a fourth mode.
- Keep executor ownership, tenant isolation, role/scope authorization, queue lease/fencing and workflow execution-token validation as separate security controls. Workload-scoped executor authorization remains disabled until every relevant RPC path in both service implementations enforces persisted ownership and integration tests pass.
- Documentation status must distinguish source presence from test proof and production qualification. Never claim a build, test, crash-recovery guarantee or security control passed unless it was actually verified.


## PostgreSQL executor ownership integration tests

- Test the distributed ownership adapter against real PostgreSQL with Testcontainers; mocks cannot establish unique-index arbitration, transaction visibility, or concurrent revocation behavior.
- Assert competing workload claims have exactly one winner, same-owner/type retries are idempotent only while ACTIVE, conflicting owners/types never receive the existing owner's record, and revoked IDs remain reserved.
- Assert claim/revocation audit rows commit exactly once with their ownership transition.
- Keep these tests isolated with their own database/schema and run them serially when they share a database.
- Do not describe a test as restart coverage unless the test actually restarts the application/database or proves persisted state across a new repository/application instance.


## Retry recovery and scheduler durability

- Persisted node-execution snapshots, including tenant-scoped `retryAt` and attempt, are the authoritative retry state. Recovery must be able to rebuild scheduling state from those snapshots without relying on a wake-up outbox row still existing.
- `InMemoryRetryManager` is the default and is process-local. Never describe it as durable; after a restart, the active-run recovery sweep must reconstruct pending schedules from persisted snapshots.
- `RedisRetryManager` is conditional on `gamelan.scheduler.mode=redis`. Its sorted-set queue and expiring processing claims are a separate scheduler durability mechanism, not a replacement for persisted workflow state.
- Tests with mocked repositories or Redis commands establish unit behavior only. Claim PostgreSQL retry recovery only after persisted PostgreSQL state is exercised across fresh recovery-service/repository instances, including both future-retry scheduling and due-retry wake-up publication after outbox acknowledgement/removal. These tests prove scheduler requests, not durable scheduler execution. Claim Redis manager-restart recovery only after a real Redis integration test proves that a fresh manager can restore an expired processing claim and redeliver the tenant/attempt-aware entry. This is at-least-once delivery: a crash after publish but before acknowledgement can produce a duplicate. Do not call this Redis-server restart/persistence coverage; that requires a separate test that restarts Redis with persistence enabled and verifies the sorted-set state survives.
- Keep retry scheduling tenant-aware and attempt-aware. Repeated recovery must be idempotent, and discovery must not itself increment the node attempt.
- Do not add a retry table or change outbox semantics until the PostgreSQL snapshot/recovery integration proves the existing design insufficient.
## gRPC adapter CDI ownership

- A CDI bean required by a protocol adapter must be discoverable from the protocol artifact itself; do not make remote SDK consumers depend on the full engine solely to obtain an adapter's producer.
- Keep legacy Jackson 2 compatibility local to the module that owns the Jackson 2 consumer and declares `jackson-databind` dependencies. Quarkus 4's Jackson 3 extension does not by itself provide `com.fasterxml.jackson.databind.ObjectMapper`.
- Keep the mapper's `JavaTimeModule` support and a focused round-trip test for `Instant` and `Duration`. Verify that the protocol module's Jandex index exposes the CDI producer to downstream Quarkus applications.
- Do not add `gamelan-engine` to an SDK/example application just to satisfy `GrpcMapper` injection; that would invert the dependency boundary.


- Redis retry durability tests must distinguish manager-instance replacement from Redis-server restart. For the latter, run Redis with AOF enabled and force a server-process restart while preserving its data directory; assert both retry and processing sorted-set members/scores survive before testing expired-claim recovery. A test that only replaces `RedisRetryManager` while Redis remains alive is not server-restart persistence evidence.
- Keep the Redis retry contract explicit: delivery is at-least-once across the publish/ack crash window. Never describe the queue as exactly-once; consumers must tolerate duplicate retry notifications.
- When adding integration-test fixtures, compile the complete Maven test source set. Quarkus 4's `@InjectMock` import is `io.quarkus.test.InjectMock`; add direct test-scope dependencies for test-only utility classes rather than relying on incidental transitive dependencies.


## Quarkus integration-test configuration

- Put Quarkus build-time properties and `@IfBuildProperty` selector values in `QuarkusTestProfile.getConfigOverrides()`. A `QuarkusTestResourceLifecycleManager.start()` override arrives too late to change augmentation-time configuration.
- Keep test-resource overrides for runtime values such as Testcontainers JDBC/reactive URLs, credentials, and pool sizing. Do not rely on a runtime test resource to activate CDI alternatives or disable build-time Dev Services/Flyway features.
## gRPC request identity interceptor scope

- Apply `@AuthenticatedRequestContext` to each authenticated gRPC RPC method, never to the service class. Quarkus-generated `bindService()` setup is not an authenticated request and must not invoke request-scoped `SecurityIdentity` access.
- The annotation target must include `TYPE` because the CDI interceptor class itself carries the interceptor binding; application services must apply it to RPC methods only, never to the service class. Quarkus-generated `bindService()` setup is not an authenticated request and must not invoke request-scoped `SecurityIdentity` access. Preserve request-context propagation and independent executor-role/ownership checks.
## Optional runtime owner identities

- Configuration values that intentionally fall back to a generated per-process owner ID must be injected as `Optional<String>` without an empty-string `defaultValue`; do not inject them as required `String` fields with `defaultValue = ""`.
- Normalize absent, empty, or whitespace-only values before use, then retain the existing generated per-process fallback. Never replace a unique per-process fallback with a fixed shared default: replicas must not accidentally claim the same lease identity.
- Cover both configured and absent/blank values in unit tests, and verify Quarkus startup with the relevant runtime profiles. A test-only property value does not establish production configuration safety.
