# Gamelan roadmap

> Status: implementation roadmap, reconciled 2027-01-02 against the current `main` source/build files and in-progress pull requests. Historical phase notes retain their original evidence labels and dates; re-verify them before treating them as current. A source-level implementation note is not a passing test or production qualification.

This roadmap says what Gamelan should provide so the same engine and workflow semantics serve three
kinds of consumer, as [runtime-modes.md](architecture/runtime-modes.md) already requires:

| Consumer need | Mode | Typical host |
|---|---|---|
| Simple to run, one process, survives restart, no infrastructure | **Embedded** (plain JVM) or **standalone** single node | Demo, community, desktop, edge, tests |
| Production workflows for one team or service | **Standalone** with PostgreSQL | One deployment, one replica set |
| Enterprise, cloud native, many services and tenants | **Distributed** | Kubernetes, service mesh, shared HA state |

Gamelan stays independent of any product that consumes it (AGENTS.md). Products such as the Wayang
workflow factory are named below only as examples of an embedding host; nothing here asks Gamelan to
import them.

## Current repository snapshot — 2026-12-19

This snapshot reconciles the older phase notes with the implementation visible on the current transition repository's `main` branch. It is deliberately conservative: source and configuration inspection do not establish that a feature is production-qualified.

- **Build baseline:** Maven and Gradle centrally align Quarkus 4.0.1; Java 25 is the selected compiler release. Keep the two build systems independently verified.
- **Framework extraction:** `gamelan-engine-core` no longer directly declares Quarkus Arc/Vert.x as production dependencies in its current Maven POM, but CDI API, MicroProfile Config API and Mutiny remain. The SPI still exposes framework/container-oriented API dependencies. Plain-JVM end-to-end execution remains open.
- **Canonical topology:** `WorkflowDefinitionValidator` owns mandatory structural/DAG validation; `CompiledWorkflowDefinition` is the immutable topology used by runtime planning and passed to optional policy plugins. Keep policy extension behavior without duplicating mandatory cycle detection.
- **Worker lifecycle:** queue contracts and lease-renewal/dispatch-timeout coordination have been extracted incrementally. Executor selection, dead-letter decisions and a complete portable worker lifecycle remain follow-up work.
- **Plugin hosting:** `PluginHost` and registry state have been separated from concrete classloader ownership; concrete plugin manager/classloader and CDI service composition live in runtime modules. Remaining async/Mutiny and plugin-host extraction work is not complete.
- **Executor ownership:** workload identity resolution is wired into both engine and distributed gRPC executor services; the distributed runtime contains a PostgreSQL ownership adapter and Flyway V14 migration. Strict per-executor JWT remains the default. Workload-mode RPC conformance tests for both services, PostgreSQL concurrency/transaction tests, and claim-success/registry-failure recovery tests remain open. See [current implementation conformance](architecture/current-implementation-conformance.md).
- **Recent RPC correctness:** task-result reporting retains task ownership after failed result reports; cursor page-size validation has been added across SDK/transports. The open PR #380 adds cursor-query repository conformance tests; it is not merged and must not be described as part of `main`.
- **Standalone/distributed:** both runtime modules and optional protocol/infrastructure integrations exist. Their compile status does not prove operational readiness, crash consistency or production qualification.

## Executor adapter correctness — targeted cleanup

- The legacy `GrpcExecutorAdapter` and `HttpExecutorAdapter` classes in
  `gamelan-runtime-core` are placeholders whose execution methods throw
  `UnsupportedOperationException`. They remain in source for compatibility but are
  deprecated and excluded from CDI discovery, so the runtime registry cannot advertise
  them as usable transports.
- This does not qualify or replace the actual gRPC/HTTP transport paths. Those require
  their own integration and end-to-end evidence.
- The older `TaskExecutionCoordinator` / `ExecutorAdapterRegistry` path remains under
  abstraction/call-site audit. Do not remove it until production consumers, extension
  contracts and compatibility impact have been verified.

## Recovery lease generation safety — implementation staged

- The recovery lease SPI now carries a monotonically increasing generation token while retaining the original five-argument constructor and factory for source compatibility.
- PostgreSQL and file adapters separate acquisition from renewal. Renewal compares the exact lease name, owner ID, and fencing token; release uses the same compare-and-set identity and expires rather than deletes the stored lease so generations do not reset.
- Standalone and distributed Flyway V16 migrations add the PostgreSQL token column. File records written before the field existed default to generation zero and advance on the next successful acquisition.
- The recovery service renews the exact handle and checks it between individual run recoveries, not only between scan pages/chunks.
- **Not yet production-qualified:** CI, Testcontainers concurrency/upgrade coverage, and coordinated deployment verification are pending. Old and new application versions must not overlap during migration because older releases still delete leases by owner ID. The token is not yet checked inside every authoritative workflow-run mutation transaction; see [recovery lease generation safety](security/recovery-lease-generation.md). Do not claim end-to-end stale-worker fencing is complete.

## Workflow persistence correctness — active work

- **In progress:** separate the committed event watermark from the workflow snapshot optimistic-lock revision. The staged branch `feat/workflow-event-sequence-persistence-revision` preserves `WorkflowRun.getVersion()` as the event-count compatibility accessor, adds a separate aggregate persistence revision, maps `workflow_runs.version` to JPA `@Version`, and adds `workflow_runs.event_sequence` through V15 in both distributed and standalone migration trees.
- The normal repository update flushes the merged entity before recording the returned persistence revision. The raw-SQL node-failure coordinator compares the persistence revision and updates the event watermark in the same transaction as events, operation ledger, and wake-up intent.
- A PostgreSQL multi-event integration test is staged to assert that two committed events advance `event_sequence` by two while one snapshot row update advances `version` by one.
- **Not yet proven:** full CI, migration upgrade/backfill on populated databases, partial-commit persistence round trip, and multi-connection rollback/replay under the separated counters. Retry recovery is now traced in source: active-run scans reload persisted snapshots, the analyzer reads retryable nodes' `retryAt`, and recovery re-schedules future retries or publishes a wake-up for due retries. Scheduler durability is mode-dependent: `InMemoryRetryManager` is the process-local default; `RedisRetryManager` is selected only with `gamelan.scheduler.mode=redis` and uses Redis sorted sets plus expiring processing claims. The PostgreSQL snapshot remains the retry-state authority, so a later recovery sweep can reconstruct a lost in-memory schedule. A new Testcontainers integration test, `PostgresNodeFailureTransitionIntegrationTest` now asserts the atomic failure coordinator persists retry status, attempt, and `retryAt` in the same snapshot write as history, ledger, and outbox. `PR #417 merged PostgreSQL-backed future-retry reconstruction after wake-up outbox acknowledgement/removal. It uses two tenants and two fresh `WorkflowRecoveryService` instances with independently constructed PostgreSQL repository adapters, and asserts that recovery reschedules the persisted attempt/deadline without mutating either snapshot. PR #420 adds PostgreSQL-backed due-retry recovery coverage: after outbox acknowledgement/removal, a fresh recovery service must publish a tenant-scoped run wake-up and leave the attempt/deadline unchanged. Both behaviors require passing CI before they are treated as verified. Real Redis restart/re-delivery remains a separate unproven gate. Do not claim the default in-memory scheduler is durable. Keep the public idempotent failure API internal until CI and the remaining gates pass.
## Where Gamelan stands today

- **[read]** The model is right: `framework/` (plain Java by intent), `runtime/` (Quarkus hosting and
  adapters), `sdk/` (local and remote client and executor SDKs). The three modes and the dependency
  rule are written down in `runtime-modes.md`.
- **[read, 2026-12-19]** The framework is **not yet proven plain-JVM/container-free**. The current `gamelan-engine-core` Maven production dependency block no longer directly declares Quarkus Arc or Quarkus Vert.x, but it still declares CDI API, MicroProfile Config API and Mutiny; Quarkus JUnit dependencies are test-scoped. `gamelan-engine-spi` still declares CDI/Inject, Mutiny, Jackson annotations, Jakarta Validation and MicroProfile OpenAPI. The plugin SPI and local SDKs require separate current source/resolved-graph verification. See [dependency-boundaries.md](architecture/dependency-boundaries.md). A complete plain-JVM end-to-end execution path remains unproven.
- **[read]** Durable single-node pieces exist in `gamelan-runtime-core`: file-backed run, definition,
  execution-history and recovery-lease repositories, next to in-memory ones, with repository tests.
  Nothing I found proves crash safety (atomic replace, fsync, single-writer lock) or that a waiting
  run is re-attached after restart.
- **[read]** `gamelan-runtime-standalone` already has an H2 datasource, Flyway (with
  `migrate-at-start=false`), reactive PostgreSQL, SmallRye JWT, SmallRye OpenAPI, Micrometer with a
  Prometheus endpoint, and HTTP 3100 / gRPC 3101. `quarkus-opentelemetry` is declared in
  `gamelan-engine` and `gamelan-runtime-distributed`.
- **[read]** Distributed pieces exist: `gamelan-runtime-distributed`, a Redis task-queue fencing
  protocol, a wake-up dead-letter resource, a recovery lease, and an executor gRPC authorization
  design (`docs/security/`).
- **[read]** The whole build targets **Java 25** (`maven.compiler.release=25`) on Quarkus 4.0.1.
  Consumers that still target Java 21 cannot load Gamelan classes in their own JVM. This decides who
  can embed Gamelan; see R1.
- **[read]** Deployment assets are one `docker-compose.dev.yaml`. There is no Kubernetes manifest,
  Helm chart, published container image, SBOM or signed artifact in the repository.
- **[verify]** That `quarkus-run` standalone starts and serves with the H2 default and no other
  infrastructure; that runs survive a restart there; which of JWT, OpenAPI, Prometheus and OTLP are
  actually enabled by default.

## Principles for everything below

1. One engine and one set of semantics in all modes. A profile changes adapters and hosting, never
   the workflow model.
2. Durability is explicit and named. In-memory is ephemeral and says so; "simple" never means "silently
   loses waiting runs".
3. Secure by default: every non-embedded listener refuses unauthenticated calls unless a development
   profile says otherwise, and the profile name is visible at startup.
4. No claim without a test in the verification matrix of `runtime-modes.md`.
5. No exactly-once claims for external side effects. Idempotency keys, fencing tokens, compensation.

## R0 — Make the claims checkable (first, small)

Goal: stop the boundary from drifting while the rest is built.

- A dependency-boundary check that fails CI when a `framework/**` module (and the local SDKs once
  cleaned) gets `io.quarkus:*`, `io.vertx:*` or a CDI implementation on its compile or runtime
  classpath. Maven Enforcer `bannedDependencies` is enough. Start it in report-only mode for the
  modules that currently fail, with the failures listed, then make it blocking module by module.
- A CI job per matrix row of `runtime-modes.md`: framework only, embedded, standalone, distributed.
  Today CI runs `mvn test` and Gradle compile; none of the rows is a named job.
- **R0.3 — API compatibility policy:** define supported API packages, SPI evolution rules,
  deprecation, SemVer expectations, and compatibility evidence in
  [api-compatibility.md](architecture/api-compatibility.md). The repository has no stable
  release baseline yet, so japicmp (or equivalent) becomes a blocking check only after the
  first release-candidate baseline and public-package inventory exist. Until then, public
  contract changes require focused consumer fixtures and migration notes.

Acceptance: the check runs on every PR, currently-failing modules are listed in the PR output, and
adding `quarkus-arc` to a framework module turns the job red.

## R1 — Embedded library that really is one (plain JVM)

Goal: `GamelanEngine.builder()…build()` in an ordinary JVM, no Quarkus, no listener.

- Finish M2.1–M2.3 of the decoupling audit: move `MicroProfileConfiguration`, `WebClientProducer`,
  CDI `Instance<T>` discovery and `EngineBootstrap` out of `gamelan-engine-core`; give the engine an
  explicit lifecycle (`start`, `submit`, `close`) that closes only what it created.
- Clean the local SDKs so they carry only SPI dependencies: no Lombok in new API, no Kafka, gRPC or
  Arc in `gamelan-sdk-executor-local`. Transport-specific code moves to the remote SDKs or an adapter.
- Publish an `embedded` bundle (a BOM or one aggregate artifact) so a host adds one coordinate, not
  eight, and gets a compatible set.
- **Java baseline decision.** Either keep Java 25 and say plainly that embedding hosts need JDK 25, or
  compile the framework and local SDKs to a lower release (21) while the Quarkus runtimes stay on 25.
  The second is the one that lets Java 21 products embed Gamelan, but it costs language features and a
  second compiler configuration. Decide it explicitly; whichever is chosen, document it in
  `runtime-modes.md` and make CI prove it.
- An example, `examples/embedded-plain-jvm`, with a `main` of under 50 lines and no Quarkus on its
  classpath.

Acceptance (all in CI, none requires a network port): start, submit, run a task, fail a task, cancel,
shut down in a plain JVM with a classpath scan proving no Quarkus or Vert.x classes; the process opens
no listening socket unless an adapter is added.

## R2 — Durable embedded and single-node store

Goal: "simple release" still means a restart does not lose the run, including waiting ones.

- Harden the file repositories: atomic write by temp file and rename, fsync of file and directory, a
  single-writer lock file with a clear error when a second process opens the same directory, a
  schema/version marker with a refusal (not a guess) on a newer version, bounded retention and
  compaction of history, and a documented backup procedure.
- Offer one embedded database adapter (H2 file mode or SQLite, whichever the team will maintain) behind
  the same persistence SPI, so a host can choose files or SQL. Do not add both without a reason.
- Make restart recovery a tested contract: runs waiting on a user task, a signal, a timer or an
  external callback are re-attached; timers fire at-most-once per fire time after a restart (document
  what "late" means); in-flight tasks are retried under their task idempotency key.
- Node-level waiting (started): an executor reports `WAITING` for a running node
  (`SimpleNodeExecutionResult.waiting`); only that node waits, the run stays `RUNNING` and its other
  branches keep going, and a targeted `Signal` completes that node. The state replays from events and
  the gRPC `TaskStatus` protocol carries WAITING additively (enum value 8). The deadline is now represented on the node execution and carried by the WAITING event and
  snapshot mappings (memory, file and PostgreSQL). The aggregate now exposes an explicit
  deadline-expiry transition, and repositories expose a tenant-scoped, paged due-wait candidate scan
  across in-memory, file and PostgreSQL stores. Candidates are advisory: the caller must reload and
  expire under the same run lock as signal handling. The recovery sweep (startup and periodic) now expires waits whose
  deadline has elapsed (`NODE_WAIT_TIMEOUT`, under the run lock, node retry policy applies), and an executor can ask for a deadline:
  `SimpleNodeExecutionResult.waiting(..., Duration timeout)` carries it to the engine, which persists `now + timeout`. The in-process (local)
  transport carries it; the gRPC protocol does not yet (no WAITING over gRPC at all). A database-level due-wait index/projection remains open. The required semantics are specified in
  [node-wait-deadline-contract.md](architecture/node-wait-deadline-contract.md). The external ticket/task record (assignee, form, token and business due time) remains the host
  application's durability responsibility.
- Expose the in-process wait/complete API a host needs: "list runs waiting for X", "complete task Y with
  result Z", "signal run R", idempotent and tenant-scoped.
- Conformance suite: one set of behavioural tests every persistence adapter (memory, file, embedded SQL,
  PostgreSQL) must pass, including crash injection (kill between write and acknowledge) and stale-write
  rejection.

Acceptance: a test submits a run that waits, kills the JVM (separate process, `kill -9`), restarts on
the same directory, completes the wait, and the run finishes exactly once. The same test passes for
every adapter that claims durability.

## R3 — Standalone runtime, "simple release simple run" with armour

Goal: one Quarkus process, no external infrastructure, still safe and observable.

- A named `standalone` profile whose defaults are: embedded store from R2 (or H2), HTTP on, gRPC off
  unless enabled, authentication on with a generated per-install key printed once (not a blank
  password), `/q/health`, `/metrics`, OpenAPI document and Swagger UI behind the same auth.
- Resolve the open settings: `quarkus.datasource.password` is empty and `flyway.migrate-at-start=false`
  in the shipped properties; the profile must migrate on start and refuse an empty database password
  outside a `dev` profile. **[verify]** which of these is already guarded elsewhere.
- Observability that works without a collector: structured JSON logs with run, task and tenant ids
  (never payloads or secrets), Prometheus metrics with a documented catalogue (runs by state, task
  latency, retries, lease losses, queue depth), and OTLP export when an endpoint is configured.
- Graceful shutdown that stops admission, drains or cancels by policy, persists, then exits; tested.
- A single published container image and a plain `java -jar`/`quarkus-run` distribution, both with an
  honest "one writer, not highly available" statement and a Kubernetes example that uses
  `replicas: 1` with a `Recreate` strategy and a volume claim.
- A `doctor` or `/q/info` that reports the active profile, store, auth mode and any unsafe setting.

Acceptance: from a clean container, start, authenticate with the printed key, deploy a definition,
run it, restart the container, see the run state preserved, scrape `/metrics`, fetch the OpenAPI
document. Run as a CI job.

## R4 — Distributed runtime for enterprise and cloud native

Goal: N stateless runtime and worker replicas over shared durable state, scaled independently.

- PostgreSQL is the source of truth; brokers carry signals only (as `runtime-modes.md` says). Define the
  schema, migrations (Flyway, versioned, backward compatible across one release for rolling upgrades)
  and the indexes the claim queries need.
- Leases and fencing tokens on every task claim and on run ownership, and the same for **timers and
  wake-ups**, so two replicas never fire one timer. The Redis fencing protocol exists as a design; make
  it a tested contract with a PostgreSQL implementation that needs no Redis for small clusters.
- Failure tests as named CI cases: worker killed mid-task, replica killed mid-transition, duplicate
  delivery, network partition between replica and database, clock skew, poison task (dead-letter with a
  visible reason and a replay API).
- Definition versioning: running instances keep the definition version they started on; a new version
  never reinterprets an in-flight run; a documented path to migrate runs deliberately.
- Backpressure and quotas: per-tenant admission limits, queue bounds, and a clear refusal code when full
  (no unbounded queues).
- Scale independently: API/coordinator replicas versus executor pools; executors may be remote over
  gRPC with the authorization design already in `docs/security/`.

Acceptance: a three-replica test under load where one replica is killed repeatedly, every run reaches a
terminal state, no task commits twice, no timer fires twice, and the dead-letter list explains every
exception.

## R5 — Security and tenancy

- Authentication on every non-embedded listener: OIDC/JWT validation against a configured issuer and
  audience (SmallRye JWT is already a dependency), with scopes for deploy, run, signal, admin. The
  identity provider is a deployment choice; Gamelan only validates.
- Tenant isolation as a repository-level invariant, not a controller convention: every query takes a
  tenant, a contract test per adapter proves tenant A cannot read, signal or cancel tenant B, and the
  engine rejects a request without a tenant in multi-tenant profiles.
- mTLS between runtime and executors (gRPC) with the authorization model already designed; certificate
  rotation without restart documented.
- Secrets: workflow definitions reference secrets by name only; resolved values never reach logs,
  history, error responses or metrics labels. A test that greps log output for a planted secret.
- Audit events for deploy, signal, cancel, admin actions, with actor and tenant, written to an
  append-only sink the operator chooses.
- Input bounds: maximum definition size, variable size, history size and request size, with stable
  error codes (the repository already generates `error-codes.md`).

## R6 — Cloud-native operations and supply chain

- Kubernetes: a Helm chart or Kustomize base for standalone (one replica, volume) and distributed
  (replicas, PodDisruptionBudget, HPA on queue depth, NetworkPolicy, non-root, read-only root
  filesystem, resource limits, startup/readiness/liveness probes wired to the capability health
  classifier that already exists).
- Discovery and sidecars: service discovery stays an SPI (static, Kubernetes DNS, Consul). Nothing may
  assume a directly reachable pod address: support a configurable advertised address, tolerate a mesh
  sidecar terminating TLS, and propagate W3C `traceparent` through HTTP and gRPC.
- Observability for operators: dashboards and alert rules as files (queue depth, lease loss, oldest
  waiting run, error rate), a runbook for each alert.
- Supply chain: an SBOM per artifact, signed container images with digests, a published BOM for the
  embedded and SDK artifacts, reproducible-build notes, and a dependency-update policy. Artifacts are
  currently published to GitHub Packages only; decide whether and when to publish to Maven Central.
- A compatibility table: Gamelan version against Quarkus version, Java version, database versions, SDK
  versions, and the supported upgrade path between releases.

## Order of work and why

1. **R0** first: cheap, and it keeps R1 honest.
2. **R1 then R2** next: they unlock the simple, durable, embedded experience and every later mode
   reuses them. R2's conformance suite is what later lets PostgreSQL and the embedded store be
   compared fairly.
3. **R3** follows because it is mostly assembly and hardening of what exists.
4. **R4** is the largest item and the real enterprise story; start its failure tests (lease, fencing,
   duplicate delivery) early, because they find design problems that are expensive late.
5. **R5** runs alongside R3 and R4: authentication and tenant isolation are not a final polish step.
6. **R6** closes with operations and supply chain; its Kubernetes assets can start as soon as R3's image
   exists.

## What a host that embeds Gamelan needs (summary)

For a host that packages Gamelan inside its own deliverable (for example a generated, single-process
release), the minimum set is: R1 (plain-JVM engine and a decision on the Java baseline), R2 (durable
restart with waiting runs and a wait/complete API), the R3 observability and shutdown behaviour, and the
R5 secret and bound rules. R4 and R6 matter when that host moves from "one process" to "many replicas".

## Open questions for the maintainers

1. Java baseline for framework and local SDKs: 25 everywhere, or 21 for the embeddable part?
2. Embedded SQL adapter: H2 file mode or SQLite? Pick one.
3. Should the PostgreSQL adapter alone provide leases for small clusters, leaving Redis optional?
4. Is Maven Central publication planned, or only GitHub Packages?
5. Who owns the conformance suite and the compatibility table?


## Cross-cutting gaps to make explicit before calling the roadmap complete

The phase list above is a useful deployment roadmap, but a few security and correctness
boundaries deserve their own acceptance criteria. They are not implied by a cluster-level
role check or by having a durable queue.

### Executor ownership is separate from executor-role authorization

- The `gamelan-executor` role is a cluster-level admission gate. It does not prove that the
  authenticated workload owns a particular executor registration.
- Persist an immutable executor security binding separately from mutable `ExecutorInfo`
  metadata. The binding should include tenant plus a stable authenticated workload identity
  (issuer and subject, or issuer and client identity for service principals); a display name
  or caller-supplied executor ID is not an identity.
- Registration must atomically create or verify the binding. A conflicting owner must not
  take over an existing executor ID, including after restart or on another replica.
- Enforce the binding on every executor operation: heartbeat, task stream/poll, acknowledgement,
  result/failure reporting, and unregister. Define an explicit administrative transfer/revoke
  operation rather than allowing implicit takeover.
- The store must be durable and shared by all replicas. An in-memory owner map or
  `ExecutorInfo.metadata` is not an acceptable authorization source.
- Tests must cover same-tenant spoofing, cross-tenant access, different JWT issuers with the
  same subject, conflicting registration, restart, concurrent registration, and stale worker
  attempts after ownership revocation.

### Dispatch and event publication need crash-consistency criteria

- Define how a committed run/task transition is coupled to its dispatch or wake-up event.
  A process crash between database commit and broker publish must not strand work; a publish
  followed by a crash before acknowledgement must not cause a second side effect.
- Prefer a transactional outbox (or an equivalently durable journal protocol) with stable
  event IDs, retryable publication, and consumer deduplication. Broker messages remain
  delivery hints; persisted state remains authoritative.
- Add crash-point tests around commit, publish, acknowledgement, redelivery, and replay.
  Document the delivery guarantee for each event class rather than describing the system
  globally as exactly-once.

### Identity and authorization acceptance criteria

- Validate JWT issuer, audience, expiry and not-before, and map authenticated identities to
  tenant and actor context only from verified claims. Define service-principal identity
  separately from human-user identity.
- Keep role/scope authorization distinct from tenant isolation and executor ownership.
  Every RPC/resource should have an explicit authorization matrix (principal type, required
  scope/role, tenant rule, ownership rule).
- Define gRPC mTLS trust, certificate identity mapping, rotation and revocation. JWT validation
  alone does not authenticate the transport peer.
- Prove request identity is cleared/restored across success, error, cancellation, timeout and
  reused worker threads. Audit records must identify the verified actor and tenant without
  persisting credentials or secret-bearing payloads.

### Scheduling semantics that need a portable contract

- Specify timer identity, due-time precision, clock source, late-fire policy, misfire handling,
  cancellation races, and whether a timer can be rescheduled.
- Fence timer claims and wake-up consumption across replicas, not only task claims. A stale
  scheduler must not commit a timer transition after its lease has expired.
- Make these semantics part of the persistence/scheduler adapter conformance suite, including
  clock-skew and restart tests.

These are cross-cutting acceptance criteria for R2, R4 and R5, not a new product layer.
They should be tracked as implementation work and linked to tests; documentation alone does
not satisfy them.


## R1 implementation checkpoint — 2026-12-10

The following repository changes have landed since the original snapshot above:

- **[merged]** `gamelan-engine-core` no longer declares `quarkus-arc` or `quarkus-vertx` as Maven/Gradle compile dependencies (PRs #164 and #166).
- **[merged]** The embedded lifecycle facade and explicit `EmbeddedEngineContext` exist in `gamelan-engine-core`; they do not create listeners or own caller-supplied services.
- **[read]** This is not yet a usable end-to-end plain-JVM workflow runtime. `EmbeddedEngine.start()` initializes a supplied `WorkflowEngine`; it does not expose run submission or drive node execution.
- **[read]** The production run manager (`runtime/gamelan-engine/.../DefaultWorkflowRunManager`) is CDI-managed and depends on runtime-specific repositories, event bus, metrics and retry services.
- **[read]** There are two orchestration implementations: a CDI field-injected class in `framework/gamelan-engine-core` and a Quarkus startup/event-bus orchestrator in `runtime/gamelan-engine`. Their responsibilities and ownership need to be consolidated before an embedded builder can safely expose submit/execute.
- **[read]** The framework still declares Jakarta CDI API and MicroProfile Config API in engine-core; the SPI also declares CDI/Inject APIs and Mutiny. Removing Quarkus implementation dependencies did not make these modules independent of container APIs.
- **[verify]** The current build has not yet proven a complete engine execution path without Quarkus, CDI, Vert.x, or network listeners.

### Next R1 implementation sequence

1. Define one portable orchestration contract and make the orchestration implementation explicitly constructible; move event-bus subscriptions and Quarkus startup hooks to runtime adapters.
2. Extract a portable run-submission/use-case facade over the run manager, definition repository and orchestration driver. Do not duplicate run-state semantics.
3. Separate local executor dispatch and in-process result delivery from Vert.x event-bus transport.
4. Add the `examples/embedded-plain-jvm` module only after steps 1–3 can execute a real workflow. Its acceptance tests must cover start, submit, successful task, failed task, cancellation, shutdown, and classpath/socket checks.

The existing Quarkus standalone and distributed runtimes must continue to compose the same portable contracts; this work must not create a second workflow semantics implementation.


### R1 progress — portable queue contract

- **[implemented, CI pending]** Queue operations and delivery ownership now have a framework SPI contract (`TaskQueuePort`), with a compatibility alias for existing runtime integrations. Worker and queue-stat resource consumers have begun depending on the SPI contract.
- **[verify]** Confirm Maven and Gradle compile the compatibility bridge and all local, Redis, and file queue implementations. This extraction alone does not make task consumption portable; worker lifecycle and dispatch orchestration remain runtime concerns.


### R1 progress — worker lifecycle decomposition

- **[implemented, CI pending]** Extracted lease renewal and dispatch timeout into `TaskLeaseRenewalCoordinator`; `TaskWorker` delegates per-delivery dispatch and lease ownership handling. Shutdown preserves the required order: stop consumption, drain accepted work, then stop lease renewal.
- **[next]** Extract executor selection and dead-letter decision handling into separate runtime collaborators, then introduce a portable worker lifecycle only after the remaining runtime ports and scheduling semantics are explicit.


## Agentic-first qualification and cross-project ownership (2026-12-17)

Gamelan remains a general-purpose, semantics-neutral workflow engine. Agentic workloads are the first priority for production qualification, not a new workflow mode or a kernel dependency.

The authoritative responsibility split is recorded in [andalus-integration-boundary.md](architecture/andalus-integration-boundary.md):

- **Andalus** owns agent semantics and agent execution: identity/definitions, reasoning, planning, delegation, model/provider routing, tools, MCP/A2A, memory, conversation context, agent budgets and agent-specific observability.
- **Gamelan** owns workflow semantics and durable orchestration: workflow definitions and compilation, typed graph ports/bindings, run lifecycle, scheduling/dispatch, workers, persistence/recovery, generic retries/deadlines/cancellation/suspension, joins and bounded dynamic child executions.
- **Wayang** owns business-facing authoring and composition.

Required roadmap discipline:

1. Keep Andalus independently usable without Gamelan and Gamelan independently usable without Andalus.
2. Use explicit, versioned executor/invocation adapters; never import agent domain types into Gamelan's portable framework or Gamelan engine types into Andalus's portable framework.
3. Maintain one authoritative owner for each semantic capability. Similar names are acceptable only when scopes differ and are documented.
4. Keep agent invocation lifecycle separate from workflow run lifecycle; agent memory separate from workflow execution state; agent reasoning/provenance graphs separate from durable executable workflow graphs.
5. Do not add an AGENTIC workflow mode. Qualify DAG, FLOW and STATE with agentic workloads instead.
6. Consolidate existing bridges and duplicate implementations only after repository-wide consumer, persistence, serialization and compatibility mapping.

The next cross-project work is an evidence-based capability inventory, framework dependency-boundary verification, typed graph contract design, agent lifecycle conformance, and adapter contract tests. No consolidation is complete merely because this roadmap records the target.


### Cross-project overlap consolidation

The authoritative capability inventory is [Andalus Framework's cross-project consolidation register](https://github.com/andalus-ai/andalus-framework/blob/main/docs/architecture/CROSS_PROJECT_CAPABILITY_CONSOLIDATION.md). Prioritize C0 evidence/consumer mapping, then C1 consolidation of Gamelan's compiler/validator/topology, C2 narrowing of Andalus's general workflow APIs, C3 agent checkpoint/lifecycle consolidation, and C4 cross-project conformance tests. Do not delete public APIs or persisted formats before consumer and migration evidence is complete.


### R1 progress — plugin host dependency inversion

- **[implemented, CI pending]** Added the engine-SPI `PluginHost` lifecycle port. `PluginManager` implements it, and `DefaultPluginService` now depends on the port instead of the concrete manager. `PluginService` remains the aggregate API by composing `PluginHost`, `ServiceRegistry`, and `EventBus`.
- **[next]** Remove the concrete `PluginClassLoader` from `PluginRegistry.LoadedPlugin`, then move filesystem/JAR discovery and CDI lifecycle into a runtime plugin-host module. This first step creates an inversion seam only; it does not yet make plugin hosting framework-neutral.


### R1 progress — plugin registry host-neutral state

- **[implemented, CI pending]** `PluginRegistry.LoadedPlugin` no longer stores or exposes `PluginClassLoader`; the plugin host remains responsible for classloader ownership and closing loaders during unload. Registry state is limited to plugin instance, metadata and lifecycle state.
- **[verify]** Search downstream consumers for direct `LoadedPlugin` constructor and `getClassLoader()` use, and validate plugin JAR load/unload and programmatic registration. This changes the nested runtime type's constructor/accessor surface; do not assume binary compatibility.
- **[next]** Move `PluginClassLoader` and filesystem discovery into a dedicated host implementation module after package and artifact consumers are mapped.


### R1 progress — move concrete plugin hosting out of SPI

- **[implemented, CI pending]** Moved `PluginManager` and `PluginClassLoader` from `gamelan-engine-spi` to `runtime/gamelan-engine`, retaining their package names. CDI lifecycle, filesystem/JAR discovery and classloader ownership now reside in the runtime module; the framework-facing `PluginHost` contract and plain registry remain in SPI.
- **[compatibility]** Runtime consumers must depend on the runtime artifact to use these concrete classes. Package names are preserved, but the classes are no longer shipped by the engine-SPI artifact; this is a module/artifact compatibility change and needs downstream compile validation.
- **[remaining]** Replace nested blocking Mutiny waits in discovery with composed asynchronous operations, then extract discovery/classloading behind runtime collaborators. Do not claim plugin hosting is framework-neutral while `PluginHost` still exposes `Uni`.


### R1 progress — CDI plugin service composition moved to runtime

- **[implemented, CI pending]** Moved `DefaultPluginService`, `DefaultServiceRegistry`, and `DefaultEventBus` from `gamelan-plugin-spi` to `runtime/gamelan-engine`, preserving package/class names. Runtime CDI now owns service composition; framework SPI retains only `PluginService`, `PluginHost`, `ServiceRegistry`, and `EventBus` contracts.
- **[compatibility]** Consumers of the concrete implementation classes must include the runtime artifact; package names are preserved, artifact availability is not. Validate CDI discovery and downstream compilation.
- **[remaining]** Audit other implementation classes still present in plugin SPI. Do not remove CDI from the module dependency until all source consumers are mapped. The aggregate plugin contract still exposes Mutiny and remains a separate async-contract migration.


## Cross-project consolidation — source audit update (2026-12-18)

The first implementation pass inspected the current validator/compiler/scheduler path. Record the following status rather than treating the earlier consolidation proposal as a greenfield task:

- `WorkflowDefinition.validate()` already performs mandatory structural validation and DAG cycle detection.
- Runtime `WorkflowValidator` invokes that structural validation and then optional DAG validator plugins.
- `DagValidatorPlugin` repeats cycle detection, but also supplies configurable root-count, orphan/connectivity, depth and width policies. These additional policies remain legitimate plugin extension points.
- `CompiledWorkflowDefinition` already provides the immutable indexed topology and DAG topological order used by runtime planning.
- `DefaultDagSchedulerService` is already deprecated and its class contract says the runtime hot path uses compiled topology directly.

### Implementation sequence

1. Add conformance tests proving that all supported workflow admission/compile paths execute mandatory structural validation before compilation.
2. Separate mandatory DAG correctness from optional DAG policy validation. Preserve plugin-specific root/connectivity/depth/width policies.
3. Remove only the duplicate plugin cycle check after proving no supported standalone plugin path relies on it.
4. Keep `CompiledWorkflowDefinition` as the single runtime topology representation.
5. Keep `DefaultDagSchedulerService` out of the runtime hot path. Do not remove the deprecated compatibility SPI until external plugin consumers and release compatibility are mapped.
6. Verify cache keys include every definition field that affects compiled topology and ensure cached compiled plans remain immutable.

### Verification status

This is an audit/roadmap update only. No Gamelan runtime source or tests were changed in this pass, and no build/test result is claimed. The next code change must be a focused test-first change around validator/compile entry-point conformance, not an immediate deletion of the DAG plugin or compatibility scheduler.


## Executor workload ownership implementation status

The release-scoped workload identity contract is documented in
[release-scoped-executor-workload-identity.md](security/release-scoped-executor-workload-identity.md).
The first implementation slice adds portable domain types and an asynchronous
repository SPI under `framework/gamelan-engine-spi`:

- `ExecutorWorkloadIdentity` represents verified stable owner claims and an
  explicit normalized executor-type allow-list. It does not parse JWTs.
- `ExecutorOwnership` models the immutable executor-to-workload binding,
  separate from mutable executor health and metadata.
- `OwnershipClaimResult` distinguishes a new claim, an idempotent same-owner
  claim, and an ID already held by another owner.
- `ExecutorOwnershipRepository` defines atomic claim, lookup, and compare-owner
  revocation contracts. Implementations must be atomic across replicas, not
  merely protected by process-local locks.
- Unit tests cover identity normalization, immutable allow-lists, stable owner
  comparison, ownership creation, and revocation.

**Status:** portable SPI and domain model added; runtime persistence, atomic
registration integration, gRPC enforcement, concurrency integration tests, and
Wayang credential issuance remain open. Existing executor-scoped JWT behavior
is unchanged. No release-scoped authorization is enabled by this slice.

### PostgreSQL ownership adapter

The next persistence slice adds a PostgreSQL implementation in
`runtime/gamelan-runtime-distributed`:

- A primary-key constraint on `executor_id` is the cross-replica claim arbiter.
  The adapter inserts with `ON CONFLICT DO NOTHING`, then reads and classifies
  the existing row in the same transaction. It never overwrites an owner.
- Only an ACTIVE binding with the same stable issuer/subject/tenant/release/
  workload identity and normalized executor type is idempotent.
- Revocation updates only an ACTIVE row matching the complete owner identity.
  The row remains reserved, including after revocation.
- Successful claims and revocations append audit events transactionally.
- The adapter is selected with
  `gamelan.executor-ownership.store=postgres`; it is not yet called by the
  gRPC registration/authorization path.

**Status:** PostgreSQL adapter and V14 migration added; runtime wiring,
concurrent database integration tests, and gRPC authorization remain open.
The existing strict `executor_id` JWT mode is unchanged. No build or database
integration test is claimed for this slice.

### Workload-scoped caller resolution and protocol identity

The next security slice prepares the authenticated caller and wire contract:

- `AuthenticatedExecutorIdentity` can capture either the legacy strict
  `executor_id` principal or a verified workload principal containing issuer,
  subject, tenant, release, workload, allowed executor types, and explicit
  registration permission.
- The workload principal uses the portable ownership repository for atomic
  registration claims and ACTIVE-owner checks. Missing repository storage
  fails closed.
- `TaskAcknowledgement` and `TaskResult` now have backward-compatible
  `executor_id` fields. Workload-scoped clients must identify which executor
  is acknowledging or reporting a result; a workload token may own multiple
  executor IDs.
- Distributed configuration explicitly keeps
  `gamelan.executor-ownership.mode=strict`.

**Status:** caller resolver, protocol fields, and focused resolver tests are
merged. Phase 3B now wires both the embedded/engine and distributed gRPC
service implementations to the same asynchronous authorization policy.
Registration claims ownership before registry publication; unregister verifies
and revokes the persisted binding (retaining its tombstone); heartbeat, task
streaming, ACK, result reporting, and every bidirectional message authorize
against the captured caller. New service tests cover
cross-executor spoofing and strict-token compatibility. Build, gRPC integration,
and PostgreSQL concurrency verification remain outstanding. Keep workload
mode disabled until those checks pass.


### Executor workload ownership — Phase 3C PostgreSQL verification

- **[implemented, CI pending]** Added a Testcontainers-backed PostgreSQL integration fixture and repository tests in `runtime/gamelan-runtime-distributed`.
- Coverage includes same-owner concurrent first claims (one `CLAIMED`, one `ALREADY_OWNED`), competing workload claims (one winner), owner/type conflict privacy, owner-checked revocation, concurrent revocation audit idempotency, and permanent reservation of revoked IDs.
- Added Testcontainers JUnit/PostgreSQL test dependencies to the distributed runtime module.
- **[not yet proven]** These tests have not been executed in this environment. They do not yet prove process restart recovery, registry-failure recovery, gRPC end-to-end enforcement, or multi-process/multi-replica behavior.
- Keep `gamelan.executor-ownership.mode=strict`; workload mode remains disabled pending CI, runtime RPC conformance, and failure-injection verification.
## AB2.16b — Failure-transition version semantics gate

**[merged, verification pending]** PR [#412](https://github.com/andalus-ai/gamelan/pull/412) merged the event-sequence/persistence-revision separation into `main` on 2026-12-20:

- The aggregate retains event-count semantics through the compatibility `getVersion()` accessor and exposes an explicit event-sequence watermark.
- Persistence revision is carried separately and remains the JPA `@Version` / PostgreSQL compare-and-set value.
- V15 adds and backfills `workflow_runs.event_sequence` in both standalone and distributed migration trees.
- The standard repository path, snapshot writer, and internal failure coordinator now map and persist the two counters separately.
- The coordinator records both values in the terminal idempotency outcome.

**Not yet proven:** merge-commit CI and PostgreSQL integration results (currently queued), clean-install and populated-database migration behavior, partial-commit persistence round trips, rollback/replay/concurrency under the separated counters, and retry recovery after wake-up acknowledgement or loss. PR [#415](https://github.com/andalus-ai/gamelan/pull/415) covers the persistence boundary and a separate PostgreSQL active-run scan that reloads the JSONB snapshot into a fresh domain run and preserves the retry deadline. PR [#425](https://github.com/andalus-ai/gamelan/pull/425) adds a PostgreSQL-backed `WorkflowRecoveryService` test that schedules the reloaded future retry and verifies repeated sweeps reuse the same run/tenant/node/attempt identity; a focused `InMemoryRetryManager` test verifies duplicate schedules coalesce. CI and real Redis-backed retry scheduling remain verification gates.

Keep the public idempotent failure API internal until these gates pass. See [workflow-run-version-semantics-audit.md](architecture/workflow-run-version-semantics-audit.md) for the detailed contract and remaining acceptance criteria.


## AB2.17 — Jackson 2 CDI provider ownership for gRPC

**[implemented on branch, CI pending]** The Jackson 2 `ObjectMapper` provider is being colocated with `GrpcMapper` in `gamelan-protocol-grpc` rather than `gamelan-engine`:

- `gamelan-protocol-grpc` already declares the Jackson 2 databind and Java Time modules, has CDI/Arc support, and builds a Jandex index. The protocol artifact is therefore the correct owner of the CDI bean needed by `GrpcMapper`.
- `gamelan-sdk-executor-remote` depends on the protocol artifact, so remote executor hosts receive the producer without depending on the full workflow engine.
- The provider's `Instant`/`Duration` round-trip test moves with the producer into the protocol module.
- The old engine-owned producer and its test are removed to avoid duplicate CDI beans.

**Not yet proven:** Quarkus 4 augmentation of the remote executor example, CDI bean discovery through the protocol Jandex index, the full Maven/Gradle build, and downstream application compatibility. Do not treat this as fixed until CI validates the actual remote executor host.


## AB2.16c — Redis retry claim recovery across manager restart

**[implemented in test source, CI pending]** Added
`RedisRetryManagerRecoveryIntegrationTest` in
`runtime/gamelan-engine/src/test/java/tech/kayys/gamelan/scheduler/redis`.
It runs the production retry-manager code against a real Redis Testcontainers
instance, deliberately leaves the first manager's publish unresolved after its
claim, then constructs a fresh manager and verifies that it restores the expired
processing claim, republishes the tenant-aware run/node/attempt entry, and
acknowledges the processing member. The assertion records the intended
at-least-once behavior: a crash after publish but before acknowledgement can
produce a duplicate delivery.

This is **manager restart / expired-claim recovery**, not Redis-server restart
or Redis persistence verification. Redis is kept running while the manager
instance is replaced. A separate test must restart Redis with persistence
enabled and verify both retry and processing sorted-set state survive before
claiming server-restart durability. The integration test has not yet passed CI;
do not treat the behavior as verified until the Testcontainers job passes.


## AB2.16d — Redis server-process restart with AOF

**[test source added; CI pending]** Added
`RedisRetryManagerPersistenceIntegrationTest`. The Redis test resource now
starts Redis with append-only persistence and `appendfsync always`, retaining
the same container data directory while restarting the Redis server process.
The test leaves one due retry in the processing sorted set while its publish is
unresolved, keeps a second retry scheduled in the retry sorted set, restarts the
Redis server process, and verifies both members and their scores are restored.
It then expires the processing lease and verifies a fresh manager redelivers
the tenant/run/node/attempt identity while leaving the independent future retry
unchanged.

The test proves Redis process restart with AOF in the test fixture. It does not
prove host/pod loss, storage-volume loss, Redis Cluster failover, or
PostgreSQL-plus-Redis coordinated restart. Delivery remains at-least-once.

The previous retry-recovery CI run exposed test compilation issues
(`InjectMock` package mismatch in the original commit and missing explicit
test-scope Micrometer core for `SimpleMeterRegistry`). The current mainline
contains the corrected Quarkus 4 import; this branch adds the direct Micrometer
test dependency. The full build and integration test remain unverified until
this PR's CI completes.


## PostgreSQL ownership integration test configuration (2026-12-30)

**[implementation PR pending CI]** Moved PostgreSQL datasource kind, Dev Services disablement, Flyway disablement, and the `gamelan.executor-ownership.store=postgres` CDI alternative selector into `PostgresExecutorOwnershipRepositoryTestProfile`. The Testcontainers resource now supplies only runtime datasource coordinates/credentials and runtime test settings. Quarkus test-resource overrides are applied too late to change build-time augmentation or `@IfBuildProperty` selection.
## gRPC request identity interceptor scope (2026-12-30)

**[implementation PR pending CI]** `@AuthenticatedRequestContext` is applied to individual authenticated RPC methods, not service classes. Its Java annotation target retains `TYPE` because the CDI interceptor class itself carries the interceptor binding; service implementations must not use the binding at class scope. Class-level use intercepted Quarkus-generated `bindService()` setup before an authenticated request context existed. This correction must pass runtime startup and authenticated/anonymous RPC tests before it is treated as verified.
## Runtime owner identity configuration (2026-12-30)

**[implementation PR #491; CI pending]** The recovery lease owner, optional engine ID, PostgreSQL wake-up outbox owner, and dead-letter audit retention lease owner are injected as `Optional<String>` rather than required strings with empty defaults. This matches their existing generated per-process fallback behavior and avoids requiring a fixed shared owner ID merely to start the distributed runtime when environment configuration is absent or blank.

The change preserves lease ownership semantics and does not alter the fallback generation. Treat the fix as implemented but unverified until the engine, runtime-core, distributed-runtime startup and relevant PostgreSQL integration checks pass on the PR.


## gRPC bearer-token identity provider (2026-12-30)

**[implemented on branch; CI pending]** The separate gRPC server now has a dedicated authentication request and IdentityProvider. The gRPC mechanism extracts the Bearer credential; the provider verifies it with SmallRye JWT's JWTParser using standard MP-JWT key/issuer settings and maps verified JWT groups into Quarkus roles. This keeps gRPC authentication independent from the HTTP SmallRye JWT mechanism and avoids relying on an HTTP-only identity provider for the separate gRPC server.

- Runtime hosts explicitly index the SmallRye JWT parser dependency.
- Production profiles require GAMELAN_JWT_PUBLIC_KEY_LOCATION and GAMELAN_JWT_ISSUER; development defaults remain local-only.
- The remote gRPC E2E script now supplies those production settings. The end-to-end registration/stream/ack/result path must pass before this security boundary is considered verified.
- No authentication bypass or anonymous fallback was added. Existing role and executor-ownership checks remain in place.
