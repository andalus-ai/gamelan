# Current implementation conformance

**Audit date:** 2026-12-19  
**Branch reviewed:** `main`  
**Method:** selected source files, Maven declarations, module catalog, Flyway migration and test-tree inspection. No build, tests, database, gRPC integration environment or deployment was executed.

This is a source-level conformance review, not a production-readiness certification.

## Executive summary

1. Canonical workflow validation and compiled DAG topology reuse are implemented in the current runtime validation path.
2. `WorkflowRunManager` is the lifecycle SPI and `DefaultWorkflowRunManager` its runtime implementation. The SPI still exposes Mutiny `Uni`, so it is not yet a dependency-free Java API.
3. `TaskLeaseRenewalCoordinator` isolates lease renewal and dispatch timeout, but remains a runtime/Quarkus concern rather than proof of a portable worker lifecycle.
4. Workload-scoped executor ownership is further along than older documentation stated: `AuthenticatedExecutorIdentity` is wired into both engine and distributed gRPC executor services, and a PostgreSQL adapter plus Flyway V14 migration exist.
5. Workload mode remains opt-in; strict executor-scoped JWT mode is the default. Resolver unit tests exist, but the service tests found cover strict identity and queue fencing, not workload-mode behavior through every RPC. No dedicated PostgreSQL ownership-adapter test was found in the current test tree.
6. Ownership claim and executor-registry registration are sequential operations, not one cross-store atomic transaction. A registry failure after a successful claim leaves the ID reserved; same-owner retry is supported, but the recovery path needs explicit tests.

## Evidence matrix

| Area | Source evidence on `main` | Test evidence found | Assessment |
|---|---|---|---|
| Canonical definition validation | `WorkflowDefinitionValidator.validate` checks nodes, executor selection, dependencies, transitions, I/O names and DAG cycles using iterative DFS. | `WorkflowValidatorTest`, `CompiledWorkflowDefinitionTest`. | Implemented; keep it as mandatory structural authority. |
| Compiled topology reuse | Runtime `WorkflowValidator` validates first, then calls package-private `CompiledWorkflowDefinition.compileValidated` and adapts the snapshot to `WorkflowValidatorPlugin.DependencyTopology`. Public `compile` validates. | `WorkflowValidatorTest`, `CompiledWorkflowDefinitionTest`. | Implemented additively; optional policy plugins should consume the snapshot. |
| Run lifecycle | SPI `WorkflowRunManager`; runtime `DefaultWorkflowRunManager` implements lifecycle, dispatch reservation, results/signals, queries and execution-token operations. | `DefaultWorkflowRunManagerTest`. | One apparent authoritative lifecycle owner. |
| Framework API portability | `WorkflowRunManager` imports Mutiny `Uni`; framework declarations still include CDI/MicroProfile/Mutiny APIs. | No plain-JVM end-to-end proof identified in this review. | Transitional; not a pure Java/container-free SPI yet. |
| Worker lease lifecycle | `TaskLeaseRenewalCoordinator` handles lease renewal, dispatch timeout and cancellation on lease loss; it uses Quarkus config and a scheduled executor. | Tests were not executed in this audit. | Runtime decomposition, not a portable worker lifecycle proof. |
| Workload identity resolver | Verified JWT claims are captured; workload mode rejects a token containing `executor_id`; registration, ownership lookup and revoke are supported. Config default is `strict`. | `AuthenticatedExecutorIdentityWorkloadTest` uses a mocked repository to test resolver behavior. | Implemented resolver; opt-in only. |
| Engine gRPC wiring | Engine `ExecutorServiceImpl` invokes shared authorization for register, unregister, heartbeat, task stream, ACK, result and bidirectional stream paths. | `ExecutorServiceImplTest` covers strict identity and queue fencing; no workload-mode service integration test identified. | Wired at source level; workload RPC conformance remains open. |
| Distributed gRPC wiring | Distributed `ExecutorServiceImpl` invokes the same resolver for corresponding operations and streaming paths. | Distributed `ExecutorServiceImplTest` covers strict identity and queue fencing; no workload-mode service integration test identified. | Wired at source level; workload RPC conformance remains open. |
| Durable ownership | `PostgresExecutorOwnershipRepository` implements insert-first claim, lookup and owner-checked revoke. Flyway V14 creates ownership and event tables. | No dedicated repository test class found in the current tree. | Adapter/schema exist; database and concurrency verification remains open. |
| Claim/registry atomicity | Both gRPC services claim ownership, then call `executorRegistry.registerExecutor`. | No failure-injection test found for registry failure after claim. | Sequential cross-store operations; recovery/retry behavior needs proof. |

## Detailed findings

### Canonical validation and topology

The current code supports [canonical DAG topology reuse](canonical-dag-topology-reuse.md): mandatory structural validation and DAG acyclicity belong to `WorkflowDefinitionValidator`; runtime validation creates the compiled snapshot only after validation succeeds; optional DAG policy plugins receive the immutable topology view. Preserve legacy compatibility paths until consumers and serialized forms are audited. Do not create another compiler or topology owner.

### Run manager and worker boundary

`WorkflowRunManager` is the run-lifecycle contract and `DefaultWorkflowRunManager` implements it in the runtime engine. The separation is directionally correct. However, the SPI returns Mutiny `Uni`, so it is not yet a plain-Java asynchronous API.

`TaskLeaseRenewalCoordinator` is a focused runtime component, but it uses Quarkus configuration injection and a scheduled executor. A portable worker lifecycle still needs explicit clock, scheduler, configuration and queue ports plus a plain-JVM execution proof.

### Workload-scoped executor authorization: corrected status

Older security-document text saying workload ownership was not wired into gRPC is stale relative to current `main`.

The source now shows:

- Identity is built from verified JWT issuer, subject, tenant, release, workload, allowed executor types and registration permission.
- Workload mode rejects tokens that also carry `executor_id`.
- Registration claims the executor ID through `ExecutorOwnershipRepository`.
- Subsequent RPCs resolve the persisted binding and check active status, owner identity and allowed type.
- Unregister revokes ownership before registry cleanup; repeated same-owner unregister can continue cleanup after revocation.
- Both engine and distributed gRPC executor services invoke the shared resolver for their executor operations.
- Distributed runtime provides `PostgresExecutorOwnershipRepository`, selected by `gamelan.executor-ownership.store=postgres`, and Flyway migration `V14__executor_workload_ownership.sql`.
- `gamelan.executor-ownership.mode` defaults to `strict`; workload mode is opt-in.

This is implementation progress, not permission to enable workload mode by default.

#### Required authorization verification

Add workload-mode RPC tests through both service implementations:

1. Allowed registration succeeds; disallowed executor type is rejected.
2. Different workload, tenant, release, issuer or subject cannot use the registered executor.
3. Heartbeat, task streaming, unregister, ACK, result reporting and bidirectional messages enforce ownership.
4. Client-streaming and bidirectional callbacks retain the caller captured at RPC entry.
5. Missing ownership storage and database failures fail closed.
6. Revocation races and repeated unregister cannot reactivate an executor ID.
7. Both services produce equivalent outcomes for shared fixtures.

Add PostgreSQL integration tests for concurrent claims, same-owner idempotency, different-owner conflict, revoked-ID reservation, event-append rollback, lookup and owner-checked revocation.

#### Registration failure and retry

The current registration sequence commits the ownership claim and then calls the executor registry. These are not one transaction. If registry registration fails after the ownership claim succeeds, the ownership row remains reserved. Same-workload retry can claim idempotently, but this behavior needs failure-injection tests and operational documentation. Consider a pending/active state or reconciliation only if existing registry semantics cannot make retry safe; do not create a second ownership authority.

## Recommended implementation order

1. Add PostgreSQL repository integration tests for concurrent claims, idempotency, revocation, event transaction rollback and fail-closed storage errors.
2. Add workload-mode RPC conformance tests for both engine and distributed service implementations, covering every RPC and stream path.
3. Add failure-injection tests for claim-success / registry-failure / same-owner retry and unregister cleanup.
4. Add startup validation so workload mode cannot start without a resolvable durable ownership repository and compatible migration state.
5. Keep strict executor-scoped JWT as the default until the full matrix passes in CI.
6. Continue framework extraction separately: remove runtime-only types from public SPI deliberately, with consumer migration tests.
7. Define portable worker lifecycle ports and prove embedded start/dispatch/lease-loss/close without Quarkus.

## Scope and limits

This review inspected selected source files, Maven declarations, module catalog, migration and test paths. It did not resolve dependency graphs, run tests, inspect every interceptor/configuration profile, execute a database race or start either runtime. Those remain unverified.
