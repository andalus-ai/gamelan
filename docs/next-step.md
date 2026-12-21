# Gamelan next steps

**This file is a navigation pointer, not an independent roadmap.** The old proposal below has been superseded by the current architecture and implementation roadmap.

## Current direction

Gamelan is an independent, general-purpose workflow execution engine. Keep its workflow semantics and durable orchestration separate from Andalus agent intelligence and Wayang authoring.

- Workflow modes remain **DAG, FLOW and STATE**. Do not add an AGENTIC mode.
- Agentic workloads are the first production qualification profile.
- Keep one canonical compiler/compiled topology and one authoritative run lifecycle.
- Keep the framework portable by moving hosting/infrastructure concerns behind adapters; do not claim plain-JVM independence until dependency and end-to-end checks prove it.
- Keep Quarkus 4.x and Java 25 aligned across runtime build configurations.
- Keep workload-scoped executor authorization opt-in; both gRPC services call the shared policy, but workload-mode RPC and PostgreSQL concurrency/integration tests remain incomplete.

## Read these sources of truth

1. [Architecture overview](goal_architecture.md)
2. [Andalus integration boundary](architecture/andalus-integration-boundary.md)
3. [Runtime modes](architecture/runtime-modes.md)
4. [Dependency-boundary status](architecture/dependency-boundaries.md)
5. [Canonical DAG topology reuse](architecture/canonical-dag-topology-reuse.md)
6. [Implementation roadmap](ROADMAP.md)
7. [Executor workload identity security contract](security/release-scoped-executor-workload-identity.md)

## Immediate implementation priorities

1. Add PostgreSQL ownership repository integration tests, including competing claims, idempotency, revocation and transaction rollback.
2. Add workload-mode RPC conformance tests for both engine and distributed gRPC service implementations.
3. Test ownership-claim success followed by registry failure, then same-owner retry and cleanup.
4. Continue portable orchestration and worker lifecycle decomposition without introducing parallel run managers or schedulers.
5. Prove a real plain-JVM embedded workflow path, including failure, cancellation, shutdown and dependency/socket checks.
6. Qualify standalone and distributed runtime behavior with restart, crash-consistency, lease/fencing, tenant-isolation and recovery tests.

Use [docs/ROADMAP.md](ROADMAP.md) for phase status, evidence labels, acceptance criteria and open dependencies. Update this pointer whenever the roadmap changes; do not maintain a second competing priority list here.
