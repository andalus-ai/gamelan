# Dependency boundaries

**Last reconciled:** 2026-12-19

## Intended module layers

Gamelan has three main dependency layers:

- **Framework** (`framework/**`): workflow model, engine/plugin contracts, execution core and DAG extension. This layer is being made portable and must not require a Quarkus runtime or infrastructure service.
- **SDK** (`sdk/**`): local SDKs should remain portable; remote SDKs may depend on their selected transport implementation.
- **Runtime and protocol adapters** (`runtime/**`): Quarkus hosting, CDI composition, Vert.x integration, gRPC/Kafka protocols, persistence providers, executor registry and infrastructure integrations.

A directory name is not proof of dependency purity. Inspect both Maven and Gradle declarations and the resolved compile/runtime graphs.

## Current declaration-level snapshot

The following is a source/build-file inspection of the current `main` branch, not a claim that resolved transitive classpaths or every source import have been exhaustively checked.

| Module | Current direct declaration evidence | Remaining boundary work |
|---|---|---|
| `gamelan-engine-core` | Maven declares Jakarta CDI API, MicroProfile Config API, Mutiny and SLF4J. Quarkus JUnit dependencies are test-scoped. The current Maven production dependency block does not directly declare Quarkus Arc or Quarkus Vert.x. | Remove or adapt remaining container/config APIs; inspect source imports and Gradle declarations; prove the resolved classpath. |
| `gamelan-engine-spi` | Maven declares Mutiny, SLF4J, CDI/Inject, Jackson annotations, Jakarta Validation and MicroProfile OpenAPI. | Inventory public signatures and source consumers; move hosting, serialization, validation and API-documentation concerns behind adapters where compatibility permits. |
| `gamelan-plugin-spi` | The roadmap/audit records CDI, Mutiny, MicroProfile JWT and SmallRye Mutiny Vert.x WebClient coupling. | Re-fetch current Maven/Gradle declarations and source imports before treating this as a verified current list; separate portable plugin contracts from client/transport implementation. |
| Local SDKs | Separate modules under `sdk/`; the profile catalog composes local and remote clients/executors independently. | Audit resolved dependencies and source imports; local SDKs must not pull remote gRPC/Kafka/Quarkus hosting merely to execute in-process. |
| Runtime modules | `runtime/**` deliberately composes Quarkus 4.x, persistence and protocol integrations. | Keep Quarkus versions centrally aligned and verify standalone/distributed profiles independently. |

The framework is **not yet proven to be a plain-JVM, container-free runtime**. Removing direct Quarkus Arc/Vert.x dependencies from one module is useful progress, but CDI/MicroProfile APIs, runtime-oriented SPI signatures, orchestration wiring and the end-to-end execution path still require evidence.

## Transitional dependency guard

The framework Maven parent contains a Maven Enforcer `bannedDependencies` check in report-only mode. It is a warning mechanism while known violations are cleaned up; it is not yet proof that the framework boundary is clean or blocking in CI.

The intended forbidden families for portable framework modules include:

- `io.quarkus:*`
- `io.vertx:*`
- CDI container APIs/implementations where they are not part of a deliberately approved public contract
- MicroProfile runtime/configuration APIs where a plain Java contract can replace them
- Transport and infrastructure clients such as Kafka, Redis and server implementations

Do not mechanically ban an API that is intentionally part of a compatibility surface. First inventory public signatures, source imports, transitive dependencies and downstream consumers; then document any exception narrowly.

The local SDK boundary needs equivalent checks, with transport-specific remote SDK modules explicitly excluded from the local-only rule.

## Extraction progress and constraints

- Hosting-specific construction and lifecycle classes have been moved incrementally from framework core into runtime composition.
- Explicit executor-client registry/factory seams and plugin-host lifecycle contracts have been introduced.
- Plugin manager/classloader and CDI plugin-service composition have been moved into runtime implementation modules, while framework-facing contracts remain in SPI.
- The portable queue contract and worker lease-renewal/dispatch-timeout decomposition are incremental seams; they do not alone prove portable worker execution.
- `WorkflowDefinitionValidator` owns mandatory structural validation and DAG cycle detection. Runtime validation may pass the immutable compiled topology snapshot to optional DAG policy plugins. Do not repeat canonical cycle detection or create another topology authority.

These are incremental implementation facts recorded in the current roadmap/audit. Verify the referenced code and tests before expanding the claims.

## Incomplete executor adapter placeholders

The `GrpcExecutorAdapter` and `HttpExecutorAdapter` classes under
`gamelan-runtime-core` are retained as deprecated source-compatibility placeholders,
not production transports. Their `execute` methods deliberately fail with
`UnsupportedOperationException`. They are not CDI beans and must not be auto-registered
by `ExecutorAdapterRegistry`, because doing so would report a transport as available
when it cannot execute work. Their presence is not evidence of HTTP or gRPC transport
support; qualify the actual transport modules independently.

## Required verification before declaring the boundary complete

1. Compare Maven and Gradle dependency declarations for every framework and local SDK module.
2. Inspect resolved compile and runtime dependency graphs, including transitive dependencies.
3. Inventory production-source imports and public API signatures for CDI, MicroProfile, Mutiny, Vert.x and Quarkus types.
4. Make dependency-boundary checks blocking after the known violations are addressed and reviewed.
5. Run a plain-JVM integration test that starts the engine, submits and executes a real workflow, handles failure/cancellation, closes cleanly, and proves no Quarkus/Vert.x runtime or listener is required.
6. Run standalone and distributed Quarkus 4.x verification separately.
7. Preserve API compatibility or document intentional module/artifact changes and migration steps.

A dependency check is necessary but not sufficient. Framework decoupling is complete only when both the dependency graph and the real embedded execution path meet the contract.
