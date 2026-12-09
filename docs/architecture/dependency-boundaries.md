# Dependency boundaries

## Intended module layers

Gamelan has three dependency layers:

- **Framework** (`framework/**`): portable workflow model, lifecycle, orchestration contracts and implementations. It must not require a Quarkus runtime, Vert.x, CDI container APIs, or MicroProfile runtime APIs.
- **SDK** (`sdk/**`): local SDKs remain portable; remote SDKs may depend on their selected transport implementation.
- **Runtime and protocol adapters** (`runtime/**`): Quarkus, Vert.x, gRPC, Kafka, persistence-provider and hosting integrations belong here.

A framework module may depend on stable Java/Jakarta data contracts only where those contracts are deliberately part of its public API. Container injection and hosting APIs are not framework contracts.

## Transitional CI guard (R0.1)

The framework Maven parent runs Maven Enforcer's `bannedDependencies` rule during `validate`.
It searches transitively and ignores test scope. It currently uses `fail=false`: violations are
reported as warnings so existing consumers and CI are not broken while the baseline is cleaned up.

The initial forbidden dependency families are:

- `io.quarkus:*`
- `io.vertx:*`
- `jakarta.enterprise:*`
- `jakarta.inject:*`
- `org.eclipse.microprofile.config:*`
- `org.eclipse.microprofile.openapi:*`
- `org.eclipse.microprofile.reactive.messaging:*`

This is an intentionally broad framework boundary. If a specific API is genuinely required by
the portable public contract, document the exception here and narrow the rule rather than silently
adding an exclusion.

## Known baseline at introduction

The repository dependency declarations show at least these known violations:

| Module | Dependency family | Intended follow-up |
|---|---|---|
| `gamelan-engine-core` | Quarkus Arc and Quarkus Vert.x | Remaining execution and integration classes still require extraction; CDI startup, engine-context assembly, plugin configuration/registry producers, filesystem plugin loading, and the Vert.x WebClient producer have been relocated to `runtime/gamelan-engine` |
| `gamelan-engine-core` | MicroProfile Config | The MicroProfile-backed `Configuration` adapter and CDI-bound `PluginConfig` have been relocated to `runtime/gamelan-engine`; the portable `Configuration` contract remains in the framework |
| `gamelan-engine-spi` | CDI API and Jakarta Inject | Remove container annotations from portable SPI or isolate optional integration API |
| `gamelan-engine-spi` | MicroProfile OpenAPI | Move API documentation annotations to runtime/resource adapters |

The guard also detects transitive violations, so a portable module cannot hide a forbidden
dependency behind another framework module.

The local executor SDK is outside the framework Maven parent and is therefore **not yet covered**.
R0.2 must extend equivalent checks to portable local SDK modules without banning transports from
remote SDKs.

## R1 extraction progress

R1 extraction has started moving hosting-only classes out of `framework/gamelan-engine-core`:

- `EngineBootstrap` (CDI lifecycle startup)
- `DefaultEngineContext` (CDI-backed engine dependency assembly and plugin startup)
- `PluginRegistryProducer` (CDI registry producer)
- `PluginConfig` (MicroProfile Config injection adapter)
- `FilePluginLoader` (filesystem/JAR discovery adapter)
- `WebClientProducer` (Vert.x WebClient production)
- `MicroProfileConfiguration` (MicroProfile Config adapter)
- `WorkflowEngineProducer` (CDI factory for the portable workflow engine)
- `WorkflowBindingResolverProducer` (CDI registration for the portable default binding resolver)

The runtime module owns CDI construction for container-neutral components. `DefaultWorkflowBindingResolver` remains in framework core as an ordinary Java implementation; `WorkflowBindingResolverProducer` registers it as a CDI bean from the Quarkus runtime module. The relocated hosting adapters retain their package names for source compatibility, but their implementation now ships from the Quarkus runtime module. `DefaultWorkflowEngine` now uses explicit constructor injection for its optional `ExtensionRegistry` and contains no CDI annotations. The Quarkus runtime owns its CDI-scoped construction through `WorkflowEngineProducer`. This remains incremental: `gamelan-engine-core` still declares Quarkus Arc, Quarkus Vert.x, Mutiny, and other runtime dependencies, and additional framework classes still need extraction before those module dependencies can be removed.

## Graduation to blocking enforcement

1. Run the report on every pull request and retain the warning output.
2. Remove the known violations and verify the affected module's public API and tests.
3. Add the local SDK boundary check, with transport-specific remote modules explicitly allowed.
4. Change `<fail>false</fail>` to `<fail>true</fail>` once the relevant module set is clean.
5. Keep a small, reviewed exception list; do not disable transitive scanning.

The boundary check is architectural protection, not a substitute for the plain-JVM embedded
integration test. R1 must still prove the resulting runtime classpath contains no Quarkus or
Vert.x classes and starts without opening a listener.
