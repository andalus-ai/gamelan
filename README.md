# Gamelan

**Gamelan is a generic, embeddable and distributed workflow execution engine.**

It provides workflow execution, lifecycle management, scheduling, persistence contracts, recovery, executor coordination, and extension points. It is designed to be embedded in an ordinary JVM application or deployed as a standalone or distributed runtime.

Gamelan is independent of any workflow designer, agent framework, or business application platform.

## Runtime modes

| Mode | Description | Quarkus required? |
|---|---|---|
| Embedded library | Run the engine inside the host JVM; host controls lifecycle and adapters | No |
| Standalone runtime | Deploy one Gamelan service with optional API and persistence integrations | Quarkus production runtime |
| Distributed runtime | Scale coordinators and executor workers independently using shared durable state and transport | Quarkus production runtime |

All modes share the same engine core and workflow semantics. Embedded mode must not require a network listener, Kafka, Redis, Consul, or gRPC. Durable recovery requires a durable persistence adapter; in-memory mode is intentionally ephemeral.

## Architecture

```mermaid
flowchart TB
  subgraph framework["Portable framework — no Quarkus runtime"]
    spi["Engine SPI / domain"]
    core["Execution core / DAG"]
    plugins["Plugin and executor SPI"]
    spi --> core
    spi --> plugins
  end
  subgraph adapters["Optional adapters"]
    persistence["Persistence"]
    transport["gRPC / Kafka / HTTP"]
    discovery["Service discovery"]
  end
  subgraph modes["Hosting modes"]
    embedded["Embedded JVM"]
    standalone["Quarkus standalone"]
    distributed["Quarkus distributed"]
  end
  framework --> adapters
  framework --> modes
  adapters --> modes
```

## Repository structure

- framework/ — portable workflow model, engine SPI, execution core, DAG, plugin SPI, and local SDK primitives.
- runtime/ — Quarkus runtime hosting, persistence, executor registry, protocols, and optional infrastructure integrations.
- sdk/ — local and remote client/executor SDKs.
- examples/ — usage examples and integration tests.

## Architectural rules

- The framework must work without Quarkus on the runtime classpath.
- Quarkus is an integration and production-hosting choice, not the engine's programming model.
- Persistence, scheduling, executor discovery, transports, and telemetry are replaceable adapters.
- Distributed delivery is treated as at-least-once; use idempotency, leases/fencing tokens, and compensation to handle retries and crashes.
- Do not promise exactly-once execution of arbitrary external side effects.

See [Runtime modes and framework boundary](docs/architecture/runtime-modes.md) and [AGENTS.md](AGENTS.md).

See the [roadmap](docs/ROADMAP.md) for what is planned for the embedded, standalone and distributed modes.

## Build

The project targets Java 25. Quarkus 4 requires Java 21 or newer; Java 25 is the selected compiler target.

- Maven: ./mvnw -DskipTests=false test
- Gradle: ./gradlew test

Run the relevant framework, standalone, and distributed module checks separately during migration. The commands above are entry points, not a claim that all optional modules currently pass.

## Quarkus migration

The Quarkus 4.0.1 platform version is centrally aligned in Maven and Gradle for the migration branch. See the [Quarkus 4 migration guide](https://github.com/quarkusio/quarkus/wiki/Migration-Guide-4.0).
