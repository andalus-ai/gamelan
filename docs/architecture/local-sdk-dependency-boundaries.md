# Local SDK dependency boundaries

This document extends [the framework dependency-boundary policy](dependency-boundaries.md)
to SDK implementations.

## Portable local SDK allowlist

The first portable local SDK target is:

- `sdk/gamelan-sdk-client-local`

It implements the in-process client API and should remain usable without Quarkus,
Vert.x, CDI, or MicroProfile container/runtime APIs. Its compile and runtime
classpath are inspected transitively.

## Local executor SDK classification

`sdk/gamelan-sdk-executor-local` is **not currently classified as portable**.
Its current implementation declares Quarkus Arc, Quarkus messaging, and Quarkus
gRPC dependencies. It therefore behaves as a Quarkus hosting/adapter module,
despite the `local` name.

Do not silently exempt these dependencies and call the module portable. A later
refactor should split the in-process executor implementation from optional
Quarkus discovery, messaging, and gRPC integration. Once that split exists, add
the pure local executor artifact to the portable allowlist and keep the Quarkus
adapter outside it.

Remote SDK modules are also excluded from this portable-local allowlist because
their transport dependencies are an intentional part of their implementation.

## CI report

The `Dependency Boundaries` workflow runs a Gradle init-script task against the
portable local client SDK's `compileClasspath` and `runtimeClasspath`, including
transitive components. The report is warning-only during the baseline cleanup.

The existing dependency graph already contains forbidden APIs through
`gamelan-engine-spi` (CDI, Jakarta Inject, MicroProfile Config and OpenAPI).
These are expected findings until the framework SPI extraction is completed.
The check must not be made blocking until those transitive violations have been
removed and the report is clean.

## Graduation

1. Remove container APIs from portable SPI and its downstream dependencies.
2. Keep the local client SDK's compile and runtime reports clean.
3. Extract the pure local executor implementation from its Quarkus adapter.
4. Add the extracted executor module to the allowlist.
5. Make the report fail the build only after the allowlisted module set is clean.
