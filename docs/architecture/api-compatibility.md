# Public API and compatibility policy

Status: policy for the 0.x development line, effective immediately.

This policy applies to artifacts intended for external consumers. It makes compatibility
expectations explicit without treating every public Java symbol as a supported extension point.

## API surface

The supported API is limited to:

- Types and members in packages documented as public entry points by the relevant module.
- Interfaces, DTOs, enums, annotations, and builder/configuration contracts explicitly
  described as public in module documentation.
- SPI contracts consumed by independently implemented adapters or providers.
- Public client SDK contracts intended to be used by host applications.

Implementation packages, runtime wiring, generated gRPC/protobuf classes, persistence
implementations, internal schedulers, and Quarkus adapter classes are not stable extension
points unless a module explicitly documents otherwise.

A Java `public` modifier is necessary for cross-module access, but is not by itself a
promise of compatibility. Each module must identify its supported packages and extension
points before its first stable release. Avoid exposing implementation classes through
public method signatures.

## Versioning

Gamelan follows semantic versioning once it reaches 1.0.0:

- **Patch**: backwards-compatible bug fixes and internal changes.
- **Minor**: backwards-compatible capabilities, additive SPI methods with safe defaults,
  and additive API types.
- **Major**: removal or incompatible change to a supported API, SPI, wire contract, or
  persisted format.

Before 1.0.0, minor releases may contain breaking changes, but they must still be
intentional, documented in release notes, and accompanied by migration guidance. Patch
releases must not knowingly break supported API or persisted data compatibility.

The Java baseline, Quarkus baseline, and supported runtime modes are part of the published
compatibility matrix, not implicit implementation details.

## Deprecation and removal

For a supported API, prefer this sequence:

1. Mark the old contract deprecated and document its replacement.
2. Keep it functional for at least one minor release where practical.
3. Record the planned removal and migration steps in release notes.
4. Remove it only in a major release after 1.0.0.

Security vulnerabilities, data-corruption risks, or an impossible-to-support contract may
require an accelerated change. Such exceptions must be called out explicitly, with impact
and migration notes.

Do not deprecate an API without naming its replacement or explaining why no replacement
exists.

## SPI evolution rules

SPI changes need stricter review than ordinary implementation changes:

- Prefer new subinterfaces or capability interfaces over adding abstract methods to an
  existing provider interface.
- If an interface must gain a method, provide a meaningful default only when that default
  preserves correct semantics; never use a silent no-op for required behavior.
- Do not change callback ordering, threading, cancellation, retry, idempotency, or resource
  ownership semantics without documenting the behavioral impact.
- Keep transport, CDI, Quarkus, Vert.x, and persistence implementation types out of portable
  SPI signatures.
- Add contract tests for every changed provider contract and run them against all in-repo
  implementations.

## Compatibility verification

The repository currently has no declared 1.0 API baseline. Therefore the first step is to
publish an explicit public-package inventory and capture a baseline from the first release
candidate.

After that baseline exists:

- Run japicmp (or an equivalent bytecode-level checker) for supported SPI and SDK artifacts
  against the latest release of the same compatibility line.
- Fail CI on accidental binary-incompatible changes to supported packages.
- Allow intentional breaking changes only when the target version permits them and the PR
  includes a migration note plus release-note entry.
- Test source compatibility through consumer fixtures that compile against the published
  artifacts; bytecode comparison alone cannot detect every source or behavioral break.
- Keep protobuf/gRPC wire compatibility checks separate from Java API checks, and keep
  persisted-data migration tests separate from both.

Until the first baseline is available, CI must not claim binary compatibility merely because
the modules compile. PRs changing public SPI/SDK signatures must identify the affected
consumers and include focused compatibility tests.

## Pull request checklist

For a change to a public SPI or SDK contract, reviewers should be able to answer:

- Is the changed type in a documented supported package?
- Does the change preserve source and binary compatibility?
- Does it alter lifecycle, threading, ordering, retry, cancellation, or ownership semantics?
- Are all in-repository providers and adapters updated and covered by contract tests?
- Is a migration note required for external implementers?
- Does the compatibility matrix need an update?

A change that cannot answer these questions is not ready to merge as a public contract change.


## Protobuf wire compatibility

All protobuf modules are checked in CI with Buf's `WIRE` breaking-change rules
against the pull request's target branch. This is a wire-compatibility check;
it does not establish semantic compatibility for authorization, tenancy,
idempotency, task ownership, or workflow execution behavior.

Protocol evolution rules:

- Never reuse a removed field number or enum numeric value.
- Reserve both the number and name of removed fields and enum values.
- Add fields with new numbers; do not renumber existing fields.
- Do not change field types, cardinality, oneof membership, or message/service
  identity when doing so would break existing wire clients.
- Preserve enum numeric assignments and existing RPC method contracts.
- Add new enum values only at unused numeric values; older clients may surface an unknown value and
  must not reinterpret it as success or failure. Document the minimum client version needed to act on
  newly introduced statuses.
- Treat package and service renames as breaking changes.
- Keep old fields readable for a migration window when a protocol migration
  requires introducing a replacement field.

## Versioning before and after 1.0

Before 1.0.0, minor releases may contain intentional breaking changes, but they
must be called out in release notes and accompanied by migration guidance.
Patch releases must not knowingly break supported API or persisted-data
compatibility.

Starting with 1.0.0, supported Java APIs and protobuf wire contracts follow
Semantic Versioning: patch releases are compatible fixes, minor releases are
backward-compatible additions/deprecations, and major releases may remove or
incompatibly change supported contracts. Prefer at least one minor release of
deprecation before removal, except for security or data-integrity emergencies.

A PR changing a public Java or protobuf contract must identify the affected
artifact/protocol, classify the change as additive/deprecated/breaking, explain
impact on embedded hosts and remote executors, and include migration steps.

See also [dependency boundaries](dependency-boundaries.md) and the
[executor queue fencing contract](executor-queue-fencing.md).
