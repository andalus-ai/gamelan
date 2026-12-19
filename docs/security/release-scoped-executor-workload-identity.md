# Release-scoped executor workload identity

**Status:** Opt-in runtime enforcement implemented in both gRPC service paths; strict executor-scoped mode remains the default. PostgreSQL adapter and migration exist; workload-mode RPC and persistence integration coverage remains incomplete.  
**Scope:** Gamelan executor control-plane authorization and Wayang remote releases

## Context

Gamelan currently requires the `gamelan-executor` role and a verified JWT containing
an `executor_id` claim. `AuthenticatedExecutorIdentity` compares that claim with
the executor ID selected by each RPC. This is a sound per-executor boundary, but it
requires one independently provisioned credential for every executor ID.

A Wayang release can create several executor instances dynamically (for example,
one per element type) and may recreate them with new IDs. Requiring a separate
credential for every generated ID creates unnecessary credential lifecycle
coupling.

This design extends the existing per-executor model. It does not replace its
ownership checks, broker ownership checks, queue fencing, or execution-token
validation.

## Decision

Add a **release-scoped workload identity** mode alongside the existing
**executor-scoped identity** mode.

A release workload identity represents one deployed release/workload. It may
register multiple executor IDs, but only within the tenant, release, and executor
type scope granted by its verified token. Gamelan persists the owner binding for
each registered executor and checks that binding on every subsequent operation.

The workload identity is not a cluster-wide group membership shortcut. The
`gamelan-executor` role remains necessary but is never sufficient by itself.

### Identity modes

1. **Executor-scoped (existing):** a verified `executor_id` claim identifies one
   executor. The claim must exactly match the RPC executor selector.
2. **Release-scoped (new):** a verified `workload_id`, `release_id`, and
   `tenant_id` identify the release workload. The token must carry an explicit
   executor registration permission and an allow-list of executor types. It does
   not assert ownership of arbitrary executor IDs; Gamelan establishes ownership
   atomically during registration.

Do not silently interpret a token without `executor_id` as a release token.
Release-scoped mode requires all required claims and explicit permission.

## Token contract

The following is an illustrative payload, not a finalized identity-provider
configuration:

```json
{
  "iss": "https://identity.example",
  "sub": "service-account:wayang-release-123",
  "aud": "gamelan",
  "tenant_id": "tenant-456",
  "release_id": "release-123",
  "workload_id": "workload-789",
  "groups": ["gamelan-executor"],
  "allowed_executor_types": ["human", "http", "database", "agent"],
  "registration_allowed": true,
  "iat": 1797680000,
  "exp": 1797680300
}
```

Requirements:

- Signature, issuer, audience, expiry, and not-before validation occur at the
  configured authentication boundary.
- The workload identity key is derived from verified issuer plus subject and
  the explicit stable `workload_id`; it must not come from RPC metadata.
- Tenant and release claims are required and non-blank in release mode.
- Executor type authorization uses a normalized exact allow-list. Wildcards and
  implicit "all types" defaults are not allowed.
- Tokens are short-lived and rotated. Registration permission can be separated
  from operational permission in a later capability refinement.
- Do not place private keys or long-lived shared secrets in generated release
  artifacts or source control.

## Durable ownership model

Introduce a persistence contract separate from mutable executor health and
registration metadata:

```text
ExecutorOwnership
  executor_id       primary key / unique
  tenant_id         immutable owner scope
  release_id        immutable owner scope
  workload_id       immutable owner identity
  issuer            verified JWT issuer
  subject           verified JWT subject
  executor_type     normalized authorized type
  created_at
  updated_at
  status            ACTIVE | REVOKED
  version           optimistic/concurrency version
```

The exact storage mapping belongs in the runtime adapter. The engine-facing
contract must remain transport- and persistence-implementation neutral.

The ownership record is not the executor's mutable metadata. Updating endpoint,
health, heartbeat, capacity, or supported-node metadata must never change its
owner.

### Atomic registration

Registration must be a single atomic ownership operation:

- Validate role, verified workload identity, tenant, release, registration
  permission, and allowed executor type before writing.
- If the executor ID is unowned, create its owner binding and executor record
  atomically, or use a recoverable transaction/outbox strategy that cannot leave
  an executable unowned record.
- If the ID is already bound to the same workload, tenant, release, and type,
  permit an idempotent retry without changing ownership.
- If the ID is bound to another owner or type, reject with permission denied /
  conflict. Never overwrite or transfer ownership during registration.
- Concurrent first registrations for the same ID must have exactly one winner.
- Unregistration revokes the active binding and retains its tombstone. An
  executor ID is never recycled or claimable by a different workload.

### Authorization on every operation

For release-scoped identities, Gamelan must resolve the persisted ownership
binding and require exact equality of the authenticated workload, tenant, and
release before allowing:

- register (atomic create/idempotent same-owner retry);
- heartbeat;
- task streaming;
- unregister;
- task acknowledgement;
- result reporting; and
- bidirectional execution-stream messages.

Capture the verified immutable identity at RPC entry for client-streaming and
bidirectional RPCs. Do not look up request-scoped security state from deferred
stream callbacks.

Keep existing broker-level task-owner and queue-fencing checks. A workload
owning an executor does not thereby own every task; the executor must still be
the recorded task owner and present the correct lease/fencing context.

Keep workflow execution-token validation independent. Executor or workload
identity must never replace execution-token validation.

## SPI and module boundaries

- Engine/core defines a small ownership model and asynchronous repository /
  authorization SPI. It must not depend on a particular database, Quarkus
  security implementation, JWT library, or Wayang release format.
- Quarkus runtime adapters resolve verified JWT claims and provide persistence.
- Both embedded/engine and distributed gRPC service implementations use the
  same authorization policy and ownership contract.
- Wayang is a workload-identity client, not the authority that decides whether
  an executor ID is already owned.
- Iket may enforce transport and gateway policy, but Gamelan remains the
  authority for executor ownership.
- Do not add a general-purpose "group claim" bypass.

## Failure behavior

Fail closed:

- missing/invalid identity or role: unauthenticated / permission denied;
- missing release claims or registration permission: permission denied;
- executor type outside the allow-list: permission denied;
- unknown executor for heartbeat, stream, ACK, result, or unregister: not found
  or permission denied without disclosing another tenant's ownership;
- owner, tenant, release, issuer/subject, or workload mismatch: permission
  denied;
- conflicting or racing registration by another owner: conflict / permission
  denied;
- ownership storage unavailable: unavailable; never fall back to role-only
  authorization or accept an unverified request selector.

Error mapping must avoid revealing whether an executor ID belongs to another
tenant or release.

## Required security tests

1. Existing executor-scoped JWT still succeeds only for its exact executor ID.
2. Missing, blank, malformed, expired, wrong-issuer, wrong-audience, and
   wrong-role tokens are rejected by the authentication boundary.
3. Release token without `workload_id`, `release_id`, `tenant_id`, registration
   permission, or executor type allow-list is rejected.
4. Release token can register two distinct allowed executor types with
   independently generated executor IDs.
5. Release token cannot register a disallowed executor type.
6. Same-workload duplicate registration is idempotent.
7. Different workload cannot claim an existing executor ID.
8. Concurrent competing registration has one owner and no partial record.
9. Same workload cannot cross tenant or release boundaries by changing request
   fields or metadata.
10. Heartbeat, streaming, unregister, ACK, result reporting, and bidirectional
    messages all enforce the persisted owner binding.
11. Deferred stream callbacks use the identity captured at RPC entry.
12. Task broker owner, lease ID, fencing token, and execution token checks
    continue to reject cross-executor and stale work.
13. Ownership-store failures fail closed.
14. Revoked workload and revoked executor bindings cannot continue operating.

## Implementation status

The first implementation slice adds the portable types in
`framework/gamelan-engine-spi`:

- `ExecutorWorkloadIdentity`: verified owner claims plus an explicit
  normalized executor-type allow-list; it is not a JWT parser.
- `ExecutorOwnership`: immutable owner binding separate from mutable executor
  registration metadata.
- `OwnershipClaimResult`: explicit new-claim, same-owner-idempotent, and
  conflicting-owner outcomes.
- `ExecutorOwnershipRepository`: asynchronous SPI for atomic claim, lookup,
  and owner-checked revocation.

The portable SPI is now wired through `AuthenticatedExecutorIdentity` and both engine and distributed `ExecutorServiceImpl` implementations. Workload mode is selected with `gamelan.executor-ownership.mode=workload`; the default remains `strict`. The distributed runtime provides `PostgresExecutorOwnershipRepository`, selected with `gamelan.executor-ownership.store=postgres`, and Flyway migration V14 creates the ownership and event tables.

The shared resolver is called for registration, unregister, heartbeat, task streaming, ACK, result reporting and bidirectional stream messages. Phase 3B added focused cross-executor rejection tests to both service implementations. Phase 3C adds a Testcontainers-backed PostgreSQL repository suite for concurrent same-owner and competing-owner claims, owner/type conflict privacy, revocation, concurrent revocation, audit counts and permanent tombstones.

**Verification status:** the Phase 3C integration tests are committed but have not yet been executed. They do not prove process restart recovery, registry-failure recovery, real gRPC authentication/interceptor behavior, or multi-process/multi-replica behavior. Keep workload mode disabled until CI and the remaining RPC/failure-injection matrix pass.

## Rollout

1. **[implemented, CI pending]** Add PostgreSQL repository integration tests for competing claims, idempotent retries, revocation, concurrent transitions and audit event counts. Add transaction rollback and fail-closed storage tests in the next persistence slice.
2. Add workload-mode RPC conformance tests for both engine and distributed service implementations, covering every RPC and streaming path with authenticated principals and the real ownership repository.
3. Add failure-injection tests for a successful ownership claim followed by executor-registry failure, then verify same-owner retry and cleanup behavior.
4. Update Wayang to obtain one short-lived release workload token and register dynamic executor IDs under that identity.
5. Update the remote-release E2E to exercise positive and negative workload-identity cases.
6. Keep strict executor-scoped mode as the default until the complete persistence and RPC matrix passes in CI; never introduce a permissive fallback.

## Compatibility

The existing `executor_id` mode remains supported. Existing executor tokens
without release claims continue to work only in that strict per-executor mode.
Release-scoped mode is opt-in until its durable ownership implementation and
integration tests are complete.

### PostgreSQL persistence adapter

The distributed runtime now contains an opt-in PostgreSQL adapter and Flyway
migration V14:

- `executor_ownerships` reserves each executor ID with a unique primary key.
  Claims use insert-first conflict handling; they do not update existing
  ownership rows.
- A duplicate is accepted only for the same stable owner and executor type
  while the existing binding is ACTIVE. A revoked ID remains reserved.
- `executor_ownership_events` records successful claims and revocations in
  the same transaction as the state transition.
- Revocation is conditional on the complete stable owner identity and current
  ACTIVE status.
- The adapter is selected with
  `gamelan.executor-ownership.store=postgres`. `AuthenticatedExecutorIdentity`
  uses the repository for workload registration claims, ownership lookups and
  revocation; both engine and distributed gRPC executor services call that
  shared policy. The adapter and RPC paths still need dedicated workload-mode
  integration and concurrency tests.

This is an opt-in workload-scoped authentication path, not the default. Existing strict `executor_id` JWT authorization remains authoritative unless `gamelan.executor-ownership.mode=workload` is explicitly configured.
until the shared registration/RPC enforcement and concurrency integration
tests are complete.

### Authenticated workload caller and protocol identity

The runtime identity resolver now has an opt-in workload mode. It constructs
the workload identity only from the verified JWT principal and requires
issuer, subject, tenant, release, workload, an explicit
`allowed_executor_types` collection, and a boolean `registration_allowed`
claim. Workload tokens containing an `executor_id` claim are rejected to
avoid mixing the two authentication models.

The resolver exposes asynchronous operations to atomically claim an executor
during registration and to verify an ACTIVE persisted binding for subsequent
operations. If the ownership repository is unavailable, authorization fails
closed.

The gRPC protocol adds `executor_id` to `TaskAcknowledgement` and
`TaskResult` using new field numbers. This is required because one workload
credential may own multiple executor IDs; the server must not guess which
executor sent an ACK or result. Existing strict per-executor clients remain
compatible when these fields are omitted.

### Executor RPC enforcement — Phase 3B

Both executor gRPC service implementations now capture the authenticated
caller once at RPC entry and use the asynchronous ownership policy before
accessing registry, broker, or workflow state:

- Registration claims the executor ID before publishing the executor to the
  registry. The claim is atomic in the configured ownership repository.
- Unregister first verifies and revokes the ACTIVE persisted binding; the
  revoked row remains reserved. Heartbeat and task streaming verify the ACTIVE
  persisted binding before operating on the selected executor.
- Unary ACKs and client-streamed results authorize each message's explicit
  `executor_id` when present. Workload mode requires it; legacy strict tokens
  may omit it because their JWT identifies exactly one executor.
- Bidirectional streams retain the immutable caller captured at entry and
  authorize every heartbeat, ACK, and result message independently.
- Broker task ownership, lease/fencing validation, and workflow execution-token
  processing remain separate checks and have not been replaced.

Focused service tests now cover strict-mode compatibility and rejection of
cross-executor selectors/message identities in both implementations.

**Status:** Phase 3B is merged. Phase 3C's dedicated PostgreSQL Testcontainers
suite is now added in PR #396; its CI run is queued, not yet passed. Maven/Gradle
builds and real gRPC workload-mode integration tests remain unverified.
Distributed configuration remains `gamelan.executor-ownership.mode=strict`;
workload mode must remain disabled until the complete security and integration
suite passes.


## Source conformance note

Ownership is claimed in PostgreSQL before executor-registry registration is attempted. These are sequential operations, not one cross-store atomic transaction. If registry registration fails, the owner binding remains reserved; the same workload can retry idempotently. This recovery path requires explicit failure-injection tests before broad rollout.

See [current implementation conformance](../architecture/current-implementation-conformance.md) for source/test evidence and remaining verification.
