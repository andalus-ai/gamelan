# Executor gRPC authorization

All executor control-plane RPCs require the `gamelan-executor` role and a
verified JWT workload identity. Authentication and role membership are
necessary but are not sufficient: the caller must also prove ownership of the
executor ID named by the RPC.

The policy covers:

- register and unregister executor
- heartbeat
- stream assigned tasks
- acknowledge tasks
- report task results
- bidirectional execution stream

Both the engine service implementation and the distributed runtime
implementation apply the same executor identity checks. The engine service
also retains its method-level `@RolesAllowed("gamelan-executor")` policy;
the distributed service uses the shared `@ExecutorRoleRequired` interceptor.

## JWT provisioning

Each executor workload token must contain:

- the `gamelan-executor` role, represented in the claim format configured for
  Quarkus/SmallRye JWT (commonly the `groups` claim);
- a non-empty `executor_id` claim identifying exactly one registered
  executor workload.

The `executor_id` claim is authoritative. An RPC request's executor ID is
only a resource selector and must match the verified claim. Missing claims,
blank claims, and mismatches are rejected. Do not use a shared cluster-wide
executor token. User-facing workflow clients must never receive this role.

Provision one workload identity per executor (or per independently isolated
executor replica, where each replica has its own registered ID). Rotate
credentials using the identity provider's normal short-lived-token process.
Existing executor tokens without `executor_id` must be migrated before
strict ownership enforcement is enabled.

## Remote gRPC acceptance profile

The `remote-e2e` worker profile is intentionally fail-closed: it enables JWT
credentials unconditionally and requires the test harness to inject a
short-lived, test-only workload token. The harness supplies the token through
both the process environment and the explicit `security.jwt.token` JVM
property; the SDK refuses to initialize an authenticated channel with a blank
token. The acceptance script also checks for the JWT interceptor initialization
message before it waits for executor registration. This test-only keypair is
not a production credential and must never be reused outside the isolated test.

## Task ownership and result acceptance

The task-stream broker records the executor assigned each streamed task.
Acknowledgement and completion operations are scoped to the authenticated
executor ID; another executor cannot acknowledge or remove that task's
ownership record. The in-memory and Redis brokers enforce the same contract.

Every result-reporting RPC first requires an authenticated executor identity.
The workflow manager continues to validate the execution token independently;
executor identity does not replace task-token validation. For streamed tasks,
broker completion is additionally scoped to the authenticated owner.

## Operational considerations

- Keep the JWT issuer, audience, signature, and expiry validation configured
  at the Quarkus authentication boundary.
- Do not accept `executor_id` from caller-supplied metadata or request fields
  as identity evidence.
- Do not grant the executor role to user-facing clients or unrelated services.
- Use distinct workload credentials and rotate them when executor ownership
  changes.
- This contract provides workload-level identity binding. Mutual TLS and
  transport-level certificate pinning remain separate deployment controls.
