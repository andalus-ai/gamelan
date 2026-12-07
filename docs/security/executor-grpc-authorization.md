# Executor gRPC authorization

All executor control-plane RPCs require the `gamelan-executor` role:

- register and unregister executor
- heartbeat
- stream assigned tasks
- acknowledge tasks
- report task results
- bidirectional execution stream

Both the embedded/engine service implementation and the distributed runtime
implementation apply the same method-level `@RolesAllowed` policy. JWT
authentication alone is not sufficient to call these methods.

## JWT role provisioning

The identity provider must issue the executor workload token with the
`gamelan-executor` role represented in the claim format configured for
Quarkus/SmallRye JWT (commonly the `groups` claim). User-facing workflow
clients should not receive this role. Use a distinct workload client or
service account for executor processes, with short-lived tokens and narrowly
scoped credentials.

## Current authorization granularity

This is a cluster-level executor role gate, not yet per-executor ownership.
A principal holding `gamelan-executor` can invoke executor RPCs for IDs accepted
by the registry and stream broker. Do not issue this role to ordinary users or
to unrelated workloads.

Per-executor identity binding is a separate follow-up: bind a stable executor
identity to the authenticated workload principal during registration, persist
that binding, and verify it on heartbeat, stream, acknowledgement, unregister,
and result-report operations. Result acceptance must continue to validate the
existing execution token independently; a role does not replace token
validation.

Internal mTLS/service-principal authentication is also a separate concern.
This policy assumes Quarkus has already authenticated the JWT and populated
the verified request context.
