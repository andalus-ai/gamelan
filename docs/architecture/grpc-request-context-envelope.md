# gRPC request-context envelope

## Purpose

The executor task protocol carries identity captured at workflow ingress so a
remote worker can correlate logs and, when its hosting runtime supports request
scopes, reconstruct the portable `RequestContextSnapshot`.

The fields are optional and additive. Older producers leave them empty; newer
workers treat empty values as absent.

## Wire contract

`ExecutionTask` carries:

| Field | Proto field | Meaning |
| --- | ---: | --- |
| `tenant_id` | 12 | Tenant boundary |
| `request_id` | 13 | Request/correlation identity |
| `user_id` | 14 | Authenticated caller identity |

These fields transport context; they are not authorization credentials.
Workers must authenticate the transport and validate identity against their
trust boundary. A request ID is correlation metadata, not proof of identity.

## Ingress trust rules

- `x-request-id` is accepted as correlation metadata.
- `x-tenant-id` is not accepted as an authority for selecting a tenant.
- The tenant in a gRPC request message is only a consistency assertion against
  an already-established trusted tenant context. It cannot create that context.
- Multi-tenant gRPC operations fail closed when no authenticated tenant context
  is present. Single-tenant deployments continue to use the configured default.
- A future gateway/authentication bridge must establish tenant and actor identity
  from a verified JWT principal or authenticated service identity before invoking
  tenant-scoped services. Network placement or a caller-supplied header alone is
  not sufficient proof.

## Mapping

- `NodeExecutionTask` reserves `__request_id__` and `__user_id__` context keys.
- `GrpcMapper` maps those keys to the optional protobuf fields.
- `GrpcExecutorTransport` restores non-empty fields into the worker task context.
- Existing `tenant_id` mapping and execution-token tenant validation remain in place.

## Lifecycle boundary

This change transports identity; it does not activate CDI request scope or
install thread-local state. A runtime adapter should construct a
`RequestContextSnapshot` from received tenant/request/user values and use its
scoped task decorator around executor invocation. The portable SPI remains free
of Quarkus lifecycle APIs.

The current server-side `GrpcExecutorAdapter` is still a placeholder, so this
protocol mapping is a compatibility foundation rather than a claim of completed
end-to-end remote dispatch.

## Compatibility

The new fields use previously unused field numbers 13 and 14. Existing field
numbers are unchanged. Proto3 string defaults are empty, and both sides ignore
empty values, so older payloads remain valid.
