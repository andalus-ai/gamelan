# gRPC authenticated request identity

Gamelan's gRPC ingress accepts standard `Authorization: Bearer <token>`
metadata through `GrpcBearerTokenSecurityMechanism`. Quarkus SmallRye JWT is
responsible for verifying the token before an `@Authenticated` service method
runs.

The `@AuthenticatedRequestContext` CDI interceptor runs at the authenticated
service boundary and copies only claims from the verified `JsonWebToken`
principal into the portable request-scoped `RequestContext`:

- `sub` (falling back to the verified principal name) becomes the actor/user ID.
- `tenant_id`, when present, becomes the authenticated tenant ID.
- A missing tenant claim does not establish a tenant. In multi-tenant mode,
  `GamelanConfig.resolveTenant` therefore continues to reject the request.
- `x-tenant-id` remains non-authoritative. Request message tenant fields are
  consistency assertions only.

The interceptor is applied to the workflow, workflow-definition, and executor
gRPC services. Those services retain their `@Authenticated` method guards.
The request context is request-scoped; Quarkus context propagation and the
executor task context hand-off carry its immutable snapshot across asynchronous
and worker boundaries.

## Distributed runtime JWT configuration

The distributed runtime uses `mp.jwt.verify.publickey.location` to configure
the SmallRye JWT verifier. The bundled `jwt/public-key.pem` is only a local
development default. Production startup requires:

- `GAMELAN_JWT_PUBLIC_KEY_LOCATION`: a mounted trusted public-key file or
  supported key location.
- `GAMELAN_JWT_ISSUER`: the expected issuer configured for the production
  `mp.jwt.verify.issuer` check.

The corresponding production properties intentionally have no fallback. Do
not deploy the bundled development key or omit issuer validation in production.

## Trust boundary and remaining work

This bridge trusts only a JWT that has already passed Quarkus JWT verification.
It does not treat arbitrary metadata, request payloads, or unsigned identity
headers as authentication. Internal service-principal/mTLS authentication is
not implemented by this bridge; it requires a separate, explicitly configured
identity provider and authorization policy. Executor authorization (which
executor may register, report results, or access a task stream) also remains a
separate policy concern from authentication and tenant propagation.
