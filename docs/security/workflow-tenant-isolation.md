# Workflow tenant isolation

## Trust boundary

Workflow run tenant identity is established by an authenticated identity, not by a caller-controlled routing value.

- REST: `JwtTenantFilter` copies the verified JWT `tenant_id` claim into the request-scoped `RequestContext`. `TenantHeaderFilter` intentionally ignores `X-Tenant-ID`.
- gRPC: workflow service methods require `@Authenticated` and `@AuthenticatedRequestContext`. The interceptor copies the verified JWT `tenant_id` claim into `RequestContext`. `GrpcTenantInterceptor` intentionally ignores `x-tenant-id`.
- Both transports resolve the effective tenant through `GamelanConfig.resolveTenant(...)`. In multi-tenant mode, a missing authenticated tenant fails closed. In single-tenant mode, the configured default tenant remains available for local/standalone deployments.
- REST workflow-run endpoints translate a missing authenticated tenant into HTTP 403 rather than silently using the configured default.
- The gRPC workflow and workflow-definition services use the same resolver; tenant mismatch assertions are rejected before run/definition operations.

## REST workflow run behavior

`WorkflowRunResource.tenant()` must call `GamelanConfig.resolveTenant(requestContext, null)`. Do not replace it with `requestContext.getTenantId().orElseGet(config::getDefaultTenant)`: that bypasses the multi-tenant fail-closed policy.

The REST create endpoint overwrites the tenant on the incoming create request with the resolved authenticated tenant. A body field or header must never select the tenant for a workflow run.

## Required tests

- Missing authenticated tenant in multi-tenant mode is rejected at the REST resource boundary.
- A trusted authenticated tenant is used for REST workflow operations.
- Single-tenant mode continues to use the configured default tenant.
- Caller-supplied REST tenant headers do not establish or override request tenant context.
- gRPC authenticated-context tests verify subject and tenant claims are copied from the verified JWT, and missing tenant claims clear any previous tenant value.
- Tenant mismatch tests verify a requested tenant cannot override the authenticated tenant.
- PostgreSQL repository conformance coverage verifies tenant-A runs cannot be read, snapshotted, locked, or listed by tenant B; a foreign-tenant lock action is never invoked.

## Tenant-bound persistence operations

Tenant-aware callers must use repository operations that include both the run ID and trusted tenant ID in the authoritative database predicate. A preceding ownership read is not an adequate substitute for a tenant predicate on a write.

- Tenant-bound `updateContextVariable` and `updateNodeExecution` overloads are available on `WorkflowRunRepository`.
- The PostgreSQL implementation includes both `run_id` and `tenant_id` in the `UPDATE` predicate.
- Legacy unscoped overloads remain for source compatibility and are deprecated. New application, transport, and executor code must not call them.
- Tenant-bound transition validation resolves the run through `findById(runId, tenantId)` before evaluating its current status. The legacy unscoped validation API remains for compatibility and must not be exposed at a remote tenant boundary.

## Deployment requirements

For production REST and gRPC deployments, configure JWT verification against the intended issuer and signing keys. The `tenant_id` claim must be issued by a trusted identity provider and must be bound to the authenticated principal. A tenant header or gRPC metadata field is not a substitute for this claim.

The source-level and unit-test protections do not replace deployment-level integration tests. Before enabling multi-tenant remote access, test both transports against the deployed authentication configuration and verify that a credential for tenant A cannot read, mutate, or enumerate tenant B's workflow runs or definitions.

### Repository adapter coverage

Tenant-bound partial updates are implemented by the PostgreSQL, optimized PostgreSQL, in-memory, and file-backed repositories. The file-backed adapter resolves the tenant-specific storage path before acquiring its file lock; it does not discover a run through an unscoped lookup and then write through that result. In-memory updates compare the stored run tenant while holding the per-run lock. Both PostgreSQL adapters include `tenant_id` in the same `UPDATE` predicate as `run_id`.

Adapters that do not implement the tenant-bound overloads continue to fail closed through the SPI defaults. Do not add a fallback to the deprecated unscoped methods.
