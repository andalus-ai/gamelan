# Workflow correlation identity in executor tasks

## Source of truth

The workflow orchestrator creates each `NodeExecutionTask` from a persisted
`WorkflowRun`. The original HTTP request scope may already be gone by that
point, so the orchestrator must not read a request-scoped bean while dispatching.

The run input variables may contain the reserved `RunMetadata.CORRELATION_ID`
value attached at run creation. When present, this value is copied into
`NodeExecutionTask.REQUEST_ID_KEY`. When absent, the orchestrator uses the
stable value `workflow-run:<run-id>` as a workflow-scoped correlation ID.

## Identity and trust

This field is correlation metadata, not proof of authentication. The workflow
correlation ID is deliberately distinct from a transient inbound HTTP request
ID unless the caller supplied the same value as the run correlation ID.

The orchestrator does not synthesize a user ID. A trusted authenticated
principal is not currently persisted in `WorkflowRun`; populating
`NodeExecutionTask.USER_ID_KEY` from workflow input would allow a workflow
caller to spoof identity. User identity propagation therefore remains absent
until an authenticated actor field is introduced at the API boundary and
persisted under a server-controlled reserved key.

## gRPC mapping

The gRPC mapper serializes `REQUEST_ID_KEY` into the optional
`ExecutionTask.request_id` field. The worker restores it into its task context.
The same mapper supports `USER_ID_KEY` when a trusted runtime supplies one.

This keeps identity propagation durable across asynchronous workflow wake-ups
without depending on the lifetime of a CDI request scope.
