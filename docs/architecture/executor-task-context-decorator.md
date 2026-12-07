# Executor task context decorator

## Purpose

Executor work runs on a worker thread and may outlive the transport callback that delivered it. Request identity therefore must travel in the immutable task envelope and be installed by the hosting runtime at the executor invocation boundary.

The portable executor SDK now exposes `ExecutorTaskContextDecorator`. It is an optional adapter contract, not a request-context implementation. The SDK does not activate CDI scopes or depend on Quarkus request context.

## Identity snapshot

`BaseExecutorRuntime` builds a `RequestContextSnapshot` from the task envelope:

| Task context key | Snapshot field | Rule |
| --- | --- | --- |
| `NodeExecutionTask.REQUEST_ID_KEY` | request ID | Use the supplied nonblank value; otherwise use `workflow-run:<runId>` |
| `NodeExecutionTask.TENANT_ID_KEY` | tenant ID | Preserve only a nonblank value |
| `NodeExecutionTask.USER_ID_KEY` | user ID | Preserve only a nonblank value |

The user ID must originate from a trusted authentication boundary. Executor workers must not infer it from workflow variables or caller-controlled task input. Missing user identity remains absent.

## Execution boundary

When exactly one decorator bean is available, `BaseExecutorRuntime` invokes the executor through:

```java
decorator.withContext(snapshot, () -> executor.execute(task))
```

For `AbstractWorkflowExecutor`, the lifecycle-aware execution method is used. With no decorator bean, execution follows the existing path. Multiple decorator beans are rejected as ambiguous rather than silently composing request scopes.

The decorator contract requires the identity to remain installed until the returned Mutiny `Uni` terminates, including failure and cancellation. A Quarkus adapter should use the existing `QuarkusRequestContextTaskDecorator` to activate or reuse the request scope, restore the previous identity for nested work, and terminate only scopes it created.

## Trust and transport boundaries

- The gRPC task envelope carries request and user identifiers; the task mapper restores them into the task context.
- Tenant identity remains part of the task context and execution token validation.
- The engine persists authenticated actor identity only when the trusted ingress populated `RequestContext.userId`.
- The portable SDK does not authenticate these fields. Transport authentication and authorization remain the responsibility of the engine/worker deployment.
- A missing identity is not an error for system or anonymous tasks.

## Scope of this increment

This increment adds the portable decorator contract, task snapshot construction, and the executor-runtime hook with tests. It does not yet provide or auto-install a Quarkus implementation in every worker distribution. The next integration step is to package the Quarkus adapter with worker deployments and verify end-to-end propagation over local and gRPC transports.
