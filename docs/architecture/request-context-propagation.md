# Request context propagation

## Contract

```text
Request boundary
  -> RequestContext.snapshot()
  -> explicit task decoration
  -> activate isolated CDI request scope
  -> restore snapshot into that scope's RequestContext
  -> execute one task
  -> restore prior nested identity OR terminate owned scope
```

The framework-level `RequestContextSnapshot` is an immutable hand-off value. It contains request ID, optional tenant ID, and optional user ID. It does not carry a mutable CDI bean, thread-local, or runtime context.

## Quarkus adapter

`QuarkusRequestContextTaskDecorator` lives in `runtime/gamelan-engine` and provides wrappers for `Runnable`, `Callable<T>`, and `Supplier<T>`, plus `withContext(snapshot, pipeline)` for Mutiny `Uni` pipelines. The runtime module includes `quarkus-smallrye-context-propagation`, which enables Arc/CDI context propagation through Mutiny operator callbacks.

For each decorated task it:

1. Checks whether the current thread already has an active Arc request context.
2. If no request context is active, activates one and records the activation state.
3. Resolves the request-scoped `RequestContext` only after activation.
4. Captures the previous snapshot when running inside an already-active context.
5. Restores the supplied snapshot, executes the task, then restores the previous snapshot or terminates the context it created.

This supports nested scopes, worker-thread reuse, and concurrent tasks without sharing one mutable `RequestContext` instance across threads.

## Usage

```java
RequestContextSnapshot snapshot = requestContext.snapshot();

executor.submit(requestContextTaskDecorator.wrap(snapshot, () -> {
    // RequestContext lookups here resolve against this task's isolated scope.
    return service.process();
}));
```

Capture the snapshot while the originating request context is active. Decorate each executor callback that needs request identity. For Mutiny, use `withContext(snapshot, () -> pipeline)` so the request scope is activated for subscription and retained until the pipeline terminates. If a callback schedules work outside the propagated Mutiny pipeline, capture or explicitly pass the immutable snapshot and decorate that task separately.

## Mutiny boundary

The decorator does **not** claim to propagate CDI request context automatically through every operator in an arbitrary Mutiny pipeline. It scopes one task invocation. A future Mutiny-specific adapter must integrate with Quarkus/SmallRye context propagation and must prove cancellation, terminal-signal, and thread-hop behavior before being offered as transparent pipeline propagation.

The previous `ReactiveContextPropagator` implementation in engine-core was removed because it mutated a request-scoped bean inside a deferred worker callback, did not restore previous values, and did not clean up request context. Do not reintroduce that pattern.

## Lifecycle and failure semantics

- Task success: restore nested identity or terminate the scope created for the task.
- Task exception: perform the same cleanup in `finally` before propagating the exception.
- Task cancellation before execution: no scope has been activated because the wrapper has not run.
- Mutiny pipeline success/failure/cancellation: the scope remains active for propagated callbacks and is terminated by the pipeline termination hook.
- Task interruption while executing: cleanup runs when the task exits through interruption/exception.
- Nested decoration: restore the outer snapshot after the inner task returns.
- Concurrent tenants: each worker invocation receives its own request scope and snapshot.

This adapter is for in-process task execution only. It does not serialize identity across process boundaries; remote protocols must carry tenant/request identity explicitly and validate it at the receiving boundary.
