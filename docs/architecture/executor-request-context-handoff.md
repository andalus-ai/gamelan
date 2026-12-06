# Executor request-context hand-off

## Purpose

Carry a portable identity value from workflow orchestration to executor client
adapters without introducing CDI, Quarkus, Mutiny, or transport dependencies
into the executor SPI.

## Current flow

```mermaid
sequenceDiagram
    participant O as WorkflowOrchestrator
    participant C as NodeExecutionContext
    participant E as DefaultWorkflowEngine
    participant D as RpcExecutorDispatcher
    participant X as ExecutorClient

    O->>C: attach RequestContextSnapshot
    C->>E: executeNode(node, context)
    E->>D: dispatch(node, context)
    D->>X: execute(node, variables, snapshot)
    X-->>D: CompletionStage<NodeResult>
    D-->>E: CompletionStage<NodeResult>
```

## Contract

- `NodeExecutionContext.requestContextSnapshot()` is an additive optional SPI
  method. Existing implementations return `Optional.empty()` by default.
- `ExecutorClient.execute(node, variables, snapshot)` is an additive overload.
  Its default implementation delegates to the legacy method, preserving source
  compatibility for existing executor clients.
- `RpcExecutorDispatcher` selects the snapshot overload when a snapshot exists.
- The orchestrator creates a workflow-scoped snapshot from persisted run data:
  tenant identity plus the stable correlation ID `workflow-run:<run-id>`.
- The workflow-scoped ID is not the original inbound HTTP request ID. The
  current workflow update event does not persist or carry that original ID.
- User identity is currently absent unless a future trusted event contract
  explicitly carries it.

## Transport adapter responsibilities

An executor client that overrides the snapshot overload may map identity to
transport-specific metadata, for example gRPC metadata or message headers.
Adapters must:
- validate tenant identity at the receiving boundary;
- avoid treating caller-supplied metadata as authorization by itself;
- preserve correlation IDs across retries;
- avoid serializing mutable CDI request-scoped objects;
- retain legacy behavior when no snapshot is supplied.

## Runtime scope

This change exposes identity to executor clients; it does not yet activate CDI
request scope around remote calls or install identity inside remote executor
processes. The Quarkus request-scope decorator remains a runtime concern and
must be wired at the appropriate runtime boundary in a subsequent step.

## Verification

The SPI compatibility test verifies that existing executor clients continue to
work through the new overload without implementing it.
