# Andalus integration and capability ownership boundary

- **Status:** Accepted
- **Date:** 2026-12-17
- **Related decision:** [Andalus ADR-0004 — Separate Agent Runtime and Durable Workflow Ownership](https://github.com/andalus-ai/andalus-framework/blob/main/docs/architecture/ADR-0004-agent-workflow-ownership.md)

## Purpose

Gamelan is an independent, general-purpose workflow execution engine. Agentic workloads are its first priority for engineering and production qualification because they exercise long-running execution, dynamic fan-out, parallel coordination, external side effects, human interaction, cancellation and recovery.

This priority does not make Gamelan an agent framework. Andalus is the agentic framework/runtime and owns agent-specific semantics. Gamelan owns workflow semantics and durable orchestration.

## Gamelan owns

- Workflow definition, validation, compilation and execution modes (DAG, FLOW and STATE).
- Typed workflow/node input and output ports, schema references and data bindings.
- Immutable compiled workflow topology and execution plans.
- Workflow run identity, lifecycle arbitration and authoritative workflow state.
- Scheduling, dispatch, executor placement, worker coordination and backpressure.
- Durable workflow history, checkpointing, leases, fencing and recovery.
- Generic retry, timeout, deadline, cancellation and suspension/resumption.
- Generic joins, fan-out/fan-in, nested workflows and bounded dynamic child executions.
- Workflow-level idempotency coordination, failure reconciliation and compensation primitives.
- Generic executor SPI, transport-independent request/result envelopes and workflow observability.

## Gamelan deliberately does not own

- Agent identity, definitions, reasoning loops or agent lifecycle.
- LLM/model/provider abstractions, model routing or inference fallback.
- Agent memory, conversation state, RAG or knowledge retrieval.
- Tool discovery and agent-specific tool invocation semantics.
- MCP, A2A or other agent protocol implementations.
- Agent planning, reflection, evaluation or delegation policies.
- Agent-specific token budgets, safety policies or prompt management.

Those capabilities belong to the agent framework or the relevant integration. Gamelan invokes an agent as an executor through a generic, versioned contract and treats its output as an execution result.

## Agentic-first qualification profile

Agentic workloads are the first-class qualification target for Gamelan's general execution guarantees. The kernel should be tested with:

1. Long-running agent tasks and bounded autonomous loops.
2. Parallel agent fan-out and configurable joins.
3. Dynamic child-work creation with depth, count and resource limits.
4. Human approval, clarification and external signal resumption.
5. Worker loss, process restart, duplicate delivery and late completion.
6. Cancellation propagation and deadline enforcement.
7. Idempotent invocation and reconciliation of external side effects.
8. Tenant isolation, execution identity propagation and auditability.
9. Mixed local and remote executors, including Java and Python workers.
10. Observability across workflow, executor and external operation boundaries.

These are workload tests of generic engine guarantees. They must not introduce agent-specific state machines or model-provider dependencies into the kernel.

## No duplicate execution engines

Before adding a scheduler, run manager, workflow graph, checkpoint store, retry engine, cancellation coordinator or recovery service, contributors must search existing framework, runtime and SDK modules.

- One canonical workflow compiler owns compiled topology.
- One authoritative run manager owns workflow run lifecycle.
- One defined scheduler/dispatch boundary owns task admission and placement.
- Persistence implementations remain adapters behind existing ports.
- Optional plugins extend policy or executor capabilities; they must not independently reinterpret or recompile the canonical workflow definition.
- In-memory and durable implementations must implement the same documented semantics, with durability guarantees stated explicitly.

Andalus agent lifecycle and Gamelan workflow lifecycle are separate scopes. Gamelan may carry an opaque agent invocation reference and propagate identity, deadline, cancellation and trace metadata, but it must not become the source of truth for agent conversation memory or agent-internal reasoning state.

## Integration contract requirements

The Andalus adapter must use generic Gamelan executor contracts and an explicit, versioned invocation envelope. It must propagate trusted identity and tenant context separately from user-supplied workflow data.

The adapter must define:

- Invocation and result schema/version.
- Idempotency key and retry classification.
- Deadline and cancellation behavior.
- Trace/correlation propagation.
- Error categories and retryability.
- Checkpoint/resume capability declarations.
- Compatibility policy for remote workers.

No exactly-once guarantee may be claimed for arbitrary external tool side effects. Use idempotency, fencing, deduplication and compensation where appropriate.

## Non-goals

- Adding an AGENTIC workflow mode.
- Adding Andalus agent classes to Gamelan framework contracts.
- Making Gamelan a mandatory dependency of Andalus.
- Replacing Gamelan with an Andalus-owned durable workflow engine.
- Creating a third shared project without demonstrated independent consumers and clear ownership.

## Completion criteria

- Repository capability inventory maps every overlapping concept to one owner.
- Framework dependency checks prove Gamelan's portable modules do not require Quarkus/CDI/Vert.x hosting APIs.
- Embedded Gamelan works without external infrastructure when configured with in-memory adapters; durable claims are tested with durable adapters.
- Andalus works without Gamelan.
- The Andalus adapter passes cross-project contract tests.
- Failure-injection tests cover duplicate dispatch, worker loss, restart, cancellation races, deadline expiry and recovery.
- Repository AGENTS.md, architecture docs and roadmap agree with this boundary.


## Existing overlap candidates and consolidation register

The initial source-level inventory is maintained in [Andalus Framework's cross-project capability consolidation register](https://github.com/andalus-ai/andalus-framework/blob/main/docs/architecture/CROSS_PROJECT_CAPABILITY_CONSOLIDATION.md). In particular, Gamelan must reconcile structural validation in `WorkflowDefinition.validate()`, runtime `WorkflowValidator`, and the DAG validator plugin, as well as topological ordering in the compiled workflow and DAG scheduler. Keep one canonical compiled topology; optional plugins may add policy checks or scheduling strategy but must not independently redefine mandatory graph correctness.

Andalus also has two general graph APIs and workflow execution interfaces. Their migration is owned by Andalus; Gamelan should not copy or absorb those agent-specific APIs. Durable/general workflow execution belongs to Gamelan through the adapter boundary.
\n\n## Typed graph contract\n\nThe target typed port, edge, validation, compilation, join, dynamic fan-out, and compatibility design is specified in [Typed Graph Contract and Compiler Design](typed-graph-contract.md). This is a proposal, not authorization for a parallel API: implementation must first complete the existing declaration/consumer/serializer/compiler inventory and consolidate on one canonical compiled topology.\n