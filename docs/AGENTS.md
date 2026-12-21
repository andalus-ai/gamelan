# Documentation contribution guide

This file applies to documentation under `docs/`. Repository-wide engineering and coding-agent rules are in the root [AGENTS.md](../AGENTS.md).

## Documentation authority

Keep these documents aligned:

- `README.md`: public project identity, quick orientation, module map and entry points.
- `docs/goal_architecture.md`: current architecture and responsibility boundaries.
- `docs/architecture/*.md`: specific contracts, decisions, audits and implementation evidence.
- `docs/ROADMAP.md`: ordered work, status, evidence and acceptance criteria.
- `docs/next-step.md`: short navigation pointer to the roadmap, not a competing plan.

When documents disagree, inspect current source/build configuration and tests. Correct the stale document; do not copy its claim into another document.

## Evidence and status labels

Distinguish clearly between:

- **Implemented:** source exists. This alone does not prove it works end to end.
- **Tested:** name the test suite or command and the behavior it proves.
- **Verified:** provide the concrete build, dependency graph, integration test or runtime evidence.
- **Target/proposed:** desired architecture not yet established by implementation.
- **Open:** known missing work or a decision that remains unresolved.

Never describe a target architecture as implemented. Never claim a test, build, deployment, recovery guarantee or security control passed unless evidence is available.

## Architecture documentation rules

- Keep Gamelan independent of Andalus and Wayang.
- Describe the ownership split: Gamelan owns workflow semantics and durable orchestration; Andalus owns agent intelligence/lifecycle; Wayang owns authoring and composition.
- Keep DAG, FLOW and STATE as workflow modes; agentic is a qualification workload, not another mode.
- Preserve one canonical compiler/compiled topology and one authoritative run lifecycle.
- Distinguish embedded, standalone and distributed hosting. State explicitly when embedded/plain-JVM execution is still a target or partially implemented.
- Separate portable contracts from Quarkus/CDI/Vert.x hosting, persistence and transport adapters.
- Record actual dependency evidence by module and build system. Maven and Gradle declarations may differ; do not infer one from the other.
- Describe delivery as at-least-once unless a narrowly scoped protocol and test establish a stronger guarantee. Never claim exactly-once arbitrary external side effects.
- Keep authentication, tenant isolation, role/scope authorization, executor ownership, queue fencing and workflow execution-token validation distinct.

## Change workflow

1. Read the current implementation, module catalogs, relevant tests and existing architecture records.
2. Identify the document's authority and any overlapping documents that must be reconciled.
3. Update the smallest authoritative set; replace obsolete proposals with clear supersession notes rather than leaving conflicting instructions active.
4. Link implementation details to focused contract documents instead of duplicating long specifications.
5. Include dates only for time-bound snapshots and refresh them when evidence changes.
6. Keep examples compile-oriented and verify API names/configuration keys against current source.
7. Review links, headings, Mermaid diagrams and commands before submitting.

Documentation changes should explain what exists, what is a target, what remains open and how a reader can verify each claim.
