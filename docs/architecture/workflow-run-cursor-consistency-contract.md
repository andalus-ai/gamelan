# Workflow-run cursor consistency contract

## Scope

The general workflow-run cursor query is a bounded, keyset-based listing API. It is intended for interactive listing and resumable traversal without the increasing scan cost and shifting offsets of offset pagination.

It is **not a multi-request database snapshot**. Each page is a separate repository query and observes the committed data visible to that request. The cursor records an exclusive position in the ordering; it does not pin a transaction, database snapshot, or result-set version.

## Ordering and continuation

Every implementation must apply tenant and caller-selected filters before the cursor predicate and use this total order:

`createdAt DESC, runId DESC`

The continuation predicate is the strict tuple comparison:

`createdAt < cursor.createdAt OR (createdAt = cursor.createdAt AND runId < cursor.runId)`

The run ID is a deterministic tie-breaker, not a chronological value. The tuple comparison is exclusive: the last item from the previous page is not returned again merely because it remains in the result set.

The aggregate's `createdAt` and `runId` are identity/order fields and must remain immutable. Repository adapters must preserve the same ordering and comparison semantics, including timestamp precision, across their storage engines.

## Concurrent changes between pages

Because each page is an independent read, callers must expect the following:

| Change after page N, before page N+1 | Page N+1 behavior |
|---|---|
| A run is inserted whose tuple sorts before or at the cursor position in the declared descending order | It is outside the remaining range and is not returned by later pages |
| A run is inserted whose tuple sorts after the cursor position in the declared descending order | It may be returned if it matches the filters and is visible when the next page is read |
| An unseen run is deleted | It is absent from later pages |
| A previously returned run is deleted | It does not cause a duplicate or rewind |
| A run's status changes so it no longer matches the filter | It is absent if the update is visible before the page query |
| A run's status changes so it now matches the filter | It may appear if its ordering tuple is still after the cursor |
| A run's definition membership changes | The same enter/leave behavior applies to a definition filter |

These are expected keyset-listing semantics, not anomalies. In particular, changes to filter membership can mean that a traversal does not contain exactly the set of rows that matched when the first page was requested.

A run's `createdAt` and ID are immutable through the domain aggregate. Direct out-of-band mutation of persisted ordering fields is unsupported: it can move a row across the cursor boundary and cause omission or repetition.

## Cursor and authorization rules

- Reapply authenticated tenant scope on every page. Tenant identity is deliberately not trusted from the cursor.
- Keep the definition and status filters identical for the entire traversal. The shared cursor codec binds the cursor to those filters and rejects mismatches.
- Treat the cursor as an opaque continuation value. Its current versioned Base64URL representation is not signed and is not an authorization credential.
- A valid cursor does not grant access to a tenant, workflow definition, or run.
- Page size may be selected within the shared query limits; it does not change the ordering position.
- Clients should stop when `hasMore` is false. A `nextCursor` is present only when another page is available.

## When a consistent snapshot is required

Do not use this API for exports, billing reconciliation, audit evidence, or other jobs that require a point-in-time, complete result set unless the caller accepts best-effort listing semantics.

A true cross-page snapshot requires a separate explicit design, such as a database snapshot held across the traversal, a materialized export set, or a server-managed snapshot identifier with defined retention and authorization. Do not imply snapshot isolation by adding timestamps or more fields to the existing cursor alone.

## Verification expectations

Repository implementations should share the same contract tests for:

- strict exclusive continuation across page boundaries;
- deterministic `runId DESC` tie-breaking for equal `createdAt` values;
- tenant and filter isolation on every page;
- no duplicates during an unchanged traversal;
- correct behavior when a row is inserted or deleted between page requests, where the adapter test can control visibility deterministically.

PostgreSQL integration coverage must run against PostgreSQL, not only an in-memory substitute. A green compile or CDI bootstrap does not establish that the SQL predicate, ordering, or timestamp mapping is correct.
