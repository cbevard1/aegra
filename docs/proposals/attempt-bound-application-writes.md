# Draft GitHub issue: Attempt-bound application writes

**Suggested title:** Provide a public attempt-bound transaction API for application writes

**Target repository:** `cbevard1/aegra`

This is a copy-ready issue draft, not an implementation. It follows the stale-worker fencing work in [#6](https://github.com/cbevard1/aegra/issues/6) and merged [#11](https://github.com/cbevard1/aegra/pull/11). Issue #6 explicitly leaves a public ownership-check helper and external side effects out of scope. This proposal is narrower: a supported transaction boundary for application-owned database writes.

## Issue body

### Problem

Aegra now fences its own run state, checkpoints, and stream events to the current worker attempt. Applications may also need to commit durable application data while a graph is still executing—for example, publishing a result before the run reaches a terminal state.

A check that the attempt is current before opening an application transaction has a time-of-check/time-of-use race: the worker can lose its claim before the transaction commits. Checking run status after commit is too late, and waiting until the run settles changes the timing contract for applications that publish during execution. Reaching into Aegra's private worker or database internals would couple applications to implementation details.

### Requested behavior

Provide a public, supported contract that lets application code bind an application-owned database transaction to the Aegra attempt executing the graph. The ownership check must be coordinated with the transaction's commit boundary so that a superseded attempt cannot commit an application write after its authority has been revoked.

A still-authorized attempt must be able to commit while its run is in progress, before the run settles. The contract must follow Aegra's existing claim semantics: lease expiry makes a run eligible for recovery; authority ends when the ownership transition that revokes or replaces the claim wins. A wall-clock expiry by itself must not silently redefine which side wins that database race.

Document exactly which database and transaction arrangements are supported. If the application transaction cannot share an atomic boundary with Aegra's claim database, state the guarantee and limitations clearly rather than presenting a separate preflight check as atomic.

### Acceptance criteria

- [ ] Expose a documented public API for binding an application transaction to the current worker attempt. Callers do not depend on private ORM models, claim-table details, or executor internals.
- [ ] A current attempt can commit a valid application write while the run is still in progress; run settlement is not a prerequisite.
- [ ] With two workers and real PostgreSQL, pause attempt A, let attempt B take over and commit a distinguishable application result, then resume A and try its write. A's transaction is rejected or rolled back, with no partial application-side effects; B's result remains authoritative.
- [ ] Exercise both transaction/ownership race orderings. If the application transaction obtains the ownership guard first, document which operation wins and ensure its lock cannot prevent recovery indefinitely. If revocation/takeover wins first, the stale transaction cannot commit.
- [ ] Cover cancellation, lease expiry/renewal, and takeover races using the existing Aegra claim rules. A stale attempt cannot commit after the corresponding ownership-revocation transition wins.
- [ ] Application transaction errors roll back application changes and release the ownership guard. Retries remain possible; this feature does not claim exactly-once execution of graph steps or arbitrary external effects.
- [ ] Add behavior-level tests and documentation for the public contract, including its supported database boundary and failure behavior.

### Out of scope

- Changing runtime schema-creation privileges or startup DDL behavior.
- Exactly-once execution, fencing arbitrary tool calls or non-transactional side effects, or adding a distributed transaction across arbitrary databases and services.
- Changes to the existing run, checkpoint, or stream fencing behavior delivered by #11.

### Motivation

Applications that publish durable results before a run settles need a supported way to ensure the publishing transaction still belongs to the current attempt. This should be usable by any Aegra application, without coupling Aegra to a particular downstream product.
