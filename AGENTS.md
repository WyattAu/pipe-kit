# AGENTS.md

The estate's concurrent data pipeline kit (ADR-0025): bounded handoffs,
stage contracts, runtime-portable async.

## The contract
- **Every handoff is bounded.** Unbounded queues are prohibited in
  pipe-kit APIs; slow-stage behavior is a documented contract per
  primitive (yield, drop-oldest, or block), never silent growth.
- **Handoffs compose ds-kit**: pipe-kit never re-implements a lock-free
  queue; every channel is ds-ring or a documented wrapper over it.
- **Async is runtime-portable**: raw waker plumbing (core::task), no
  executor dependency, no spawning. Loom models everything that
  touches wakers.
- **Budgets via alloc-kit**: pipelines declare allocation budgets in
  *.budget form; a pipeline that allocates per message fails its own
  budget test.
- L1: dependencies limited to L0 leaves (ds-kit, alloc-kit, algo-kit).
  Tier-A lints, no unsafe (borrow ds-ring's sanctioned patterns via
  its API, never raw slots here).
- Every crate ships src/oracle.rs, proptest differential tests, and an
  iai bench (ADR-0022).
