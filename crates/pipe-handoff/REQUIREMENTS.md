# REQUIREMENTS.md — pipe-handoff

Proof tiers for the bounded producer/consumer handoff pairs. The
contract — the ring slot protocol is inherited from ds-ring, and the
handoff surface itself is exact (accept/evict/refuse semantics per
policy, FIFO drain, capacity accounting, no panics, no allocation
after construction) — is claimed at three tiers; this file lists the
evidence per tier (A3 acceptance).

**Scope boundary:** the handoff wraps ds-ring's `SpscRing`; the
ring's atomic slot protocol is verified in ds-ring's own
`src/verify.rs`, and its behavior under true concurrency stays loom's
claim in ds-kit. What kani covers here is the **single-threaded,
pure subset** on an owned instance: construction, sequential
offer/pop transitions, per-policy full-ring behavior, and
differential parity with the forever-oracle.

## Property tier (property tests, `tests/handoff.rs`)

Sampled over random inputs in CI (`rust-kit` quality job):
drop-oldest vs the `OracleHandoff` differential, yield-backpressure
losslessness, type-level producer/consumer separation, two-stage
composition, the `on_evict` hook via a counting policy, and oracle
edge shapes.

## Model-checking tier (kani, `src/verify.rs`)

Exhaustive over symbolic values on an owned CAP = 4 handoff — the
properties property tests can only sample. Scope: single-threaded,
owned instances only; unwind bounds 8–12 per harness. Verified with
cargo-kani 0.67.0 (bundled nightly 2025-11-21) on 2026-12-04; rerun
via `cargo kani -Z unstable-options --ignore-global-asm` from the
crate directory.

Toolchain notes (same shape as ds-kit): the dev-dep tree must hold
`generator <= 0.8.11` (iai-callgrind pulls 0.8.12, which requires
rustc 1.95; pinned with `cargo update generator@0.8.12 --precise
0.8.11`), and `--ignore-global-asm` is required because `generator`
ships global ASM — neither touches the verified code. HP4 runs a
concrete interleave with symbolic values, unwind 12: a per-step
symbolic offer/pop choice stalls the solver (12 GB SSA on the
memory-pressured workstation), so arbitrary op interleavings are
left to the `drop_oldest_matches_oracle` property test, which
samples them at scale.

| ID | Property | Harness | Result |
|---|---|---|---|
| HP1 | Construction + round trip: a fresh owned handoff is empty (`len` 0, `try_pop` None); one offer is accepted and one pop returns exactly the symbolic value; `len`/`is_empty` agree on both halves | `handoff_construction_and_round_trip` | VERIFIED (symbolic value) |
| HP2 | Backpressure: `YieldBackpressure` accepts CAP offers; the CAP+1 offer hands the unchanged value back and changes no accounting; drain is FIFO to empty | `handoff_full_backpressure_and_fifo_drain` | VERIFIED (CAP = 4, symbolic values) |
| HP3 | Drop-oldest exactness: on a full handoff the newest offer is still accepted, the evicted oldest never surfaces on drain, occupancy stays at CAP, the rest drains FIFO ending on the new value | `handoff_drop_oldest_newest_wins_exact` | VERIFIED (CAP = 4) |
| HP4 | Oracle differential across the eviction boundary: a fixed interleave with symbolic values keeps occupancy parity after every stage, pop parity value-for-value (the evicted oldest never surfaces, matching the oracle's report), FIFO order, and a matching empty end state | `handoff_matches_oracle_over_symbolic_sequence` | VERIFIED (symbolic values, concrete interleave) |

## Lean tier

Not claimed. The verified subset is finite-state bookkeeping (ring
inherited from ds-ring, one policy branch, value moves) that kani
exhausts at CAP = 4; the property that actually matters across
stages — composition of bounded handoffs under concurrent
producer/consumer interleavings — is a linearizability-shaped claim
that loom (ds-ring) and the property tests cover more convincingly
than a Lean restatement of `try_push`/`try_pop` definitions. Claim a
Lean tier only if a cross-crate theorem about stage-graph capacity
composition (e.g. pipeline backpressure bounds) needs it.

## Measurement tier

| Crate | Tier | Why | MS items N/A |
|---|---|---|---|
| pipe-handoff | T2 | Handoff contract layer over the T3 ring; slow-side policy | MS-6 (no service or deployment to attach percentile budgets to), MS-7 (not distributed as a binary), MS-12 (no telemetry or sampling estimators) |

All items not listed N/A apply at the T2 column of the measurement
standard (MS-1 is this declaration; gating where the column marks G,
advisory where it marks A).
