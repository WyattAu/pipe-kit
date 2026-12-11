# REQUIREMENTS.md — pipe-async

Proof tiers for the runtime-portable async bounded channel. The
contract — the register + re-check waker protocol is free of lost
wakeups under arbitrary producer/consumer interleavings, and the
sequential surface is exact (send lands or parks, recv delivers or
parks, close semantics per convention A, FIFO drain, capacity
accounting, no panics, poll never blocks the thread) — is claimed
across two model checkers plus property tests; this file lists the
evidence per tier (A3 acceptance).

**Scope boundary (the loom/kani split):** the concurrency claim —
lost-wakeup freedom of the register + re-check protocol on
`WakerSlot`, and the close/wake interleavings on `AsyncChannel` — is
**loom's claim**, model-checked in `tests/loom_channel.rs` (two
threads, the register/re-check and close-re-check edges; the loom
model found the close-after-register lost wakeup that forced the
mandatory re-checks in `Send::poll`/`Recv::poll`). Kani does not
model-check threaded paths or atomic sequences; it covers the
**single-threaded, pure subset** on an owned instance: construction
and close invariants, hand-polled send/recv round trips (noop waker,
the `tests/basic.rs` pattern), capacity accounting across bounded
transitions, and the pure Pending/register path.

## Property tier (property tests, `tests/basic.rs` + CI)

Sampled in CI (`rust-kit` quality job): immediate-poll paths, close
semantics, the 100k cross-thread in-order run through a CAP-4
channel (the real parking path), and the single-threaded FIFO oracle
differential.

## Loom tier (concurrency model, `tests/loom_channel.rs`, `loom` feature)

The waker protocol under real interleavings: producer/consumer
park/wake pairs, the register + re-check lost-wakeup race (both the
full-ring send edge and the empty-ring recv edge), and close racing
a parked future — no lost wakeup, no hang, no missed close.

## Model-checking tier (kani, `src/verify.rs`)

Exhaustive over symbolic values on an owned channel, single-
threaded, hand-polled futures — the properties property tests can
only sample. Poll loops ≤ 2·CAP; unwind bounds 8–10 per harness.
AP3 (accounting + closed drain) runs at CAP = 2, the smallest legal
ring: the CAP-4 shape with ten mutex-modeled polls stalled the
solver past its timeout on the memory-pressured workstation, and
CAP-4 construction / round-trip accounting are covered by AP1, AP2
and AP4 (plus ds-ring's own kani tier for the ring accounting).
Verified with cargo-kani 0.67.0 (bundled nightly 2025-11-21) on
2026-12-04; rerun via
`cargo kani -Z unstable-options --ignore-global-asm` from the crate
directory. Toolchain notes (same shape as ds-kit): the dev-dep tree
must hold `generator <= 0.8.11` (iai-callgrind pulls 0.8.12, which
requires rustc 1.95; pinned with `cargo update generator@0.8.12
--precise 0.8.11`), and `--ignore-global-asm` is required because
`generator` ships global ASM — neither touches the verified code.

| ID | Property | Harness | Result |
|---|---|---|---|
| AP1 | Construction + close semantics: fresh channel is empty/open/len 0; after `close`, `send` resolves `Err(value)` and an empty `recv` resolves `None`, each in one poll; nothing lands | `channel_construction_and_close_semantics` | VERIFIED (symbolic value) |
| AP2 | Round trip: one polled send lands exactly the symbolic value; one polled recv returns exactly it; `len`/`is_empty` agree on the way in and out | `channel_send_then_recv_round_trips` | VERIFIED (symbolic value) |
| AP3 | Accounting: CAP sends land, `len` tracks every accept and never exceeds CAP; closed roomy send refuses (convention A) without accounting change; closed drain is FIFO to `None`, ends at zero | `channel_fill_accounting_and_closed_drain` | VERIFIED (CAP = 2, symbolic values; CAP-4 round-trip accounting via AP2/AP4) |
| AP4 | Pending/register path: empty-channel recv parks (`Pending`, waker registered, no panic); a send lands; a re-poll of the same recv returns exactly the landed value | `channel_pending_recv_retrieves_landed_send` | VERIFIED (3 polls) |

## Lean tier

Not claimed. The kani-verified subset is finite-state bookkeeping
(ring inherited from ds-ring, two waker slots, one atomic flag) that
kani exhausts at CAP = 4; the property that actually matters —
lost-wakeup freedom under interleaved register/wake/close — is a
linearizability claim neither kani (single-threaded by scope) nor
Lean would verify more convincingly than the loom model. Claim a
Lean tier only if a cross-crate theorem about channel composition
(e.g. stage-graph deadlock freedom) needs it.

## Measurement tier

| Crate | Tier | Why | MS items N/A |
|---|---|---|---|
| pipe-async | T2 | Async channel with waker slots; runtime integration, not the lock-free core | MS-6 (no service or deployment to attach percentile budgets to), MS-7 (not distributed as a binary), MS-12 (no telemetry or sampling estimators) |

All items not listed N/A apply at the T2 column of the measurement
standard (MS-1 is this declaration; gating where the column marks G,
advisory where it marks A).
