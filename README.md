# pipe-kit

The estate's concurrent data pipeline kit (ADR-0025): bounded handoffs
over ds-kit's rings, stage contracts, runtime-portable async via raw
wakers. Every handoff is bounded; slow-stage behavior is a documented
contract; allocation budgets come from alloc-kit.

| Crate | Purpose |
|-------|---------|
| `pipe-handoff` | bounded producer/consumer handoff pairs over ds-ring's SpscRing, with the stage-composition contracts |
