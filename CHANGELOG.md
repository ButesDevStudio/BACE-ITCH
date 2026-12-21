# Release notes

## 0.2.0-rc.1 · Research preview

**For existing users.** Keep the original ITCH feed. The new reader can open indexed 0.1.x archives. A 0.1.x reader cannot open a newly written AP1 block. The outer container still reports version 1. Check the codec profile with `./bace inspect` before moving an archive between machines.

**What changed since 0.1.x**

- `orders` returns individual new displayed orders in feed order as JSON or original A/F frames. Equal timestamps and duplicate submissions retain their original order.
- `sum-shares --ranges` reads the ranges needed to count submitted shares. The writer places quantity streams near the index where space allows.
- `screen` compares a fixed set of rules using opening-session order flow on three dates. Its results describe submitted shares. They do not establish whether a trading strategy would have earned money.

**How to check an upgrade.** Run `./check.sh` on synthetic data. Then run `./bace verify archive.bace original.itch` against your own source file. A lookup checks only what it reads. Recovery can salvage earlier complete segments, and cannot guarantee recovery of a damaged single segment.

[Command examples](USAGE.md) · [Format and checksums](FORMAT.md) · [Current measurements](evidence/release/results.md)

## Earlier measurements

The [0.1.0 comparison](HISTORICAL.md) used Direct Pcodec on two slices. The [0.1.1 study](BENCHMARKS.md#frozen-011-verification) covered storage, lookups and scans. The [0.2.0 comparison](BENCHMARKS.md#current-comparison) measures individual order retrieval against ticker-sorted Parquet. The older summary-query speedups do not describe the time to retrieve individual orders.
