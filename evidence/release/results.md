# BACE 0.2.0 development measurements

Three Nasdaq ITCH inputs used during development on a shared 16 GB Apple M1 Pro. A and C are 90-minute slices. B is a full day. These are historical measurements on one machine. The release packaging did not include a new run or an independent holdout.

## Storage and fidelity

| Input | Messages | Source bytes | BACE bytes | Sorted Parquet bytes |
| --- | ---: | ---: | ---: | ---: |
| A · slice | 80,733,588 | 2,473,980,871 | 558,338,019 | 799,059,996 |
| B · day | 423,285,709 | 12,952,050,754 | 2,976,907,728 | 4,193,086,132 |
| C · slice | 133,187,728 | 4,127,602,050 | 973,207,803 | 1,371,975,470 |
| Total | 637,207,025 | 19,553,633,675 | 4,508,453,550 | 6,364,121,598 |

BACE used 29.16% less storage across the three files combined. Full reconstructions matched every source byte. The sorted files matched previously verified archives and include an ordinal for restoring feed order.

Parquet and Arrow 56.2.1 used Zstd level 3, 262,144 rows per group, a 4,096-row page limit and 1,024-row write batches. Symbol, locate and message type used dictionaries. Timestamps, tracking and ordinal used delta binary packing. Other columns used byte-stream split.

## Individual orders

Each call opened a fresh reader and materialized the matching A/F submissions in feed order. Timers excluded process launch, printing and output writes. The Rust Parquet reader selected pages and restored feed order. BACE could use up to four workers on wide requests. Prior BACE used the same archive with the earlier reader.

| Cache | Window | Calls per reader | Prior BACE ms | BACE ms | Sorted Parquet ms | BACE faster windows |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| cold | 1 s | 240 | 3.075 | 3.099 | 14.325 | 60/60 |
| cold | Busy open · 1 s | 128 | 4.518 | 4.064 | 14.581 | 32/32 |
| cold | 1 min | 40 | 40.507 | 19.638 | 17.575 | 4/10 |
| cold | 5 min | 40 | 115.784 | 52.887 | 18.843 | 0/10 |
| cold | Empty | 16 | 2.592 | 2.891 | 10.608 | 4/4 |
| warm | 1 s | 240 | 1.988 | 1.918 | 11.708 | 60/60 |
| warm | Busy open · 1 s | 128 | 3.324 | 3.435 | 10.531 | 31/32 |
| warm | 1 min | 40 | 39.629 | 17.868 | 15.481 | 4/10 |
| warm | 5 min | 40 | 110.200 | 45.286 | 13.826 | 0/10 |
| warm | Empty | 16 | 1.547 | 1.114 | 9.749 | 4/4 |

Times are medians of individual calls pooled by shape. The last column compares each window’s four-call median against sorted Parquet. The standard one-second group excludes busy-open and empty probes. Warm results still include opening the reader. A separate earlier experiment with readers held open favored sorted Parquet. Reuse was outside this run.

### Cold tails and resource costs

| Window | Reader | p99 ms | Max ms | Median disk B | Peak RSS MiB |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 s | Prior BACE | 11.962 | 16.433 | 819,200 | 11.19 |
| 1 s | BACE | 17.471 | 21.673 | 819,200 | 11.94 |
| 1 s | Sorted Parquet | 51.817 | 55.771 | 1,409,024 | 67.12 |
| 5 min | Prior BACE | — | 176.247 | 83,640,320 | 13.12 |
| 5 min | BACE | — | 144.514 | 64,847,872 | 24.22 |
| 5 min | Sorted Parquet | — | 44.048 | 1,990,656 | 69.47 |

The newer reader used more memory on five-minute lookups and had a higher one-second p99 than the prior reader. The p99 uses nearest rank and is omitted below 100 calls. RSS includes initial process memory. Disk counters come from the process. They cannot establish physical SSD traffic.

## Three-session screen

One trial aggregates the first 90 regular minutes for four stocks across three dates and evaluates a 16-rule submission screen. All trial outputs matched an independent raw-stream reference for 1,080 stock-minutes and agreed on scores. This measures research workflow time. It provides no evidence about trading returns.

| Pass | Reader | Runs per state | Cold median ms | Warm median ms |
| --- | --- | ---: | ---: | ---: |
| 1 | Prior BACE + Python | 2 | 6,422.354 | 6,029.083 |
| 1 | BACE Rust | 4 | 591.923 | 423.521 |
| 1 | DuckDB · inferred IN | 4 | 687.421 | 682.528 |
| 2 | BACE Rust | 4 | 574.721 | 422.736 |
| 2 | DuckDB · UBIGINT IN | 4 | 147.059 | 140.169 |
| 2 | DuckDB · four equalities | 4 | 412.220 | 399.277 |

Rust timing includes starting the command and loading its JSON. DuckDB 2.0.1 used an open connection, projected SQL and a Python scorer. Both had four workers. The first pass inferred a wider integer type in SQL. Pass two matched the stored symbol type explicitly. The [README](../../README.md) uses the typed IN comparison from that pass. The second SQL variant used four equality queries combined with `UNION ALL`. See [screen benchmark](../../benchmarks/flow_bench.py).

## Cache controls and audit

Before timing, `mincore` checked every input after file-local `msync(MS_SYNC | MS_INVALIDATE)` for cold runs or page loading for warm runs. Cold required zero resident pages and warm required every 16 KiB page. Process and device caches remained uncontrolled. Trials rotated readers. File-cache contention required alternating file batches for the last 193 warm full-day lookups. All completed calls were retained.

[Sessions](sessions.csv) · [Lookup trials](lookups.csv) · [Screen trials](screens.csv) · [Table generator](../../benchmarks/release_results.py)

Run `python3 -B benchmarks/release_results.py --check` at the repository root. The check verifies CSV fingerprints, trial coverage, recorded match flags, page counts and both reports. The CSVs retain anonymized timing and verification observations. Independently checking source fidelity or rerunning the workload requires the original data, which is excluded.
