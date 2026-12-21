# Original BACE vs Direct Pcodec · 0.1.0

These historical tests predate the 0.1.1 restore policy and Parquet comparison. The inputs were development windows.

**Original s5live measurements** · Apple M1 Pro, 16 GiB RAM · [Measured JSON](evidence/s5live-measured.json) · [Cold trials CSV](evidence/s5live-windows.csv) · [Phase timings CSV](evidence/s5live-phases.csv)

| Session | Reader | Archive MB | Decode MB/s (1 / 4) | Raw ingest MB/s (1 / 4) | Cold p50 ms | Cold p99 ms | Wins vs Direct |
|---|---|---:|---:|---:|---:|---:|---:|
| 2019 | Previous BACE | 558.34 | 2,472 / — | 101 / — | 1.305 | 4.401 | 20/24 |
| 2019 | BACE Latest | 558.34 | 2,680 / 9,863 | 143 / 565 | 0.744 | 3.893 | 23/24 |
| 2019 | BACE Edge | 558.34 | 2,680 / 9,863 | 143 / 565 | 0.741 | 3.686 | 24/24 |
| 2019 | Direct Pcodec 0 | 2,686.37 | 5,379 / 18,702 | 168 / — | 2.442 | 3.022 | Reference |
| 2021 | Previous BACE | 973.21 | 2,194 / — | 97 / — | 2.042 | 3.002 | 24/24 |
| 2021 | BACE Latest | 973.21 | 2,388 / 8,846 | 133 / 528 | 1.463 | 2.435 | 24/24 |
| 2021 | BACE Edge | 973.21 | 2,388 / 8,846 | 133 / 528 | 1.511 | 2.715 | 24/24 |
| 2021 | Direct Pcodec 0 | 4,809.94 | 5,104 / 17,683 | 163 / — | 2.673 | 3.563 | Reference |

Latest and Edge are historical names for two read-ahead strategies on **the same bytes**. They share the same ingestion and decode measurements. Today `bace query` chooses the read range automatically using block size and the requested time bounds. There is no mode to pick. A dash marks an unmeasured configuration.

**Current reader check.** In a fresh [paired run](evidence/unified-cold.json) with [all 960 timed lookups](evidence/unified-windows.csv), BACE vs Direct p50 was 0.937 vs 2.441 ms in 2019 and 1.708 vs 2.681 ms in 2021. The 2019 p99 **favored Direct** (3.838 vs 3.466 ms). The 2021 p99 favored BACE (2.032 vs 3.472 ms). A win means a lower median across ten runs for that window. Individual calls can lose. The same 48 windows informed development, so generalization to unseen workloads remains untested.

**Choice of baseline matters.** Direct uses Pcodec 1.1.0 level 0 on typed columns in 16,384-row groups. BACE uses Pcodec internally and groups up to 65,536 events. The level 0 comparison emphasizes fast decoding. Against the smaller level 12 archives with 262,144-row groups, BACE saved **17.7% and 14.6%** in storage. Single-worker ingestion also favored Direct 0. These results cover the tested ITCH workload only.

## Reproduce the two sessions

Supply your own uncompressed Nasdaq TotalView-ITCH 5.0 files with two-byte big-endian message lengths. The [session definitions](benchmarks/sessions.json) pin the source ranges, SHA-256 hashes and 24 queries per date. The harness accepts a whole day or the exact slice, rejects a different hash and reads the reference answers directly from the source. Allow at least 8 GB of temporary disk space beyond the inputs and build files. Run the sessions separately.

```sh
./bace bench /data/07302019.itch run-2019 --session 2019
./bace bench /data/S081321-v50.itch run-2021 --session 2021
```

- **Inputs.** July 30, 2019 covers 80,733,588 events. August 13, 2021 covers 133,187,728. Both span 09:30–11:00 Eastern. No feed, prices or reference answers are distributed. Published evidence omits internal paths and market aggregates. Window IDs index the session definitions.
- **Outputs.** Each run writes local `results.json` and `trials.jsonl` with machine details, timings, byte counts and query answers. Temporary archives are removed. Keep the output private. The current runner measures BACE and Direct 0, with the two previous read-ahead strategies as query controls. The historical Previous BACE binary and instrumented profiles are represented by saved results. `--check` rechecks the arithmetic. A fresh run measures your machine and will give different times.
- **Integrity.** Both archives must reconstruct the source bytes. The four-worker BACE archive must match the serial archive by size and SHA-256. Each lookup must match the independent source pass. Compare BACE's `methods.v1.sha256` with `years[year].sha256` in the measured JSON. Exact archive sizes were 558,338,019 and 973,207,803 bytes for BACE, 2,686,369,898 and 4,809,937,023 for Direct.
- **Rates.** MB means 1,000,000 bytes. Ingestion counts source bytes through parsing, packing, writing and sync, once per configuration. Including startup and verification, BACE reached 462 and 432 MB/s with four workers. Full decode is the median of three primed scans into typed batches at 83 bytes per event. Writing a restored ITCH file is a separate operation.
- **Lookup.** Each query opens the archive and computes a single stock's share-weighted limit price for new A/F orders over one second. Process startup is excluded. This measures displayed orders, distinct from traded VWAP. The p50 and nearest-rank p99 pool 240 reads per session and reader. The runner interleaves readers and windows. Use `--repeats 1` for a functional check only.
- **Cache.** macOS runs use file-local `MS_SYNC | MS_INVALIDATE`, two fresh `mincore` checks for zero resident pages and a positive process disk-read delta. This measures an OS-cold file. The SSD controller's cache is outside the test. Disk bytes include kernel read-ahead. Linux has a warm-only path and was not measured here.
