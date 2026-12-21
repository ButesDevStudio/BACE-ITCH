# Benchmark guide

[Measured results](evidence/release/results.md) · [Archive sizes](evidence/release/sessions.csv) · [Order trials](evidence/release/lookups.csv) · [Research trials](evidence/release/screens.csv)

## Current comparison

The release pairs a Rust ITCH reader with the measurements from its 0.2.0 development build. Packaging changes the version label. All reported timings predate packaging. The [release audit](benchmarks/release_results.py) recomputes the README table and detailed report from the anonymized observations. Run `./bace bench --check` with Python 3.11+.

The standard one-second result covers **60 of 116** windows. The rest include 32 busy opening seconds, 10 one-minute and 10 five-minute windows, and four empty controls. The five-minute reader checks whole overlapping compressed blocks. It can skip decoding other prices but still transfers substantial unrelated data. On that workload the sorted Parquet reader had both lower median disk counters and lower latency.

| Component | Measured configuration |
| --- | --- |
| Host | Apple M1 Pro, 16 GB unified memory, macOS 27.2.1, shared laptop |
| Input | Nasdaq ITCH 5.0, A and C from 09:30 to 11:00 ET on July 30, 2019 and August 13, 2021, B from January 30, 2020 in full |
| BACE | Checked AP1 placement, Pcodec 1.1.0, up to four workers for large selections |
| Sorted Parquet | Arrow and Parquet 56.2.1, Zstd 3, symbol then exchange timestamp then original row number. A 32-bit ordinal preserves feed order |
| Writer | 262,144 rows per group, page statistics, 4,096 rows per page maximum, 1,024-row write batches |
| Encodings | Dictionary on symbol, locate and message kind. Delta binary packing on timestamp, tracking and ordinal. Byte-stream split on the rest |
| Reader | Rust Parquet, row-group and page bounds, projected fields, ticker filtering and feed-order restoration. Fresh reader per trial |
| Output | All matching A/F messages with length prefixes in original order, start inclusive, end exclusive. Checked against the raw feed outside the timer |

Four interleaved rounds per window, reader and cache state include a prior BACE reader for regression checks. The trials shuffled window and repeat pairs with seed 975831 and rotated reader order. File pages were evicted or populated and residency checked with `mincore`. This does not control SSD firmware, allocator or processor cache state. Durations cover open through materialization in memory. Printing, process launch and writing a restored stream are excluded from lookup times. Throughput from `bace bench ARCHIVE` measures logical reconstruction to a discard sink.

The exact sorted [writer](evidence/comparator/sorted_writer.rs) and [reader](evidence/comparator/session_pq.rs) modules are reference source from the comparison build. They are outside the compiled release. The package lets readers audit the saved numbers and run synthetic correctness tests. Recreating that full sorted comparison would also require the private benchmark driver and licensed inputs. The older runnable order benchmark below uses chronological Parquet. Its 5.23 GB full-day figure cannot be substituted for the 4.19 GB sorted file.

## Three-date order-flow screen

Run this on macOS with Python 3.11 or later and DuckDB available locally. Use the release binary, three indexed archives and the corresponding ticker-sorted Parquet files with the ITCH schema from the record benchmark. Provide them in the same date order. The output directory must be new.

```sh
python3 benchmarks/flow_bench.py --bace benchmarks/target/release/bace \
  --archives oldest.bace middle.bace latest.bace \
  --parquet oldest.parquet middle.parquet latest.parquet \
  --output ../bench-out-flow
```

One complete experiment prepares 1,080 stock-minute totals, trains 16 rules, checks four on the middle date and scores the selection and a simple comparison on the last date. The tool rejects mismatched totals or scores. It compares fresh Rust commands, including JSON delivery, with an open DuckDB connection running projected SQL and the Python scorer. Both use up to four workers. The two SQL plans use explicit UBIGINT ticker parameters, either one IN filter or four equality filters. Use `--inferred` for the earlier comparison with implicit integer types. Those can cause DuckDB to cast the ticker column to HUGEINT and change pruning. Supply `--previous PATH` for the original separate ticker reads and Python aggregation.

Each plan gets four rounds per cache condition. The optional previous path gets two. File pages are evicted or warmed and checked with mincore across all three files before timing. This leaves process, database and device caches uncontrolled. Warm-up, file preparation and archive creation are excluded. Rates divide 3,600 by median wall seconds. They estimate repeated complete runs on the same data. They cannot measure how many distinct ideas will work. Inspect `runs.jsonl`, `method.json`, `answer.json` and `summary.json` locally.

## Earlier experiments

[Summary of earlier builds](STUDIES.md) · [Direct Pcodec study](HISTORICAL.md)

The rest of this page records the older protocols, including 0.1.1. These numbers use different tasks or layouts. Their settings and commands apply to the builds described in each study.

## Individual order records

[Results and raw observations](evidence/orders/results.md) · [Harness](benchmarks/order_bench.py) · [BACE reader](benchmarks/src/order_blocks.rs) · [Parquet reader](benchmarks/src/order_parquet.rs)

This comparison retrieves complete length-prefixed A/F messages in source order. Older lookup tables on this page measure a three-integer summary. The operations have different costs.

**Inputs.** The July 30, 2019 and August 13, 2021 development samples each cover 09:30–11:00 ET. Both use the same archives as the AP1 revision below. Each includes the 24 fixed windows, the first 16 AAPL seconds, one and five minutes each for AAPL, MSFT and AMD, and two deliberate misses. The January 30, 2020 test used a newly converted full-day archive. It samples four stocks at the open, noon and 15:59:59, plus one and five minutes starting at 15:55. Earlier BACE experiments used this feed. No session constitutes independent replication.

**Protocol.** One worker on a 16 GiB Apple M1 Pro, macOS 27.2.1. Each call opens the archive, reads metadata, selects orders, writes the original binary frames to a fresh vector in RAM and closes the file. Timings exclude process startup, printing, JSON formatting, source comparison and cache preparation. Readers alternate first position three times each across six repetitions per window and cache state, with the paired jobs shuffled using seed 24579. The preflight driver uses file-local invalidation and verifies zero resident pages on a fresh mapping before cold calls. Warm calls require all pages resident. This does not clear the SSD controller cache.

BACE AP1 verifies the index and decodes selected fields from CRC-checked blocks. The chronological Parquet 262K baseline uses the [pinned writer](#baseline-configuration). It prunes row groups and timestamp pages, pushes symbol equality into the Arrow reader, projects the other nine fields and checks type and time. Both readers honor exact integer precision and data order. These measurements do not cover ticker-sorted Parquet, a persistent database process or preloaded metadata.

**Correctness.** The harness independently copies matching frames from the source without decoding BACE or Parquet. After the timer stops, every call compares the materialized bytes directly to that reference. Separate CLI checks re-encode all JSON rows and compare both output modes to the reference. Full reconstruction compares every message of both archives to the original feed. All aggregate counts include repeated orders when windows overlap.

**Reproduction.** Use the local sources named below or pass the equivalent source paths. The output directories must be new. Use macOS, Python 3.11+ and the pinned release build. The source data requires separate access. Temporary archives and reference messages remain local and are removed when the script exits normally. Allow additional disk space for the temporary restored file as well as both archives. The full-day test used a 12.95 GB source, a 2.98 GB BACE archive and a 5.23 GB Parquet archive.

```sh
cargo build --release --locked --manifest-path benchmarks/Cargo.toml --bin bace-bench --features full-fast,compare-wire,cold-advice,parallel-restore
bin="${CARGO_TARGET_DIR:-benchmarks/target}/release/bace-bench"
python3 -B benchmarks/order_bench.py "$bin" 2019 07302019.itch run-orders-2019
python3 -B benchmarks/order_bench.py "$bin" 2021 08132021.itch run-orders-2021
python3 -B benchmarks/order_bench.py "$bin" whole 01302020.itch run-orders-2020
```

## AP1 revision

[Results](evidence/ap1/results.md) · [Window medians](evidence/ap1/summary.json) · [2019 trials](evidence/ap1/2019/trials.jsonl) · [2021 trials](evidence/ap1/2021/trials.jsonl) · [Page counts](evidence/ap1/footprint.json) · [Plan](evidence/ap1/plan.json)

The [runner](benchmarks/compare_ap1.py) compares the previous AP1 binary and archives from `1d84ba0`, revised AP1 from `8eca751`, and Rust Parquet 262K with Zstd 3 on the previous binary. The same 16 GiB M1 Pro, Nasdaq slices, [Parquet settings](#baseline-configuration), exact integer answers and [cache protocol](#projection-comparison) apply. Both AP1 files come from the same stage-26 file. Both use the same range checksum coverage. Every lookup must touch the same number of blocks and request exactly the same bytes by count. Physical positions and read-ahead can differ. The page-count model uses 16 KiB pages. Per-process disk counters from macOS include OS effects and cannot measure physical NAND traffic.

All timed readers open and close their file on each call. No archive stays open across invocations. Cold runs use file-local invalidation and a fresh mapping with zero resident pages. Warm runs require every page resident. We use six orders per scan and two of each order per stock window and cache state. Each reader is single-worker. These two development samples have been used for tuning. The separate AAPL opening set addresses one type of traffic skew. It does not establish general tail guarantees.

A separate [warm crossover](evidence/ap1/cross-summary.json) ran all four combinations of reader and layout. In each key, the first label identifies the executable and the second identifies the archive. We used eight repetitions per window, balanced for order across the two sessions. These [2,560 calls](evidence/ap1/warm-cross.jsonl) are excluded from the main comparison.

The [2019](evidence/ap1/2019/restore-proof.json) and [2021](evidence/ap1/2021/restore-proof.json) restore checks compare the output of four-worker restoration byte for byte with each ITCH source slice. We also tested both AP1 readers against the other writer's archive and flipped one bit at a time in the first block's map, lengths and quantities. Full verification and the selected-range sum rejected each tested mutation.

Use the build instructions in [projection comparison](#projection-comparison) with `git archive 1d84ba0` for the previous tree, then run the following commands. The recorded run reused the checksum-pinned files. This driver recreates them from local input.

```sh
python3 -B benchmarks/compare_ap1.py --cross \
  "$work/frozen/benchmarks/target/release/bace-bench" "$PWD/benchmarks/target/release/bace-bench" \
  "$work/results" /data/07302019.itch /data/S081321-v50.itch
python3 -B benchmarks/placement_pages.py --paired "$work/results"
python3 -B benchmarks/ap1_report.py "$work/results"
cat "$work/results/results.md"
```

## Placement comparison

[Results](evidence/placement/results.md) · [Summary](evidence/placement/summary.json) · [2019](evidence/placement/2019/trials.jsonl) · [2021](evidence/placement/2021/trials.jsonl) · [Plan](evidence/placement/plan.json) · [Page counts](evidence/placement/footprint.json)

AP1 and BACE `0ed1760` both use `sum-shares --ranges`. The original reader checks all eight order buckets. AP1 stores a checksum for the quantities together, so the scan can skip positions, tickers and prices. Optimizing where those quantities sit reduces the pages needed to fetch them. This comparison measures both changes together. The [page counter](benchmarks/placement_pages.py) separately compares AP1 to a modeled layout with the same checksums and all quantities at bucket starts. Those counts describe 16 KiB file pages. The timing tables use measured process counters.

We tested the two previously used slices on the same 16 GiB M1 Pro with the same Parquet 262K binary, writer settings, timing boundaries, randomized lookup windows and verified cache protocol as [the projection comparison](#projection-comparison). Each block touched by a stock lookup used 32 more metadata bytes in AP1. Both readers touched the same number of blocks. The separate AAPL opening set deliberately stresses busy seconds. These trials measure repeated performance on two development samples. They cannot establish performance on other feeds or devices.

The layout is optional. A second copy needs space during placement. The `seconds` field in each `place.json` times the rewrite through file sync, excluding subsequent verification and publication. It is a single observation. Scan and lookup times exclude conversion. Full restoration reassembles the original compressed field order and may cost extra CPU. It was checked for exactness, without a speed claim.

The additional [2019](evidence/placement/2019/restore-proof.json) and [2021](evidence/placement/2021/restore-proof.json) checks restored each AP1 file to a temporary ITCH file with four workers and compared its bytes to the source slice. On separate copies we flipped one bit at a time in six map, length and quantity locations in the first block per session. Both verification and the range sum rejected each mutation. These checks are separate from the timed protocol. Run `./check.sh` for synthetic damage tests.

To reproduce, use the build commands in [projection comparison](#projection-comparison) with `git archive 0ed1760` for the frozen tree. Replace the last three commands with these.

```sh
python3 -B benchmarks/compare_projection.py --placed \
  "$work/frozen/benchmarks/target/release/bace-bench" "$PWD/benchmarks/target/release/bace-bench" \
  "$work/results" /data/07302019.itch /data/S081321-v50.itch
python3 -B benchmarks/placement_pages.py "$work/results"
python3 -B benchmarks/placement_report.py "$work/results"
cat "$work/results/results.md"
```

## Range-read comparison

[Results](evidence/ranges/results.md) · [Summary](evidence/ranges/summary.json) · [2019 trials](evidence/ranges/2019/trials.jsonl) · [2021 trials](evidence/ranges/2021/trials.jsonl) · [Plan](evidence/ranges/plan.json) · [File page counts](evidence/ranges/footprint.json)

This run compares the 0.2.0 build at `c5d0409`, the range reader and Rust Parquet 262K. It uses the same sessions, single-worker cache gates, exact integer references, reader permutations and baseline flags described below. Both BACE writers produced identical archives. All readers rebuilt the original frames. There is no precomputed sum or side index. The clock includes file open, metadata reads and the calculation. The earlier build checks all stored blocks. The new range mode validates each order bucket and the map that locates it. Other compressed fields are outside this check. Both return the same A/F aggregate and row count for canonical ITCH input. Lookups use the same selected bytes and block counts in both builds.

The page counts are the union of the 16 KiB file pages touched by the specified byte intervals. These calculated footprints differ from macOS per-process disk counters. A quantity inside an order bucket shares pages with positions, symbols and prices. Each bucket has one checksum. A page-cache miss does not establish physical NAND traffic. Warm requires all pages resident. Cold requires file-local invalidation and zero pages resident in a fresh mapping before timing.

To repeat the range run follow the [build procedure](#projection-comparison) with `git archive c5d0409` in place of the 0.1.1 tag. Pass `--ranges` to `benchmarks/compare_projection.py` before the binary paths. Generate the output with `python3 -B benchmarks/range_report.py "$work/results"`. Reproduce the earlier full-block run with the source at `c5d0409`.

## Projection comparison

[Measured results](evidence/projection/results.md) · [Summary JSON](evidence/projection/summary.json) · [2019 trials](evidence/projection/2019/trials.jsonl) · [2021 trials](evidence/projection/2021/trials.jsonl) · [Run plan](evidence/projection/plan.json)

We used the same two 09:30–11:00 ET development slices as 0.1.1, on an eight-core Apple M1 Pro with 16 GiB, macOS 27.2.1, Rust 1.100.1 and Python 3.13.17. The old binary also ran Parquet 262K with the [settings below](#baseline-configuration). The comparison covers one Rust Parquet reader, one physical ordering and one configuration. It does not rank every Parquet engine or layout.

**Integrity.** Both BACE versions and Parquet reconstructed the original length-prefixed bytes. We re-encoded both slices with the new writer, compared the resulting files byte for byte with the frozen BACE archives, then timed both readers on the same files. [An independent parser](benchmarks/raw_shares.py) reads the raw A/F quantity offsets. Each timed scan must return that exact sum and the total message count. Each lookup must match an integer quantity, weighted value and order count from the raw frames. We checked the BACE versions requested the same byte counts and touched the same number of blocks. Evidence omits market values. Rechecking the actual answers requires the source sessions.

**Timing.** The [driver](benchmarks/compare_projection.py) uses a fresh process per call with one worker. It times opening the archive through computing the answer and closing the reader. Startup, cache preparation, answer comparison and output formatting are outside the timer. The 0.1.1 sum reconstructs all 21 Arrow fields. Parquet builds one Arrow column. 0.2.0 sums quantities in storage order, skipping zero placeholders and row reconstruction. The measured output is one integer and a count. These timings do not measure full-file decompression, an ordered Arrow column, or trading simulation.

The six reader orders each occur once per scan condition. For lookups, the driver shuffles 24 fixed windows and 16 opening AAPL windows with two of each order per window and cache state. Calls reopen metadata every time. Cold runs use file-local `MS_SYNC | MS_INVALIDATE` with `mincore` checks for zero resident pages, including a fresh mapping before releasing the reader. Warm runs require all file pages resident. The OS counters cover the reader process. They cannot prove physical SSD traffic or flush a controller cache.

**Reproduce locally on macOS.** Use the two original feeds or exact cuts from [sessions.json](benchmarks/sessions.json), private scratch space and a populated offline Cargo cache. Run from the 0.2.0 checkout with the frozen tag. The measured run reused already verified archives. This command rebuilds them from the given data. No raw data is included. Run only on a trusted machine because the query driver passes expected answers in local arguments.

```sh
export CARGO_PROFILE_RELEASE_STRIP=none
work=$(mktemp -d)
mkdir "$work/frozen"
git archive original-0.1.1-checked | tar -x -C "$work/frozen"
for dir in "$work/frozen" "$PWD"; do
  cargo build --offline --locked --release --manifest-path "$dir/benchmarks/Cargo.toml" \
    --target-dir "$dir/benchmarks/target" --bin bace-bench \
    --features full-fast,compare-wire,cold-advice,parallel-restore
done
python3 -B benchmarks/compare_projection.py \
  "$work/frozen/benchmarks/target/release/bace-bench" "$PWD/benchmarks/target/release/bace-bench" \
  "$work/results" /data/07302019.itch /data/S081321-v50.itch
python3 -B benchmarks/projection_report.py "$work/results"
cat "$work/results/results.md"
```

Run `./bace bench --check` to audit the recorded schedules, totals, medians and generated reports without market files.

## Frozen 0.1.1 verification

The remaining sections describe the earlier 0.1.1 comparison. Its scan timings refer to the full 21-column path.

**Scope.** Two 90-minute Nasdaq TotalView-ITCH 5.0 sessions from 09:30 to 11:00 Eastern on July 30, 2019 and August 13, 2021. We used both in development. Each archived series preserves the same source fields, original sequence and length-prefixed bytes. The test compares stock-specific limit prices and a single-column batch job. No trade simulation runs here.

## Does the time advantage survive slower calls?

Each number below is a ratio of the indicated latency percentile for Parquet to the same percentile for Original, pooled across the two mornings. Values above one favor BACE. These ratios use unrounded times. The calls at each percentile can come from different windows. The warm median in the README uses the fixed windows only. Each row uses one fixed configuration.

| Cache | Windows | Comparator | Calls per reader | p50 | p95 | p99 | p99.9 | Max |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| cold | frozen | Parquet 65K | 1728 | 38.76× | 35.17× | 31.51× | 19.25× | 22.45× |
| cold | frozen | Parquet 262K | 1728 | 13.43× | 12.88× | 11.99× | 5.87× | 5.23× |
| cold | AAPL | Parquet 65K | 1152 | 37.64× | 17.03× | 15.01× | 8.85× | 3.57× |
| cold | AAPL | Parquet 262K | 1152 | 14.30× | 8.66× | 8.15× | 4.88× | 3.05× |
| warm | frozen | Parquet 65K | 1728 | 97.90× | 94.03× | 85.87× | 120.90× | 102.68× |
| warm | frozen | Parquet 262K | 1728 | 30.85× | 27.52× | 25.38× | 20.72× | 13.71× |
| warm | AAPL | Parquet 65K | 1152 | 82.51× | 44.00× | 42.30× | 38.26× | 38.60× |
| warm | AAPL | Parquet 262K | 1152 | 25.83× | 20.56× | 20.86× | 18.91× | 18.95× |

### How often did the earlier 5.8× claim hold?

For each date and one-second window, divide the median of all 36 Parquet calls by the median of all 36 BACE calls. The count below gives each window equal weight. The 5.8× threshold is the low end of an earlier estimate from separate experiments. A group median cannot guarantee this speedup on individual windows.

| Cache | Windows | Comparator | Count | BACE faster | At least 5.8× | Smallest ratio | Median ratio |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| cold | frozen | Parquet 65K | 48 | 48 | 48 | 24.26× | 30.24× |
| cold | frozen | Parquet 262K | 48 | 48 | 48 | 8.56× | 11.31× |
| cold | AAPL | Parquet 65K | 32 | 32 | 32 | 13.53× | 27.22× |
| cold | AAPL | Parquet 262K | 32 | 32 | 32 | 8.17× | 11.93× |
| warm | frozen | Parquet 65K | 48 | 48 | 48 | 59.86× | 89.09× |
| warm | frozen | Parquet 262K | 48 | 48 | 48 | 17.07× | 26.20× |
| warm | AAPL | Parquet 65K | 32 | 32 | 32 | 34.24× | 63.23× |
| warm | AAPL | Parquet 262K | 32 | 32 | 32 | 17.13× | 22.57× |

See the [absolute latency distributions](evidence/preflight/latency.md), [raw calls](evidence/preflight/latency.jsonl), [sum comparisons](evidence/preflight/sums.md) and [raw sums](evidence/preflight/sums.jsonl). The first group contains 24 frozen development windows per date. The second deliberately repeats AAPL for the first 16 consecutive one-second windows after 09:30. The time of day and stock both change. These cases stress concentrated activity and do not isolate a pure ticker-frequency effect.

One reader on one date contributes 864 or 576 calls per cache condition and group. Its nearest-rank p99.9 equals the maximum. Pooling the dates gives 1,728 or 1,152 calls. The second-slowest then determines p99.9. Repeating the same windows measures timing variation and cannot establish a rare-event guarantee on other days. Medians average the middle pair. No outliers were removed.

### Slowest Original BACE call in each group

| Year | Cache | Group | Stock | Start ET | Rep | Window p50 ms | Max ms | Blocks | Requested B | OS disk B |
| --- | --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2019 | cold | AAPL | AAPL | 09:30:00 | 12 | 3.1577 | 31.2093 | 8 | 228,925 | 413,696 |
| 2019 | cold | frozen | SFM | 10:31:52.5 | 35 | 0.8675 | 4.1686 | 1 | 34,145 | 118,784 |
| 2019 | warm | AAPL | AAPL | 09:30:00 | 16 | 1.0670 | 1.2988 | 8 | 228,925 | 0 |
| 2019 | warm | frozen | LTXB | 10:54:22.5 | 2 | 0.2746 | 0.7715 | 1 | 26,643 | 0 |
| 2021 | cold | AAPL | AAPL | 09:30:00 | 2 | 3.3630 | 6.4703 | 9 | 266,848 | 475,136 |
| 2021 | cold | frozen | PCVX | 09:54:22.5 | 21 | 1.1851 | 1.4693 | 2 | 41,758 | 630,784 |
| 2021 | warm | AAPL | AAPL | 09:30:00 | 7 | 1.1212 | 1.2945 | 9 | 266,848 | 0 |
| 2021 | warm | frozen | KBWB | 09:50:37.5 | 6 | 0.3677 | 0.4728 | 2 | 49,377 | 0 |

The window median covers all 36 repetitions of the same query. Repetitions are numbered from zero. The requested bytes and block count stayed fixed across those repetitions. Process disk counters can vary with read-ahead. These observations identify the spikes but cannot isolate scheduling, storage or decoding as the cause.

## Cost of summing one column

Both readers sum `add_shares` across every row of the morning slice. Each number is the median of six runs. This table uses the same 262,144-row configuration as the README. The [complete scan report](evidence/preflight/sums.md) includes the 65,536-row alternative.

| Date | File cache | BACE ms | Parquet 262K ms | BACE / Parquet |
| --- | --- | ---: | ---: | ---: |
| 2019 | cold | 2530.490 | 612.406 | 4.132× |
| 2019 | warm | 2581.619 | 512.373 | 5.039× |
| 2021 | cold | 4651.154 | 1010.111 | 4.605× |
| 2021 | warm | 4590.000 | 808.279 | 5.679× |

The BACE [full reader](benchmarks/src/full_fast.rs) constructs a 21-column batch, with shared zeros for some absent values. The [Parquet reader](benchmarks/src/tuned.rs) projects one column. This result applies to this sum, and gives no estimate for scans that use all the fields.

## What matches

- Each lookup opens one archive, selects a ticker and the same half-open interval in integer nanoseconds, aggregates A/F add orders, then closes the file. No startup or cache preparation is inside that interval. Every result must match a [raw message pass](benchmarks/src/raw_reference.rs) in all three integers. The numerator sums quantity times integer price. The denominator sums shares times 10,000. The third integer counts matching orders.
- The five logical fields are timestamp, symbol, quantity, limit price and message type. The [Parquet reader](benchmarks/src/tuned.rs) materializes a projection of those five fields into Arrow batches and filters. [BACE](benchmarks/src/checked.rs) examines checked time pages and the applicable ticker bucket. Its structure identifies eligible messages without materializing five full arrays. The physical reads and CPU work are different. Both readers parse the request before timing and compare the answer after timing. Both timers stop on the integer triplet and counters. Formatting and printing occur afterward. The benchmark calls the same automatic BACE lookup as the CLI with a wrapper for counting requested bytes.
- The whole-slice sum starts with a fresh open and reduces the stored `add_shares` field. Both readers use integer arithmetic, count all rows and return the same exact total. This is an end-to-end comparison of that job. It does not measure a pure compression algorithm.
- The [2019](evidence/preflight/2019/verified.json) and [2021](evidence/preflight/2021/verified.json) checks record input and archive fingerprints, counts and source-byte checks. These historical archives were reused after validation with the tested reader. The reproduction driver writes its own local archives. Each reader reconstructed and checked every original byte before lookup timing. Each query checks the ranges it uses.

### Timing correction

In the [first lookup run](evidence/preflight/timing-audit/latency.md), Parquet formatted three integers and constructed its diagnostics inside the timer. BACE formatted its answer outside the timer. We excluded that comparison, moved Parquet result formatting outside its timer and repeated the entire schedule with the same inputs and readers. Both [initial sums](evidence/preflight/timing-audit/sums.md) and the initial lookup observations are retained separately. All headline lookup and sum results come from the repeat. Differences between runs cannot isolate formatting cost because the runs happened at different times.

The [rules](evidence/preflight/rules.json) omit two private revision identifiers from the rollback note. The plans retain the fingerprint of the original file. The checker verifies the published copy separately. All raw timing files and plans are unchanged.

The [audit](benchmarks/release_audit.py) checks the archive fingerprints, timing schedules, requested byte counts and block counts across both runs. It recomputes the displayed summaries from recorded trials. It cannot independently reconstruct answers without the source files.

## Baseline Configuration

The two Parquet runs used the same 21 non-null fields in ITCH message order. Only the row-group limit changed. The [writer and reader](benchmarks/src/tuned.rs), [schema](benchmarks/src/input.rs) and [lockfile](benchmarks/Cargo.lock) pin the comparison.

| Setting | Parquet 65K and Parquet 262K |
| --- | --- |
| Rust crates | `parquet` and `arrow` 56.2.1, `zstd` 0.13.6, `zstd-safe` 7.4.2, `zstd-sys` 2.2.0+zstd.1.6.0 |
| Writer and compression | `ArrowWriter`, default `PARQUET_1_0` writer version, Zstd level 3 on all columns |
| Row-group limit | PQ65 uses 65,536 rows to match BACE’s block size. PQ262 uses 262,144 rows. |
| Pages and batches | 4,096 rows per data page maximum, 1,024 rows per write batch, default 1 MiB targets for data and dictionary pages |
| Dictionary encoding | Enabled only on `symbol`, `locate` and `kind` |
| Integer encodings | `DELTA_BINARY_PACKED` on `ns_since_midnight` and `tracking`. `BYTE_STREAM_SPLIT` on the 16 remaining fields. |
| Pruning | Page statistics, column and offset indexes, no Bloom filters. Time bounds prune row groups and pages. |
| Read batches | Up to 65,536 rows. Lookup materializes five columns before filtering. The session sum projects only `add_shares`. |

**Selection rule.** A [one-minute screen](evidence/preflight/parquet_screen.json) at 09:31 ET on July 30, 2019 tested both row-group sizes with either delta or byte-stream split on the remaining 16 fields. We chose the smallest file within 10% of the fastest typed encode time. PQ262 with byte-stream split won. The screen overlapped the development session. These results cover the two listed configurations with fresh metadata reads on every call.

**Original BACE.** The [indexed v1 layout](FORMAT.md) uses `pco` 1.1.0 at level 8, 65,536 events per block and up to 4,096 timestamps per page. The lookup reads the selected ticker bucket and any required time pages. Pcodec and Zstd have independent level scales.

**Environment.** One Apple M1 Pro, 16 GiB, macOS 27.2.1 on arm64, Rust 1.100.1, Python 3.13.17, Cargo release profile with `CARGO_PROFILE_RELEASE_STRIP=none`. Builds used the checked-in lockfile. Lookup and session sums use one fresh reader process per call. The same Rust executable drives all three readers. The measurements reflect one machine and are sensitive to scheduling, OS caching and storage.

## Timing, memory and cache

Each window runs 36 times per reader and condition. The fixed seed shuffles windows. Each of the six reader permutations occurs six times per window. Tests use warm then cold in 2019 and cold then warm in 2021. The sum rotates through each permutation once per date and cache state.

Before a cold call the [driver](benchmarks/preflight.py) uses file-local `MS_SYNC | MS_INVALIDATE` on read-only shared mappings. It requires zero resident and zero paged-out pages, including on a fresh mapping before releasing the waiting reader. Warm calls require every page resident. The driver makes up to four total attempts to establish residency before each measurement. A remaining failure stops the run. The `warm` internal reader flag selects normal buffered reads in both conditions. The driver establishes actual file residency.

The file page cache is observable. The SSD controller's cache is outside the experiment. Process disk bytes come from Darwin process counters around the query. They include OS read-ahead. Requested bytes count the bytes requested by the reader. The result files contain verification flags without price or quantity answers. Independent checks require the original source. Neither counter establishes the physical bytes transferred by an SSD. Peak RSS is a process high-water mark. It includes the executable, libraries and buffers. It excludes the preparation process. Each new process starts with fresh buffers. The internal allocation patterns differ.

## Compatibility and fresh inputs

| Prefix date | Events | Source B | BACE B |
| --- | ---: | ---: | ---: |
| 2021-07-13 | 2,097,152 | 63,218,962 | 16,325,618 |
| 2026-06-12 | 2,097,152 | 63,262,102 | 16,183,974 |

[July 2021](evidence/preflight/holdout-2021-07-13.json) and [June 2026](evidence/preflight/holdout-2026-06-12.json) used the first 2,097,152 complete messages in [Nasdaq's sample directory](https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/) files `S071321-v50.txt.gz` and `S061226-v50.txt.gz`. Only the prefixes were fetched. The full gzip trailers were outside those ranges. Both prefixes were reserved for compatibility checks, with no performance tuning on either. These checks do not measure whole-day performance.

The 0.1.0 and candidate binaries each encoded each sample with one and four workers. All four archives matched byte for byte. Both readers restored the other writer's output with one and four workers, checked a full typed scan against the source and compared one price query with an independent raw parser. The public synthetic fixture also checks corruption and complete-segment recovery. These tests cover this pair of versions and the tested samples.

## What changed and what was rejected

The [restore observations](evidence/preflight/restore.jsonl) predate the query timer correction, which left the restore code unchanged. They compare the previous one-worker default, previous explicit four-worker setting and automatic large-file restoration. Orders rotate across three repetitions on resident input. Timing starts before launching the compiled reader and ends after it syncs and publishes the file. Each output is then compared byte by byte outside timing. The default changed only for the restore command. The improvement spends more peak memory and gives no material gain over the earlier four-worker option.

A [separate experiment](evidence/preflight/rejected-scan.json) cleared only the order-reference history range reached by each block. [Five alternating scans per setting](evidence/preflight/rejected-scan.jsonl) compared it with the existing reader. The timed scan trials checked row counts and omitted the separate source comparison. One four-worker median worsened and the geometric mean failed the 3% improvement gate. We reverted the change. Typed throughput counts 83 logical bytes per event including unused slots, after a priming scan. It measures neither SSD speed nor ITCH restoration throughput.

## Reproduction

The [quick start](README.md) uses generated inputs. For the full test, supply your own two original uncompressed streams or their exact slices from [sessions.json](benchmarks/sessions.json). Use macOS and local scratch space outside the checkout. Retained archives occupy about 7 GB, in addition to source and compiler files. Restoration needs another 4.2 GB of scratch space. Keep scratch outputs private. The benchmark passes expected numeric answers to local reader processes as command arguments. Use a trusted machine where other users cannot view those arguments.

```sh
export CARGO_PROFILE_RELEASE_STRIP=none
cargo build --locked --release --manifest-path benchmarks/Cargo.toml --target-dir benchmarks/target --features full-fast,compare-wire,cold-advice,parallel-restore --bin bace-bench
bin="$PWD/benchmarks/target/release/bace-bench"
python3 -B benchmarks/preflight.py "$bin" /data/07302019.itch /data/S081321-v50.itch /scratch/new-results
```

Rerun the arithmetic without processing the source again.

```sh
python3 -B benchmarks/summarize_latency.py /scratch/new-results
python3 -B benchmarks/summarize_sums.py /scratch/new-results
```

For bidirectional validation, supply a trusted executable from the earlier preview and your own exact length-prefixed sample. The earlier executable and market feeds are excluded from this package.

```sh
python3 -B benchmarks/compatibility.py --reference-bin /local/old/bace-bench
python3 -B benchmarks/measure_restore.py --binary "$bin" --reference-bin /local/old/bace-bench --source2019 /data/07302019.itch --source2021 /data/S081321-v50.itch --preflight-dir /scratch/new-results --output /scratch/restore.jsonl
python3 -B benchmarks/holdout.py --binary "$bin" --reference-bin /local/old/bace-bench --input /data/prefix.itch --output /scratch/new-holdout
```

The [historical Direct Pcodec bench](HISTORICAL.md) used a separate timing schedule. Comparing latencies from those two experiments would mix configurations.
