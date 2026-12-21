# Earlier storage studies

[Current results](evidence/release/results.md) · [Methods](BENCHMARKS.md)

The sections below preserve the configurations used for the earlier studies. Their defaults and timings belong to those builds. The current writer combines conversion and placement.

## 0.2.0-dev · earlier two-step placement

Run `./bace place INPUT.bace NEW.bace` to rearrange compressed quantities for the submitted-share scan. Use `./bace verify NEW.bace ORIGINAL.itch` before relying on the copy and `./bace sum-shares --ranges NEW.bace` for the scan. Keep the source archive. Older readers cannot read compressed AP1 blocks. That build required a separate placement step. The release candidate does this during conversion.

With the file cache cleared, the revised layout reduced macOS disk bytes for the submitted-share scan by 7.4%–9.1% versus AP1 at `1d84ba0`. It read 0.907× the Parquet bytes in 2019 and 0.979× in 2021. Across cold and warm runs the tested Parquet reader took 4.78–4.89× as long to return the same sum.

Both AP1 readers can open either placement. The new planner keeps the same total lookup page budget per block. Some individual ticker buckets need an extra page. Cold median and p99 improved in all four lookup groups in this run. Warm medians on the 2021 slice increased by 1–2%. The separate crossover also found slower warm medians with the revised combination. Use the original stage-26 archive as input to `place`. An existing AP1 file can use the revised lookup reader without conversion, but its physical layout stays unchanged.

[AP1 measurements and regressions](evidence/ap1/results.md) · [Reproduction](BENCHMARKS.md#ap1-revision) · [Page model](evidence/ap1/footprint.json)

### Initial AP1 results at 1d84ba0

On the two 90-minute Nasdaq slices, AP1 used the same storage as BACE 0ed1760. For the A/F share sum it cut median cold disk bytes charged by macOS by 32.9%–36.8%. It read 0.997–1.057× the bytes of the tested Parquet reader. Across both cache states, Parquet took 4.75–4.90× as long for that sum.

Stock lookups stayed faster than Parquet by median on these samples. Some lookup medians and slowest calls regressed against 0ed1760. AP1 stays opt-in. Both the placement and the narrower checksum scope contribute to the scan result. Use full verification to check unused fields.

[Cold and warm measurements](evidence/placement/results.md) · [Reproduction](BENCHMARKS.md#placement-comparison) · [Placement rules](FORMAT.md#ap1--optional-placement-in-020-dev)

## 0.2.0-dev · checked range reads before placement

Use `./bace sum-shares --ranges INPUT.bace` for total shares in submitted A/F orders. The reader checks the directory, bucket maps, all eight order buckets per block and any literal tails. It cannot detect corruption in skipped fields. The default `sum-shares` still checks every stored block. Use `verify ARCHIVE ORIGINAL` to compare the original wire bytes.

With the file cache cleared, range reads cut median macOS disk bytes by 75.2%–76.5% versus the previous 0.2.0 build. BACE still read 1.575–1.578× as many bytes as Parquet. Across the four warm and cold comparisons, the Parquet reader took 4.20–4.58× as long to sum the same A/F shares.

[Range measurements](evidence/ranges/results.md) · [Reproduction](BENCHMARKS.md#range-read-comparison) · [Synthetic check](README.md#quick-start)

## Earlier 0.2.0-dev · full-block projection at c5d0409

Run `./bace sum-shares INPUT.bace` on an existing indexed v1 archive. It returns the sum of shares in new displayed orders (ITCH A and F) as a decimal string and the count of **all** messages as an integer. It counts order submissions, which differ from executed volume. The command accepts one segment. No conversion is needed for 0.1.1 archives.

**Share sum on the two development slices.** Across cold and warm runs, 0.1.1 took 10.85–13.23× as long as 0.2.0-dev. The tested Parquet 262K reader took 2.33–2.65× as long. These are ratios of medians. In cold scans, macOS charged BACE 6.4–6.7× as many disk bytes as Parquet. Slower storage could change the result.

**Stock lookups.** 0.2.0-dev finished sooner than Parquet on 1,920 of 1,920 paired calls. Relative to 0.1.1 the group medians changed by +0.2% to +3.9% in elapsed time. The two BACE versions used byte-identical archives and the same lookup algorithm.

[0.2.0 vs 0.1.1 and Parquet](evidence/projection/results.md) · [Measurement details and reproduction](BENCHMARKS.md#projection-comparison) · [Try it on generated data](README.md#quick-start)

## Frozen 0.1.1 results

The figures in this section describe the 0.1.1 preview on two development sessions on a 16 GiB M1 Pro. Keep your source files.

Across 213,921,316 events, Original BACE used **42.9% less space** than Parquet with 262,144 rows per group. Both formats reproduced every source byte.

**One stock for one second.** On the 24 fixed windows per date, Parquet 262K’s median cold lookup took 9.90× as long in 2019 and 14.28× as long in 2021. Pooling the warm calls across both dates, the median was 0.2879 ms for BACE and 8.8818 ms for Parquet, a **30.85×** ratio. Both readers reopened the file on every call. This test excludes applications that keep file metadata open.

**Weak spot.** Summing one field across a 90-minute session took BACE **4.1–5.7× as long** as Parquet 262K across cold and warm runs. BACE reconstructs a 21-column batch to sum one field. Parquet reads only the requested column.

The lookup columns below use only the fixed windows. The table excludes the separate AAPL opening stress test.

| Year | Reader | Archive B | Warm lookup p50 ms | Cold lookup p50 ms | Cold lookup p99 ms | Cold sum median ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 2019 | Original BACE | 558,338,019 | 0.278 | 0.885 | 1.499 | 2530.5 |
| 2019 | Parquet 65K | 991,617,794 | 21.224 | 23.997 | 27.798 | 857.4 |
| 2019 | Parquet 262K | 985,182,452 | 6.236 | 8.765 | 12.472 | 612.4 |
| 2021 | Original BACE | 973,207,803 | 0.298 | 0.929 | 1.227 | 4651.2 |
| 2021 | Parquet 65K | 1,706,420,723 | 33.946 | 37.197 | 38.847 | 1404.9 |
| 2021 | Parquet 262K | 1,698,328,219 | 9.608 | 13.269 | 14.768 | 1010.1 |

**Known cold lookup delay.** Including the AAPL opening windows, BACE finished sooner on 2,879 of 2,880 matched calls against Parquet 262K, with 0 ties. The largest delay relative to Parquet occurred in 2019 for AAPL at 09:30:00 ET (repetition 12). BACE took 31.209 ms and Parquet took 25.695 ms. BACE’s median for this second was 3.158 ms. All 36 BACE calls touched 8 blocks, requested 228,925 bytes and recorded 413,696 bytes on the OS disk counter. The logs cannot identify what delayed that call.

Parquet uses Zstd 3 with either 65,536 or 262,144 rows per group. Both configurations use dictionaries, delta encoding, byte-stream split and page indexes. Lookup means the share-weighted limit price of **new displayed orders** for one stock during one second. It excludes executions. The scan sums the add-order quantity field over the entire slice.

[Latency through p99.9](evidence/preflight/latency.md) · [Session sums](evidence/preflight/sums.md) · [Exact test protocol](BENCHMARKS.md) · [Earlier Pcodec comparison](HISTORICAL.md)


## Restoring large archives

The 0.1.0 preview already supported four-worker restoration. From 0.1.1, BACE automatically uses up to four available workers for archives of at least 16 MiB. Smaller files default to one. Choose a lower memory footprint with `BACE_DECODE_WORKERS=1 ./bace restore example.bace another.itch`. Conversion now uses up to four workers from 16 MiB of source data. Order lookup uses up to four workers from 16 MiB of matching compressed blocks. Smaller inputs use one worker unless overridden. Both worker-count overrides accept 1 through 4.

| Session | Old 1 worker, s | Old 4 workers, s | New default, s | Old default / new | Old 1, MiB | Old 4, MiB | New, MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2019 | 4.053 | 1.000 | 0.997 | 4.06× | 24.7 | 64.5 | 60.5 |
| 2021 | 7.266 | 1.761 | 1.787 | 4.07× | 28.2 | 68.6 | 70.0 |

These are median elapsed seconds over three runs from a resident input through file sync. Peak memory is the highest process RSS in those runs. Restoring also requires free disk space for the full original file. Automatic worker selection accounts for the improvement over the old default. With four workers explicitly selected, the prior version took about the same time.
