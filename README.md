# BACE

**Lossless Nasdaq ITCH archives with fast, short order lookups**

[Quick start](#quick-start) · [Command guide](USAGE.md) · [Measurements](evidence/release/results.md) · [File format](FORMAT.md) · [Changes](CHANGELOG.md)

BACE is a Rust command-line tool for researchers who already have Nasdaq ITCH 5.0 files. It stores a session in one indexed archive. You can pull out the new orders for a ticker and time window without restoring the day, or recover the entire feed byte for byte.

```sh
./bace orders session.bace AAPL 09:30:00 09:30:01
```

This returns individual displayed order submissions (A and F messages) in feed order. An order submission tells you what someone offered to buy or sell. To find out whether the order filled, you would also have to follow later events. BACE preserves those events in the archive.

**0.2.0-rc.1 · Research preview.** Use trusted inputs and keep the original files. The archive layout is still evolving. [Compatibility notes](USAGE.md#compatibility)

## Quick start

Try a fictional ticker on your Mac. From the source directory, use stable Rust with Cargo, a C compiler and Python 3.11 or newer. The first build may download Rust dependencies. No market data or account is required.

```sh
python3 -B benchmarks/smoke.py --sample example.itch
./bace convert example.itch example.bace
./bace orders example.bace FICT 09:30:00 09:30:01
./bace verify example.bace example.itch
./bace restore example.bace restored.itch
cmp example.itch restored.itch && echo "Exact match"
```

Expect **four orders** and **Exact match**. The first order is a bid for 200 shares at $104.50. The command reports price in ten-thousandths of a dollar, so the JSON field `price_1e4` is `1045000`. Times are exchange-local. The window includes the start and excludes the end.

Use fresh output filenames. For your own data, supply an uncompressed ITCH 5.0 file with a two-byte length prefix on every message. [See the output fields and binary export](USAGE.md#return-individual-orders).

## When to use it

BACE used **29.16% less space** than ticker-sorted Parquet on three development inputs. It retrieved orders faster in all 60 standard one-second windows. **Sorted Parquet was faster in all 10 five-minute windows**, and DuckDB finished the three-date screen faster.

<!-- results:start -->
| Storage or cold median | BACE | Ticker-sorted Parquet | Observed result |
| --- | ---: | ---: | ---: |
| Archive · all sessions | 4.508453550 GB | 6.364121598 GB | BACE uses 29.16% less space |
| Orders · 1 s | 3.099 ms | 14.325 ms | BACE 4.62× faster |
| Orders · 5 min | 52.887 ms | 18.843 ms | Parquet 2.81× faster |
| 16-rule screen · DuckDB | 574.721 ms | 147.059 ms | DuckDB 3.91× faster |
<!-- results:end -->

The test covered 637,207,025 messages across two 90-minute slices and one full day on a 16 GB Apple M1 Pro. Full restoration matched all 19,553,633,675 input bytes. The timings come from development on this machine. These sessions influenced the design.

- **Lookup time** covers opening a fresh reader through producing matching messages in memory. Each reader made 240 calls across the 60 standard one-second windows. Busy openings and empty windows are reported separately. Cold means zero resident input file pages before a call. SSD caches were uncontrolled.
- **Screen time** includes starting the Rust command. DuckDB used an open connection, a typed symbol filter and a Python scorer. Keeping readers open changes the comparison.
- **Why longer lookups lose** — BACE can skip unrelated time blocks, but it still reads the overlapping blocks to return whole orders. In five minutes those blocks contain substantial data for other stocks.

[One-page summary](BACE-Results.pdf) · [Warm results, tails and RAM](evidence/release/results.md) · [Parquet settings](BENCHMARKS.md#current-comparison) · [Lookup trials](evidence/release/lookups.csv) · [Screen trials](evidence/release/screens.csv)

## Check the evidence

```sh
./bace bench --check
./check.sh
```

The first command needs only Python and checks the saved observations and tables. The second builds the pinned Rust dependencies and tests synthetic data, compatibility, corruption handling and exact restoration. If the dependencies are cached, set `CARGO_NET_OFFLINE=true`.

The [benchmark guide](BENCHMARKS.md) links the sorted Parquet reader and writer. Repeating the full comparison requires licensed market data and a separate private driver. Neither ships here.

## Inside an archive

BACE indexes blocks by time, groups new orders into ticker buckets and compresses numerical streams with Pcodec. It places share quantities near the index when space permits. A submitted-share scan can read selected ranges, while a full restore reconstructs the original messages in order. The standalone binary runs locally.

| Task | Command |
| --- | --- |
| Inspect the index | `./bace inspect example.bace` |
| Return original A/F messages | `./bace orders example.bace FICT 09:30:00 09:30:01 --itch > adds.itch` |
| Calculate share-weighted limit price | `./bace query example.bace FICT 09:30:00 09:30:01` |
| Sum submitted shares | `./bace sum-shares --ranges example.bace` |

Conversion checks reconstructed bytes against the input. CRC32C checks cover the ranges a reader uses. A successful lookup leaves the rest of the archive unchecked. Run `./bace verify ARCHIVE ORIGINAL` for a full comparison. Wide order results are buffered in memory.

[Build a standalone binary](USAGE.md#use-one-archive) · [Research example](USAGE.md#test-order-flow-ideas-locally) · [MIT license](LICENSE) · [Dependencies](THIRD_PARTY.md) · [Checksums](SHA256SUMS)
