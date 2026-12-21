# BACE command guide

[Start here](README.md) · [On-disk layout](FORMAT.md)

## Use one archive

The standalone `bace` program runs locally. Start with an uncompressed, two-byte length-prefixed Nasdaq ITCH 5.0 file you already have permission to use. A day of daily closing prices or a file of one-minute candles does not contain these individual submissions.

```sh
./bace convert market.itch market.bace
./bace verify market.bace market.itch
./bace orders market.bace AAPL 09:30:00 09:30:01
./bace query market.bace AAPL 09:30:00 09:30:01
./bace sum-shares --ranges market.bace
./bace bench market.bace
```

Conversion writes the checked AP1 placement directly, compares every reconstructed byte with the input and refuses to overwrite a file. Existing indexed archives can be read in place. Readers from 0.1.x cannot open AP1 archives. Keep the original ITCH files. Use `restore` only when you want a complete uncompressed copy. The shorter `bench` command measures a checked reconstruction to a discard sink. It includes file reads, decoding and original stream checksums. It excludes opening the file, saving a copy and comparing to an external original.

Build once from the checkout with stable Rust and a C toolchain. After building, the release binary alone can run the commands above. The source checkout adds optional Python benchmark tools.

```sh
cargo build --manifest-path benchmarks/Cargo.toml --locked --release --bin bace --features full-fast,compare-wire,cold-advice,parallel-restore
./benchmarks/target/release/bace --help
```

## Test order-flow ideas locally

```sh
./bace screen oldest.bace middle.bace latest.bace AAPL MSFT AMD KO
```

The standalone Rust program reads each morning once for all requested tickers, totals submitted shares and order counts by minute, then tests 16 simple rules. It needs no Python or temporary restore file. Omit the tickers to use the four shown above. The [Python example](examples/screen_flow.py) is the slower independent reference.

- Supply three different dates in chronological order, each covering 09:30–11:00 Eastern. Check the dates and coverage yourself. The command rejects repeated files and tickers with no activity in a session.
- Each rule uses the previous 1, 2, 5 or 10 minutes of buy versus sell submissions by count or shares, following or reversing the leading side. All rules start scoring at minute 11 and predict the next minute’s leading side by shares. A neutral history predicts buy. A tied outcome is excluded.
- The first date shortlists four rules. The second picks one. The last compares it with repeating the previous minute’s leading side. Scores concern new displayed orders only. They say nothing about fills, price changes or investment returns.
- JSON `panels` follows session, ticker and minute order. Each entry holds `[buy orders, sell orders, buy shares, sell shares]`. The output includes all training scores, shortlisted validation scores, the selected rule, the comparison and timings.
- The reader checks the directory and every intersecting block, even when it skips decoding unused fields. Run `verify` for a full source comparison.

For one stock and a custom interval, [order_flow.py](examples/order_flow.py) also reports the largest submission. See [the research benchmark](BENCHMARKS.md#three-date-order-flow-screen) for the sorted Parquet comparison.

## Return individual orders

```sh
./bace orders market.bace AAPL 09:30:00 09:30:01
./bace orders market.bace AAPL 09:30:00 09:35:00 --itch > aapl-adds.itch
```

The first command prints one JSON object per new displayed order (ITCH A/F) in original feed order. The second writes each matching message with its original two-byte length prefix. Both commands read one indexed BACE segment, including AP1 archives. No conversion is needed for existing indexed files.

- Supply a case-sensitive ticker of up to eight ASCII bytes. Times use the exchange clock. The start is inclusive and the end exclusive. Use `HH:MM:SS`, optionally with up to nine fractional digits, or integer nanoseconds since midnight.
- JSON includes `timestamp_ns`, `symbol`, `side` (B or S), `shares`, `price_1e4` (integer units of $0.0001), `order_id` (a decimal string to retain all 64 bits), `type`, `locate`, `tracking` and `mpid` (null for A).
- No matches produce empty output. A failed read returns a nonzero status. Results are buffered in memory before printing, so wide, busy windows need more RAM.
- The records describe new submissions. A subsequent replacement, cancellation or execution is a separate message. These results alone cannot reconstruct the outstanding book or show whether an order filled.

[Earlier individual record benchmarks against chronological Parquet](evidence/orders/results.md) · [Method and reproduction](BENCHMARKS.md#individual-order-records) · [Synthetic example](#look-up-the-first-second)

## Architecture and scan limits

The `query` summary uses the [time index](FORMAT.md) to skip blocks and can read a ticker bucket and selected timestamp pages. The `orders` command reads and CRC-checks each whole intersecting block because order IDs and sides are shared across buckets. The [0.2.0 share sum](benchmarks/src/projection.rs) decodes the quantity streams directly. Adding integers gives the same result in any order, so the reader can skip rebuilding message order, prices, timestamps and order IDs. Literal tails and exceptional typed records use the full reader.

This is one projected aggregate. The default still reads whole blocks to check CRC32C. The explicit range option checks only the selected data. The `orders` reader separately retrieves all fields of matching A/F messages.

**Corruption.** A CRC32C mismatch makes `verify` or `restore` fail with an error and leaves no partial restored file. A lookup checks only the ranges it reads. Use `./bace verify ARCHIVE ORIGINAL` for a full byte comparison.

## Look up the first second

Run in a fresh checkout. BACE refuses to overwrite existing outputs.

```sh
python3 -B benchmarks/smoke.py --sample example.itch
./bace convert example.itch example.bace
./bace inspect example.bace
./bace sum-shares example.bace
./bace sum-shares --ranges example.bace
./bace orders example.bace FICT 09:30:00 09:30:01
./bace query example.bace FICT 34200000000000 34201000000000
./bace verify example.bace example.itch
./bace restore example.bace restored.itch
cmp example.itch restored.itch && echo "Exact match"
```

The `orders` command prints four JSON lines. The separate `query` command also accepts nanoseconds since midnight in exchange time. In this sample it touches one of three blocks and returns the aggregate below.

```json
{"answer":["1047310400","10020000","4"],"blocks":1}
```

The four orders have a share-weighted limit price of **$104.522** rounded. Divide the first integer by the second to get the dollar amount. If the second integer is zero, the average is undefined. Synthetic compression and timing results are useful for checking the program only.


## Compatibility

[Format and recovery limits](FORMAT.md) · [Known limitations and verification](BENCHMARKS.md) · [License](LICENSE) · [Third-party inventory](THIRD_PARTY.md)

The writer keeps the v1 container and uses AP1 in compressed blocks. Readers limited to the 0.1.0 or 0.1.1 profile cannot read these new blocks. The new reader accepts both. A recovery operation can keep earlier complete segments when a later one is damaged. A single damaged segment may yield nothing.
