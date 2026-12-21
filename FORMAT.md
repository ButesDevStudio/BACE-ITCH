# BACE format · indexed ITCH v1

`bace convert` writes one indexed v1 segment. Compressed blocks use `fusion-pco8-ap1`. The earlier stage-26 layout is described first, followed by the placement changes below. Container integers are unsigned and little-endian. Restoration preserves the original ITCH message order, two-byte big-endian lengths and message bytes.

## Segment layout in file order

| Region | Stored bytes |
| --- | --- |
| Header · 12 B | ASCII `BACEITCH`, then version `1` (u32). |
| Data records | Each has a 24 B header followed by its payload. Blocks hold 65,536 messages except for the last. A tail of 1–7 messages stores the framed bytes literally. |
| Terminal record | Same header with zero rows, original length and original CRC. Its payload is the index below. |

The [record header](benchmarks/src/checked.rs) stores six u32 values in order. The first four give the zero-based sequence, row count, original bytes and payload bytes (16 MiB limit). The last two are CRC32C checksums over the original framed bytes and over the first 20 header bytes plus the stored payload, respectively.

## Compressed payload · 8 or more messages

1. **Prefix.** ASCII `BCOL0001`, stage `26` and Pcodec level `8` (one byte each), metadata length and group count `1` (both u32), then 35 bytes of JSON in this writer.
2. **Descriptor · 48 B.** Row count (u32), time min/max and symbol min/max (four u64), then byte lengths of the timestamp data, time map and entire group including its length table (three u32).
3. **[Group](benchmarks/src/codec.rs).** Pcodec timestamp pages of up to 4,096 rows precede a [time map](benchmarks/src/pages.rs). Each map entry stores min/max nanoseconds since midnight (u64 each) and cumulative page end (u32). Shared Pcodec metadata follows. Eight u32 lengths locate eight [ticker buckets](benchmarks/src/lanes.rs) for A/F orders. Nonempty buckets store F positions and length-prefixed Pcodec streams for row positions, tickers, ticker IDs, quantities and price deltas. Remaining streams preserve exceptions and other fields. The last 57 B hold 19 u24 stream lengths for slots 2–20.

## Index and byte cost

The [index](benchmarks/src/checked.rs) starts with **144 B per block**. Time bounds and the segment-relative body offset occupy three u64s. Four u32s give row count and the three descriptor lengths. CRC32C slots cover the map plus bucket lengths, eight buckets and up to 16 time pages. Four reserved bytes follow. Literal entries use full-range time bounds and one payload CRC.

Each run of up to 32 entries has a 20 B summary with time bounds and a CRC of its entries. The 24 B trailer stores `BTIME026`, segment bytes (u64), block count (u32) and CRC32C of all summaries plus the first 20 trailer bytes.

For `N` blocks, **framing and index** cost `60 + 168 × N + 20 × ceil(N / 32)` bytes outside payloads. Each compressed payload adds 158 B around its streams (18 + 35 + 48 + 57).

## Read paths

The [full scan](benchmarks/src/full_fast.rs) rebuilds 21 Arrow columns in input order. The [0.2.0 projected sum](benchmarks/src/projection.rs) uses the same segment and block framing. It validates the stored block and footer checksums, skips length-prefixed streams, decodes absolute A/F shares into a reusable buffer and sums in bucket order. Non-add rows normally contribute zero. Literal groups and non-add quantity or price exceptions use full decoding. This operation neither reconstructs the wire bytes nor checks the semantic contents of skipped streams. Use `verify ARCHIVE ORIGINAL` for that check.

[Lookups](benchmarks/src/pages.rs) check the selected ranges. Lookups and projected sums each accept one indexed segment. Sequential restoration accepts concatenated segments and `recover` can salvage preceding intact segments.

### Range sum and lookup bounds

The optional `sum-shares --ranges` uses the existing index. It validates the footer, locates each time map at the body offset plus timestamp bytes, verifies the map and its eight lengths, and reads the exact contiguous bucket span. It checks each bucket CRC before summing absolute A/F quantities. The reader keeps eight 32-byte length tables to overlap file reads. Literal groups use the checked literal decoder. Unread payload fields and synthetic quantities on non-add rows lie outside the range operation. The default sum and full verification remain available.

For lookups, row positions in an order bucket are sorted even if timestamps go backwards. The last intersecting page bounds the ticker-ID prefix. The last matching ID bounds the quantity and price prefixes. Each matching ID retains its own preceding price history through the start of the time window. The checksum covers the entire selected bucket.

<a id="ap1--optional-placement-in-020-dev"></a>

## AP1 · default placement in 0.2.0-rc.1

`bace place` reads one canonical indexed segment and writes a separate one. All compressed blocks use stage 27 and the trailer magic is `BTIME027`. Literal tails remain unchanged. A segment containing only literal rows retains the original profile. Existing readers of stage 26 need the original archive. The standalone converter places each block at its final offset before writing either its checksum or directory entry. It never writes an intermediate stage-26 file.

The three-byte metadata tag `AP1` replaces the canonical 35-byte JSON. The remaining 32 bytes move to the end of the time map, just before the eight bucket lengths. These are eight little-endian u32 words. Bits 0–29 hold the quantity-stream length including a four-byte row count. Bits 30–31 select the front of the bucket (0), its end (1), or the shared space immediately after the length table (2). Value 3 is invalid. Empty buckets carry a zero word. Moved streams precede the remaining bucket data in bucket order. The original bucket lengths include the quantity bytes wherever stored. Full decode restores the original field order and quantity length words.

The [planner](benchmarks/src/placement_plan.rs) enumerates subsets for the shared space on the last 16 KiB map page. For each subset a two-state dynamic program minimizes the distinct pages covering the map and quantities. The first pass reproduces the original AP1 policy, where a bucket cannot extend beyond its former last page. The second pass can trade pages between buckets while keeping the sum of their map-plus-bucket page counts at or below the first pass. Each bucket can gain at most one page. Its end stays inside its previous last page or the normal read-ahead region, whichever reaches farther. Only the chosen offsets change. The page model weights buckets equally, and real requests may favor one bucket.

The reader checks the entire selected bucket in physical order, including when it spans two disjoint ranges. It skips row positions for fully covered blocks. For partial windows it can stop decoding the final timestamp page at the 256-value Pcodec batch containing the last matching row. The checksum still covers the entire stored page. The header read overlaps the directory lookup. Even queries that match no blocks validate the file header.

The high bit of the indexed group length marks stage 27. The map checksum covers the placement words and bucket lengths. Each bucket checksum covers its two parts in file order without intervening data. The last four bytes of the 144-byte index entry hold CRC32C over all quantity streams in bucket order, including counts. The range sum checks the index, map, quantity streams and literal tails. It skips other fields. Full verification checks the stored block CRCs and reconstructed ITCH bytes.

## Reading submitted orders

`orders` uses the same indexed stage 26 or AP1 segment as `query`. It verifies the directory and reads whole compressed blocks whose inclusive timestamp extrema intersect the half-open request. It checks the sequences, payload lengths and CRC32C before decoding. It checks literal tails separately. Unselected blocks require a separate `verify` pass.

Within each selected block the release reader reconstructs only the target ticker bucket's price chains, including updates before the interval. It checks the actual ticker and timestamp for each candidate in input order. Each ticker dictionary entry maps to a locate ID. When order references are split into add and non-add streams, the index of an add in the former is its within-bucket ordinal plus the number of earlier add positions in all other buckets. The decoder needs those positions but can skip their prices and the non-add ID stream. Side, tracking and attribution fields use the original row index. The result preserves ties, duplicate orders and nonmonotonic timestamps. No index or payload fields changed.

The reader can divide a large selection into contiguous groups of matching blocks. Workers issue positional reads against the same open file. The coordinator accepts results strictly in directory order and discards the pending answer on failure. Parallel reads preserve the stored layout and checksums. Output memory grows with the number of matches.
