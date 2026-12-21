// One shared model, independently readable time pages. The first two fields
// hold concatenated page bodies and their offset/interval table + Pco model.
use super::*;
use pco::{
    wrapped::{ChunkDecompressor, FileCompressor, FileDecompressor},
    DeltaSpec, ModeSpec, PagingSpec,
};
#[cfg(feature = "full-fast")]
#[path = "flow_lane.rs"]
pub(crate) mod flow_lane;

pub const PAGE: usize = 4096;
pub const ENTRY: usize = 20;
pub fn write(t: &[u64], out: &mut Vec<u8>, index: &mut Vec<u8>) {
    #[cfg(feature = "ingest-trace")]
    let _guard_pco = crate::ingest_trace::enter(crate::ingest_trace::Stage::Pco);

    let lens = t.chunks(PAGE).map(|x| x.len()).collect::<Vec<_>>();
    let config = ChunkConfig::default()
        .with_compression_level(8)
        .with_paging_spec(PagingSpec::Exact(lens))
        .with_mode_spec(ModeSpec::Classic)
        .with_delta_spec(DeltaSpec::TryConsecutive(1));
    let file = FileCompressor::default();
    let mut chunk = file.chunk_compressor(t, &config).unwrap();
    let start = out.len();
    for (i, rows) in t.chunks(PAGE).enumerate() {
        chunk.write_page(i, &mut *out).unwrap();
        index.extend(rows.iter().min().unwrap().to_le_bytes());
        index.extend(rows.iter().max().unwrap().to_le_bytes());
        put(out.len() - start, index);
    }
    file.write_header(&mut *index).unwrap();
    chunk.write_meta(&mut *index).unwrap();
}
fn decoder(meta: &[u8]) -> ChunkDecompressor<u64> {
    let (file, x) = FileDecompressor::new(meta).unwrap();
    let (c, r) = file.chunk_decompressor::<u64, _>(x).unwrap();
    assert!(r.is_empty());
    c
}
fn page(c: &mut ChunkDecompressor<u64>, x: &[u8], dst: &mut [u64]) {
#[cfg(feature="ingest-trace")] let _guard_pco=crate::ingest_trace::enter(crate::ingest_trace::Stage::Pco);

    let mut p = c.page_decompressor(x, dst.len()).unwrap();
    let r = p.read(dst).unwrap();
    assert!(r.finished && r.n_processed == dst.len() && p.into_src().is_empty());
}

// Four independent reductions let the compiler schedule the min/max
// comparisons together. Keep exact extrema checks, including partial pages.
fn extrema(dst: &[u64]) -> (u64, u64) {
    let mut low = [u64::MAX; 4];
    let mut high = [0u64; 4];
    let mut pieces = dst.chunks_exact(4);
    for xs in &mut pieces {
        for j in 0..4 {
            low[j] = low[j].min(xs[j]);
            high[j] = high[j].max(xs[j]);
        }
    }
    let mut lo = *low.iter().min().unwrap();
    let mut hi = *high.iter().max().unwrap();
    for &v in pieces.remainder() {
        lo = lo.min(v);
        hi = hi.max(v);
    }
    (lo, hi)
}

pub fn restore(body: &[u8], index: &[u8], n: usize) -> Vec<u64> {
    restore_inner::<false>(body, index, n)
}
fn restore_inner<const FUSED: bool>(body: &[u8], index: &[u8], n: usize) -> Vec<u64> {
#[cfg(feature="ingest-trace")] let _guard_time=crate::ingest_trace::enter(crate::ingest_trace::Stage::Time);
    let (table, meta) = index.split_at(n.div_ceil(PAGE) * ENTRY);
    let mut c = decoder(meta);
    let mut t = vec![0; n];
    let mut a = 0;
    for (e, dst) in table.chunks_exact(ENTRY).zip(t.chunks_mut(PAGE)) {
        let end = word(&e[16..]);
        page(&mut c, &body[a..end], dst);
        if FUSED {
            let (lo, hi) = extrema(dst);
            assert_eq!(lo.to_le_bytes(), e[..8]);
            assert_eq!(hi.to_le_bytes(), e[8..16]);
        } else {
            assert_eq!(dst.iter().min().unwrap().to_le_bytes(), e[..8]);
            assert_eq!(dst.iter().max().unwrap().to_le_bytes(), e[8..16]);
        }
        a = end;
    }
    assert_eq!(a, body.len());
    t
}
pub fn restore_stage(stage: u8, body: &[u8], index: &[u8], n: usize) -> Vec<u64> {
    if stage == 23 {
        clock_model::restore(body, index, n)
    } else if cfg!(feature = "fast-restore") && matches!(stage, 15 | 26) {
        restore_inner::<true>(body, index, n)
    } else {
        restore(body, index, n)
    }
}
pub fn select<R: ChunkReader>(
    stage: u8,
    src: &R,
    start: u64,
    n: usize,
    len: usize,
    index: usize,
    q: &query::Filter,
    stats: &mut fence::Stats,
) {
    select_inner(stage, src, start, n, len, index, q, stats, |_, _| {});
}
// The checked bucket covers the entire compressed stream, including
// anything beyond the last possible matching row. Read only the prefix
// needed to reconstruct the requested ticker's price chain.
fn decode_prefix<T: pco::data_types::Number + Copy + Default>(
    part: &[u8], end: usize, count: usize,
) -> Vec<T> {
    if end == 0 {
        return Vec::new();
    }
    let mut dst = vec![T::default(); end];
    let progress = simple_decompress_into(part, &mut dst).unwrap();
    assert_eq!(progress.n_processed, end);
    assert_eq!(progress.finished, end == count);
    dst
}

// Inspect the dictionary first. Even when a stream can be skipped, its
// complete byte extent is covered by the bucket CRC before we get here.
fn stream<'a>(src: &mut &'a [u8]) -> &'a [u8] {
    let (part, rest) = src[4..].split_at(word(src));
    *src = rest;
    part
}

fn lookup_lane(
    src: &mut &[u8], qty: Option<&[u8]>, table: &[u8], n: usize, q: &query::Filter,
    whole: bool,
) -> Lane {
    let count = word(src);
    *src = &src[4..];
    if count == 0 {
        assert!(qty.unwrap_or_default().is_empty());
        return Lane::default();
    }
    let k = word(src);
    let nf = word(&src[4..]);
    assert!(count <= n && (1..=count).contains(&k) && nf <= count);
    *src = &src[8 + nf * 2..];
    let positions = stream(src);
    let tickers = take::<u64>(src, k);
    let ids = stream(src);
    let quantities = match qty {
        Some(part) => {
            assert!(part.len() > 4 && word(part) == count);
            &part[4..]
        }
        None => stream(src),
    };
    let prices = stream(src);
    if !tickers.contains(&q.symbol) {
        return Lane::default();
    }
    // A fully covered block needs no positions or timestamps. Otherwise
    // row positions remain ordered even for non-monotonic clocks.
    let (rows, end) = if whole {
        (Vec::new(), count)
    } else {
        let rows = unpack::<u16>(positions, count);
        let stop = table.chunks_exact(ENTRY).rposition(|e| {
            let lo = u64::from_le_bytes(e[..8].try_into().unwrap());
            let hi = u64::from_le_bytes(e[8..16].try_into().unwrap());
            lo < q.end && hi >= q.start
        }).map_or(0, |i| (i + 1) * PAGE);
        let end = rows.partition_point(|&pos| (pos as usize) < stop);
        (rows, end)
    };
    let mut ids = decode_prefix::<u16>(ids, end, count);
    let used = ids.iter().rposition(|&id| tickers[id as usize] == q.symbol)
        .map_or(0, |i| i + 1);
    ids.truncate(used);
    Lane {
        rows, tickers, ids,
        qty: decode_prefix(quantities, used, count),
        price: decode_prefix(prices, used, count),
        last: vec![0; k],
        ..Lane::default()
    }
}

// Full A/F output needs the actual timestamp even on fully covered pages.
// Keep one page live. Positions stay in wire order for disordered clocks.
#[cfg(feature = "full-fast")]
pub(super) fn order_matches(
    lane: &[u8], qty: Option<&[u8]>, n: usize, q: &query::Filter,
    body: &[u8], index: &[u8], clock: &mut Vec<u64>, hits: &mut Vec<(usize, u64)>,
) -> Lane {
    let (table, meta) = index.split_at(n.div_ceil(PAGE) * ENTRY);
    let mut src = lane;
    let mut a = lookup_lane(&mut src, qty, table, n, q, false);
    assert!(src.is_empty());
    hits.clear();
    let mut state = None;
    let mut loaded = None;
    for (i, &id) in a.ids.iter().enumerate() {
        let id = id as usize;
        if a.tickers[id] != q.symbol {
            continue;
        }
        // Even a skipped page contributes to this dictionary ID's price.
        let d = a.price[i];
        a.last[id] = a.last[id].wrapping_add((d >> 1) ^ 0u32.wrapping_sub(d & 1));
        a.price[i] = a.last[id];
        let row = a.rows[i] as usize;
        assert!(row < n);
        let k = row / PAGE;
        if loaded != Some(k) {
            let pos = k * ENTRY;
            let e = &table[pos..pos + ENTRY];
            let lo = u64::from_le_bytes(e[..8].try_into().unwrap());
            let hi = u64::from_le_bytes(e[8..16].try_into().unwrap());
            if lo >= q.end || hi < q.start {
                continue;
            }
            let start = if k == 0 { 0 } else { word(&table[pos-4..]) };
            let end = word(&e[16..]);
            clock.resize(PAGE.min(n-k*PAGE), 0);
            page(state.get_or_insert_with(|| decoder(meta)), &body[start..end], clock);
            assert_eq!(extrema(clock), (lo, hi));
            loaded = Some(k);
        }
        let t = clock[row % PAGE];
        if (q.start..q.end).contains(&t) {
            hits.push((i, t));
        }
    }
    a
}

// Adjacent spans need one read. For a split bucket checksum the two
// buffers in physical order and borrow directly from each, skipping gaps.
fn placed_bucket<R: ChunkReader>(
    src: &R, base: u64, (rest_at, rest_len, qty_at, qty_len): (usize, usize, usize, usize),
    validate: impl FnOnce(&[u8], &[u8]),
) -> (Bytes, Bytes) {
    let read = |at: usize, len| src.get_bytes(base.checked_add(at as u64).unwrap(), len).unwrap();
    if qty_len == 0 {
        let rest = read(rest_at, rest_len);
        validate(&rest, &[]);
        return (rest, Bytes::new());
    }
    let qty_first = qty_at < rest_at;
    let (a, na, b, nb) = if qty_first {
        (qty_at, qty_len, rest_at, rest_len)
    } else {
        (rest_at, rest_len, qty_at, qty_len)
    };
    let gap = (b - a).checked_sub(na).expect("overlapping bucket spans");
    let (first, second) = if gap == 0 {
        let mut first = read(a, na.checked_add(nb).unwrap());
        let second = first.split_off(na);
        (first, second)
    } else {
        (read(a, na), read(b, nb))
    };
    validate(&first, &second);
    if qty_first { (second, first) } else { (first, second) }
}

pub fn select_inner<R: ChunkReader>(
    stage: u8,
    src: &R,
    start: u64,
    n: usize,
    len: usize,
    index: usize,
    q: &query::Filter,
    stats: &mut fence::Stats,
    validate: impl Fn(usize, &[u8]),
) {
    select_placed(stage, src, start, n, len, index, q, stats, false, |i, data, extra| {
        assert!(extra.is_empty());
        validate(i, data);
    }, |_, _| {
        Err(std::io::Error::from(std::io::ErrorKind::InvalidData))
    })
}

pub fn select_placed<R: ChunkReader>(
    stage: u8,
    src: &R,
    start: u64,
    n: usize,
    len: usize,
    index: usize,
    q: &query::Filter,
    stats: &mut fence::Stats,
    whole: bool,
    validate: impl Fn(usize, &[u8], &[u8]),
    locate: fn(&[u8], usize) -> std::io::Result<(usize, usize, usize, usize)>,
) {
    let map = src.get_bytes(start + len as u64, index + INDEX).unwrap();
    validate(0, &map, &[]);
    let clock = if stage == 27 { index.checked_sub(INDEX).unwrap() } else { index };
    let (table, meta) = map[..clock].split_at(n.div_ceil(PAGE) * ENTRY);
    stats.timestamp_bytes += meta.len();
    let bucket = lane(q.symbol);
    let base = start + (len + index + INDEX) as u64;
    let (data, qty) = if stage == 27 {
        let layout = locate(&map[clock..], bucket).unwrap();
        let (data, qty) = placed_bucket(src, base, layout, |a, b| validate(1 + bucket, a, b));
        (data, Some(qty))
    } else {
        let sizes = &map[index..];
        let p = 4 * bucket;
        let off = sizes[..p].chunks_exact(4).map(word).sum::<usize>();
        let size = word(&sizes[p..]);
        let data = src.get_bytes(base + off as u64, size).unwrap();
        validate(1 + bucket, &data, &[]);
        (data, None)
    };
    let mut x = data.as_ref();
    let candidates = word(x);
#[cfg(feature="ingest-trace")] let _guard_scatter=crate::ingest_trace::enter(crate::ingest_trace::Stage::Scatter);
    let mut a = if matches!(stage, 26 | 27) {
        lookup_lane(&mut x, qty.as_deref(), table, n, q, whole)
    } else {
        Lane::read(&mut x, false)
    };
 #[cfg(feature="ingest-trace")] drop(_guard_scatter);
#[cfg(feature="ingest-trace")] let _guard_filter=crate::ingest_trace::enter(crate::ingest_trace::Stage::Filter);

    assert!(x.is_empty());
    stats.candidates += candidates;
    let mut decoder_state = None;
    let mut loaded = None;
    let mut t = Vec::new();
    // Rows inside one bucket remain in original order, even with nonmonotone
    // timestamps. Each intersecting page therefore needs at most one read.
    for (j, &id) in a.ids.iter().enumerate() {
        if a.tickers[id as usize] != q.symbol {
            continue;
        }
        // A price chain belongs to a single dictionary ID. Multiple IDs
        // can name the same ticker. Advance each even before the time cut.
        let delta = a.price[j];
        let prior = &mut a.last[id as usize];
        *prior = prior.wrapping_add((delta >> 1) ^ 0u32.wrapping_sub(delta & 1));
        let price = *prior;
        if whole {
            let qty = a.qty[j] as u128;
            stats.answer[0] += qty * price as u128;
            stats.answer[1] += qty * 10000;
            stats.answer[2] += 1;
            continue;
        }
        let row = a.rows[j] as usize;
        let k = row / PAGE;
        let pos = k * ENTRY;
        let e = &table[pos..pos + ENTRY];
        let lo = u64::from_le_bytes(e[..8].try_into().unwrap());
        let hi = u64::from_le_bytes(e[8..16].try_into().unwrap());
        if lo >= q.end || hi < q.start {
            continue;
        }
        if lo < q.start || hi >= q.end {
            if loaded != Some(k) {
                let begin = if k == 0 { 0 } else { word(&table[pos - 4..]) };
                let end = word(&e[16..]);
                assert!(end <= len);
                let data = src.get_bytes(start + begin as u64, end - begin).unwrap();
                validate(9 + k, &data, &[]);
                let page_rows = PAGE.min(n - k * PAGE);
                // In checked lanes the last ID is the last matching symbol.
                // Decode complete Pcodec batches through its row. The CRC
                // above always covers the complete stored timestamp page.
                let needed = if matches!(stage, 26 | 27) {
                    let last = a.rows[a.ids.len() - 1] as usize;
                    (last + 1 - k * PAGE).next_multiple_of(256).min(page_rows)
                } else {
                    page_rows
                };
                t.resize(needed, 0);
                if needed < page_rows {
                    let c = decoder_state.get_or_insert_with(|| decoder(meta));
                    let mut d = c.page_decompressor(&data[..], page_rows).unwrap();
                    let r = d.read(&mut t).unwrap();
                    assert!(!r.finished && r.n_processed == needed);
                } else if stage == 23 {
                    t = clock_model::decode_page(&data, t.len());
                } else {
                    page(
                        decoder_state.get_or_insert_with(|| decoder(meta)),
                        &data,
                        &mut t,
                    );
                }
                stats.timestamp_bytes += data.len();
                stats.timestamp_pages += 1;
                stats.timestamp_rows += t.len();
                if loaded.is_none() {
                    stats.fallback += 1;
                }
                loaded = Some(k);
            }
            if t[row % PAGE] < q.start || t[row % PAGE] >= q.end {
                continue;
            }
        }
        let qty = a.qty[j] as u128;
        stats.answer[0] += qty * price as u128;
        stats.answer[1] += qty * 10000;
        stats.answer[2] += 1;
    }
}

pub fn slim(stage: u8) -> bool {
    matches!(stage, 14 | 15 | 26)
}
pub fn paged(stage: u8) -> bool {
    matches!(stage, 12 | 15 | 23 | 26)
}
pub fn stride(stage: u8) -> usize {
    if slim(stage) {
        48
    } else {
        STRIDE
    }
}
// Store lengths of restore-only fields in a 57-byte footer. Each encoded
// field in a 65536-row batch fits u24. Refuse any excess explicitly.
pub fn shrink(entry: &mut [u8], out: &mut Vec<u8>, sizes: &[u8; 84]) {
    entry[36..44].copy_from_slice(&sizes[..8]);
    let size = 57 + sizes.chunks_exact(4).map(word).sum::<usize>();
    entry[44..48].copy_from_slice(&u32::try_from(size).unwrap().to_le_bytes());
    for size in sizes[8..].chunks_exact(4) {
        assert_eq!(size[3], 0);
        out.extend(&size[..3]);
    }
}
pub fn expand(h: &[u8], src: &[u8]) -> Vec<u8> {
    let mut lengths = h[36..44].to_vec();
    for len in src[src.len() - 57..].chunks_exact(3) {
        lengths.extend(len);
        lengths.push(0);
    }
    assert_eq!(
        lengths.chunks_exact(4).map(word).sum::<usize>() + 57,
        src.len()
    );
    lengths
}

// Arrow C Stream only. Select a ticker lane, materialize timestamps only
// for requested cells or ambiguous page boundaries. Skip quantity/price
// decompression when absent from the output projection.
#[cfg(feature = "cstream")]
pub fn project<R: ChunkReader>(
    src: &R,
    start: u64,
    e: &[u8],
    q: &query::Filter,
    columns: &[usize],
    schema: Arc<arrow::datatypes::Schema>,
) -> Option<RecordBatch> {
    let n = word(e);
    let (len, index) = (word(&e[36..]), word(&e[40..]));
    let map = src.get_bytes(start + len as u64, index + INDEX).unwrap();
    let (table, meta) = map[..index].split_at(n.div_ceil(PAGE) * ENTRY);
    let sizes = &map[index..];
    let p = 4 * lane(q.symbol);
    let at = len + index + INDEX + sizes[..p].chunks_exact(4).map(word).sum::<usize>();
    let data = src.get_bytes(start + at as u64, word(&sizes[p..])).unwrap();
    let m = word(&data);
    if m == 0 {
        return None;
    }
    let (k, nf) = (word(&data[4..]), word(&data[8..]));
    assert!(m <= n && k <= m && nf <= m);
    let flags = &data[12..12 + nf * 2];
    let mut x = &data[12 + nf * 2..];
    let rows = take::<u16>(&mut x, m);
    let tickers = take::<u64>(&mut x, k);
    if !tickers.contains(&q.symbol) {
        return None;
    }
    let ids = take::<u16>(&mut x, m);
    let mut dec = None;
    let mut loaded = None;
    let mut page_t = Vec::new();
    let mut hits = Vec::new();
    let mut ts = Vec::new();
    let need_clock = columns.contains(&0);
    for (i, &id) in ids.iter().enumerate() {
        if tickers[id as usize] != q.symbol {
            continue;
        }
        let row = rows[i] as usize;
        assert!(row < n);
        let pos = row / PAGE * ENTRY;
        let entry = &table[pos..pos + ENTRY];
        let lo = u64::from_le_bytes(entry[..8].try_into().unwrap());
        let hi = u64::from_le_bytes(entry[8..16].try_into().unwrap());
        if lo >= q.end || hi < q.start {
            continue;
        }
        if need_clock || lo < q.start || hi >= q.end {
            if loaded != Some(pos) {
                let a = if pos == 0 { 0 } else { word(&table[pos - 4..]) };
                let z = word(&entry[16..]);
                assert!(a <= z && z <= len);
                let raw = src.get_bytes(start + a as u64, z - a).unwrap();
                page_t.resize(PAGE.min(n - row / PAGE * PAGE), 0);
                page(dec.get_or_insert_with(|| decoder(meta)), &raw, &mut page_t);
                loaded = Some(pos);
            }
            let t = page_t[row % PAGE];
            if !(q.start..q.end).contains(&t) {
                continue;
            }
            if need_clock {
                ts.push(t)
            }
        }
        hits.push(i);
    }
    if hits.is_empty() {
        return None;
    }
    let mut arrays = Vec::<ArrayRef>::new();
    for col in columns {
        arrays.push(match col {
            0 => Arc::new(UInt64Array::from(std::mem::take(&mut ts))),
            1 => Arc::new(UInt64Array::from(vec![q.symbol; hits.len()])),
            2 => {
                let mut segment = x;
                let qty = take::<u32>(&mut segment, m);
                Arc::new(UInt32Array::from_iter_values(hits.iter().map(|&i| qty[i])))
            }
            3 => {
                let mut segment = &x[4 + word(x)..];
                let mut price = take::<u32>(&mut segment, m);
                let mut history = vec![0u32; k];
                for (v, &id) in price.iter_mut().zip(&ids) {
                    if tickers[id as usize] == q.symbol {
                        let prev = &mut history[id as usize];
                        *prev = prev.wrapping_add((*v >> 1) ^ 0u32.wrapping_sub(*v & 1));
                        *v = *prev;
                    }
                }
                Arc::new(UInt32Array::from_iter_values(
                    hits.iter().map(|&i| price[i]),
                ))
            }
            4 => {
                let mut f = vec![b'A'; m];
                for b in flags.chunks_exact(2) {
                    f[u16::from_le_bytes(b.try_into().unwrap()) as usize] = b'F';
                }
                Arc::new(UInt8Array::from_iter_values(hits.iter().map(|&i| f[i])))
            }
            _ => unreachable!(),
        });
    }
    Some(RecordBatch::try_new(schema, arrays).unwrap())
}

#[test]
fn bucket_crc_uses_only_selected_spans_in_file_order() {
    for (src, layout, checked) in [
        ("!RESTqty", (0, 4, 4, 3), "RESTqty"),
        ("!qtyREST", (3, 4, 0, 3), "qtyREST"),
        ("!REST---qty", (0, 4, 7, 3), "RESTqty"),
        ("!qty---REST", (6, 4, 0, 3), "qtyREST"),
        ("!REST", (0, 4, 0, 0), "REST"),
    ] {
        let file = Bytes::from_static(src.as_bytes());
        let (rest, qty) = placed_bucket(&file, 1, layout, |a,b| {
            assert_eq!([a,b].concat(), checked.as_bytes());
        });
        assert_eq!(&rest[..], b"REST");
        if layout.3 == 0 {
            assert!(qty.is_empty());
        } else {
            assert_eq!(&qty[..], b"qty");
        }
    }
}
