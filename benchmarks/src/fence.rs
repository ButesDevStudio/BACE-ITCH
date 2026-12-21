// Stage 11. Conservative time bounds, never synthetic or rounded output.
// The original nanosecond stream is still present for restore and boundaries.
use super::*;
use parquet::file::reader::ChunkReader;
use std::io::Read;

pub const STEP: usize = 128;
pub fn bytes(n: usize) -> usize {
    n.div_ceil(STEP) * 4
}

fn shift(lo: u64, hi: u64) -> u32 {
    (64 - (hi - lo).leading_zeros()).saturating_sub(16)
}
#[cfg(test)]
pub fn write(times: &[u64], out: &mut Vec<u8>) {
    write_step(times, out, STEP)
}
pub fn write_step(times: &[u64], out: &mut Vec<u8>, step: usize) {
    let lo = *times.iter().min().unwrap();
    let hi = *times.iter().max().unwrap();
    let scale = shift(lo, hi);
    for rows in times.chunks(step) {
        for x in [rows.iter().min().unwrap(), rows.iter().max().unwrap()] {
            out.extend(u16::try_from((x - lo) >> scale).unwrap().to_le_bytes());
        }
    }
}
fn bounds(x: &[u8], row: usize, lo: u64, hi: u64) -> (u64, u64) {
    let i = (row / STEP) * 4;
    let s = shift(lo, hi);
    let min = u16::from_le_bytes(x[i..i + 2].try_into().unwrap()) as u64;
    let max = u16::from_le_bytes(x[i + 2..i + 4].try_into().unwrap()) as u64;
    (
        lo + (min << s),
        (lo + (max << s)).saturating_add((1 << s) - 1).min(hi),
    )
}

#[derive(Default)]
pub struct Stats {
    pub answer: [u128; 3],
    pub blocks: usize,
    pub fallback: usize,
    pub candidates: usize,
    pub timestamp_bytes: usize,
    pub timestamp_rows: usize,
    pub timestamp_pages: usize,
}
pub fn select<R: ChunkReader>(src: R, q: &query::Filter) -> Stats {
    aggregate::<11, _>(src, q)
}

// Query-only counterfactual. None of these paths constructs projected Arrow
// batches. Direct coalesces its five contiguous streams into one request.
// Compact takes both timestamps and the bucket directory in one request.
pub fn aggregate<const STAGE: u8, R: ChunkReader>(src: R, q: &query::Filter) -> Stats {
    assert!(matches!(STAGE, 1 | 10..=26));
    assert!(q.itch && q.start <= q.end);
    let mut f = src.get_read(0).unwrap();
    let mut h = [0u8; 18];
    f.read_exact(&mut h).unwrap();
    assert_eq!(&h[..8], b"BCOL0001");
    let stage = if matches!(STAGE, 20 | 21) { 11 } else { STAGE };
    assert_eq!(h[8], stage);
    assert!(h[9] == 8 || stage == 1 && matches!(h[9], 0 | 4 | 12));
    let mut meta = vec![0; word(&h[10..])];
    f.read_exact(&mut meta).unwrap();
    assert_eq!(
        input::schema(serde_json::from_slice(&meta).unwrap())
            .fields()
            .len(),
        21
    );
    let stride = pages::stride(stage);
    let mut dir = vec![0; stride * word(&h[14..])];
    f.read_exact(&mut dir).unwrap();
    let mut off = (18 + meta.len() + dir.len()) as u64;
    let mut stats = Stats::default();
    for e in dir.chunks_exact(stride) {
        let start = off;
        off += if stride == 48 {
            word(&e[44..]) as u64
        } else {
            e[36..].chunks_exact(4).map(word).sum::<usize>() as u64
        };
        let val = |i| u64::from_le_bytes(e[i..i + 8].try_into().unwrap());
        let (lo, hi) = (val(4), val(12));
        if STAGE != 20 && !q.overlap(lo, hi, val(20), val(28)) {
            continue;
        }
        stats.blocks += 1;
        let n = word(e);
        let len = word(&e[36..]);
        if pages::paged(stage) && q.symbol != u64::MAX {
            pages::select(stage, &src, start, n, len, word(&e[40..]), q, &mut stats);
            continue;
        }
        if STAGE == 1 {
            trace::phase(trace::Phase::Read);
            let size = e[36..56].chunks_exact(4).map(word).sum();
            let bytes = src.get_bytes(start, size).unwrap();
            let mut pos = 0;
            let mut stream = |i: usize| {
                let start = pos;
                pos += word(&e[36 + 4 * i..]);
                &bytes[start..pos]
            };
            trace::phase(trace::Phase::Pcodec);
#[cfg(feature="ingest-trace")] let _guard_arrow=crate::ingest_trace::enter(crate::ingest_trace::Stage::Arrow);
            let t = unpack::<u64>(stream(0), n);
            let symbols = unpack::<u64>(stream(1), n);
            let qty = unpack::<u32>(stream(2), n);
            let price = unpack::<u32>(stream(3), n);
            let kinds = unpack::<u8>(stream(4), n);
            stats.candidates += n;
            stats.timestamp_bytes += len;
            stats.timestamp_pages += 1;
            stats.timestamp_rows += n;
#[cfg(feature="ingest-trace")] let _guard_filter=crate::ingest_trace::enter(crate::ingest_trace::Stage::Filter);
            trace::phase(trace::Phase::Filter);
            for i in 0..n {
                if (q.symbol == u64::MAX || symbols[i] == q.symbol)
                    && t[i] >= q.start
                    && t[i] < q.end
                    && add(kinds[i])
                {
                    stats.answer[0] += qty[i] as u128 * price[i] as u128;
                    stats.answer[1] += qty[i] as u128 * 10000;
                    stats.answer[2] += 1;
                }
            }
            continue;
        }
        let header = INDEX
            + match stage {
                10 => 0,
                14 => 4 * n.div_ceil(256),
                _ => bytes(n),
            };
        if matches!(STAGE, 20 | 21) || q.symbol == u64::MAX {
            let paged = pages::paged(stage);
            let idx = word(&e[40..]);
            let base = len + if paged { idx + INDEX } else { header };
            // With the short directory the A/F byte count is in the block.
            let total = if pages::slim(stage) && paged {
                let sizes = src.get_bytes(start + (len + idx) as u64, INDEX).unwrap();
                base + sizes.chunks_exact(4).map(word).sum::<usize>()
            } else {
                len + idx + if paged { word(&e[44..]) } else { 0 }
            };
            let data = src.get_bytes(start, total).unwrap();
            let times = if paged {
                pages::restore_stage(stage, &data[..len], &data[len..len + idx], n)
            } else {
                unpack::<u64>(&data[1..len], n)
            };
            stats.timestamp_bytes += len;
            stats.timestamp_pages += 1;
            stats.timestamp_rows += n;
            let mut x = &data[base..];
            for _ in 0..K {
                let a = Lane::read_stage(&mut x, stage);
                stats.candidates += a.rows.len();
                for (j, &id) in a.ids.iter().enumerate() {
                    let t = times[a.rows[j] as usize];
                    if (q.symbol == u64::MAX || a.tickers[id as usize] == q.symbol)
                        && t >= q.start
                        && t < q.end
                    {
                        let qty = a.qty[j] as u128;
                        stats.answer[0] += qty * a.price[j] as u128;
                        stats.answer[1] += qty * 10000;
                        stats.answer[2] += 1;
                    }
                }
            }
            assert!(x.is_empty());
            continue;
        }
        let loc = start + len as u64;
        let mut times = None;
        trace::phase(trace::Phase::Read);
        let map = if STAGE == 10 {
            let raw = src.get_bytes(start, len + INDEX).unwrap();
            assert_eq!(raw[0], 0);
            times = Some(unpack::<u64>(&raw[1..len], n));
            stats.timestamp_bytes += len;
            stats.timestamp_pages += 1;
            stats.timestamp_rows += n;
            raw.slice(len..)
        } else {
            src.get_bytes(loc, header).unwrap()
        };
        let p = if STAGE == 16 { 0 } else { 4 * lane(q.symbol) };
        let begin = header + map[..p].chunks_exact(4).map(word).sum::<usize>();
        let size = word(&map[p..]);
        assert!(begin + size <= word(&e[40..]));
        let bucket = src.get_bytes(loc + begin as u64, size).unwrap();
        let mut s = bucket.as_ref();
        trace::phase(trace::Phase::Pcodec);
        let a = Lane::read_stage(&mut s, stage);
        trace::phase(trace::Phase::Filter);
        assert!(s.is_empty());
        stats.candidates += a.rows.len();
        for (j, &id) in a.ids.iter().enumerate() {
            if a.tickers[id as usize] != q.symbol {
                continue;
            }
            let i = a.rows[j] as usize;
            let (low, high) = if STAGE == 10 {
                let t = times.as_ref().unwrap()[i];
                (t, t)
            } else {
                bounds(&map[INDEX..], if STAGE == 14 { i / 2 } else { i }, lo, hi)
            };
            if low >= q.end || high < q.start {
                continue;
            }
            if low < q.start || high >= q.end {
                let t = times.get_or_insert_with(|| {
                    stats.fallback += 1;
                    stats.timestamp_bytes += len;
                    stats.timestamp_pages += 1;
                    stats.timestamp_rows += n;
                    trace::phase(trace::Phase::Read);
                    let raw = src.get_bytes(start, len).unwrap();
                    trace::phase(trace::Phase::Pcodec);
                    assert_eq!(raw[0], 0);
                    unpack::<u64>(&raw[1..], n)
                });
                trace::phase(trace::Phase::Filter);
                if t[i] < q.start || t[i] >= q.end {
                    continue;
                }
            }
            let qty = a.qty[j] as u128;
            stats.answer[0] += qty * a.price[j] as u128;
            stats.answer[1] += qty * 10000;
            stats.answer[2] += 1;
        }
    }
    assert_eq!(off, src.len());
    stats
}
#[test]
fn bounds_cover_out_of_order_and_extremes() {
    for values in [
        vec![0, 2, 1, 0, u64::MAX],
        vec![u64::MAX; 257],
        (0..777).rev().map(|t| t * 90876543).collect(),
    ] {
        let lo = *values.iter().min().unwrap();
        let hi = *values.iter().max().unwrap();
        let mut x = vec![];
        write(&values, &mut x);
        for (i, t) in values.iter().enumerate() {
            let (a, b) = bounds(&x, i, lo, hi);
            assert!((a..=b).contains(t));
        }
    }
}
