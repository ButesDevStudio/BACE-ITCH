// Stage 22. Two recent distinct add prices per ticker, without assuming
// an event is a bid or ask. No outside-the-lane fields or future lookups.
use super::*;

#[derive(Default, Clone, Copy)]
struct Tick {
    price: u32,
    qty: u32,
    repeated: bool,
}
#[derive(Default, Clone, Copy)]
struct History {
    recent: Tick,
    other: Tick,
    seen: bool,
    pair: bool,
}
pub struct Shadow(Vec<History>);

// Transpose signed distances ±1..99 with ±100, ±200, ... ±9900.
// On $0.0001 ITCH prices a cent is 100 units. This involution leaves
// sub-cent prices, odd tick sizes and the full u32 domain recoverable.
#[inline]
fn grid(d: u32) -> u32 {
    let sign = 0u32.wrapping_sub(d >> 31);
    let mag = (d ^ sign).wrapping_sub(sign);
    let mapped = if mag < 100 {
        mag * 100
    } else if mag < 10000 && mag % 100 == 0 {
        mag / 100
    } else {
        mag
    };
    (mapped ^ sign).wrapping_sub(sign)
}
#[inline]
fn price_code(d: u32) -> u32 {
    let d = grid(d);
    (d << 1) ^ 0u32.wrapping_sub(d >> 31)
}
#[inline]
fn swap(x: u32, a: u32, b: u32) -> u32 {
    if x == a {
        b
    } else if x == b {
        a
    } else {
        x
    }
}
impl Shadow {
    pub fn new(k: usize) -> Self {
        assert!(k <= 65536);
        Self(vec![History::default(); k])
    }
    pub fn encode(&mut self, id: usize, price: u32, qty: u32) -> (u32, u32) {
        self.step::<false>(id, price, qty)
    }
    pub fn decode(&mut self, id: usize, price: u32, qty: u32) -> (u32, u32) {
        self.step::<true>(id, price, qty)
    }
    #[inline]
    fn step<const READ: bool>(&mut self, id: usize, p: u32, q: u32) -> (u32, u32) {
        let h = &mut self.0[id];
        if !h.seen {
            h.seen = true;
            h.recent = Tick {
                price: p,
                qty: q,
                repeated: false,
            };
            return (p, q);
        }
        let last = h.recent;
        // Code zero for a repeat, one for returning to the other price.
        let alt = if h.pair {
            price_code(h.other.price.wrapping_sub(last.price))
        } else {
            1
        };
        let (price, result) = if READ {
            let v = swap(p, 1, alt);
            let next = last
                .price
                .wrapping_add(grid((v >> 1) ^ 0u32.wrapping_sub(v & 1)));
            (next, next)
        } else {
            (p, swap(price_code(p.wrapping_sub(last.price)), 1, alt))
        };
        let same = price == last.price;
        let previous = if same {
            Some(last)
        } else if h.pair && price == h.other.price {
            Some(h.other)
        } else {
            None
        };
        // Only promote a size to code zero after seeing it twice at this
        // price. Other quantities retain their frequencies and numeric scale.
        let output = match previous {
            Some(t) if t.repeated => swap(q, 0, t.qty),
            _ => q,
        };
        let qty = if READ { output } else { q };
        if !same {
            h.other = last;
            h.pair = true;
        }
        h.recent = Tick {
            price,
            qty,
            repeated: previous.is_some_and(|t| t.qty == qty),
        };
        (result, output)
    }
}

// Optional separate word0 experiment. A/F IDs form a largely increasing
// stream. Give Pcodec direct access to this subsequence rather than mixing
// its deltas with cancels and executions. For the latter, reference the
// latest add for the stock. The kind stream supplies the exact interleave.
const SPLIT: u8 = 26;
fn refs(cols: &[ArrayRef]) -> (&[u8], &[u16]) {
    (
        cols[4]
            .as_any()
            .downcast_ref::<UInt8Array>()
            .unwrap()
            .values(),
        cols[5]
            .as_any()
            .downcast_ref::<UInt16Array>()
            .unwrap()
            .values(),
    )
}
fn add(k: u8) -> bool {
    matches!(k, b'A' | b'F')
}
fn linked(k: u8) -> bool {
    matches!(k, b'C' | b'D' | b'E' | b'U' | b'X')
}
pub fn encode(b: &RecordBatch, j: usize, out: &mut Vec<u8>) {
    use pco::{standalone::simple_compress_into, ChunkConfig};
    assert_eq!(j, 7);
    let x = b
        .column(j)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap()
        .values();
    let (kind, loc) = refs(b.columns());
    if x.iter().all(|&val| val == 0) {
        out.push(11);
        return;
    }
    let cfg = ChunkConfig::default()
        .with_compression_level(8)
        .with_enable_8_bit(true);
    let count = kind.iter().filter(|&&v| add(v)).count();
    // Small groups do not justify two stream headers.
    if count < 32 || kind.len() - count < 32 {
        out.push(0);
        {
            #[cfg(feature = "ingest-trace")]
            let _guard_pco = crate::ingest_trace::enter(crate::ingest_trace::Stage::Pco);
            simple_compress_into(x.as_ref(), &cfg, out).unwrap();
        }
        return;
    }
    let mut ids = Vec::with_capacity(count);
    let mut other = Vec::with_capacity(kind.len() - count);
    let mut last = vec![0u64; 65536];
    let mut latest = 0u64;
    for (i, &value) in x.iter().enumerate() {
        let prev = &mut last[loc[i] as usize];
        if add(kind[i]) {
            ids.push(value);
            *prev = value;
            latest = value;
        } else if linked(kind[i]) {
            let d = value.wrapping_sub(if *prev == 0 { latest } else { *prev });
            other.push((d << 1) ^ 0u64.wrapping_sub(d >> 63));
        } else {
            other.push(value)
        }
    }
    out.push(SPLIT);
    let at = out.len();
    out.extend([0; 4]);
    {
        #[cfg(feature = "ingest-trace")]
        let _guard_pco = crate::ingest_trace::enter(crate::ingest_trace::Stage::Pco);
        simple_compress_into(&ids, &cfg, &mut *out).unwrap();
    }
    let len = u32::try_from(out.len() - at - 4).unwrap();
    out[at..at + 4].copy_from_slice(&len.to_le_bytes());
    {
        #[cfg(feature = "ingest-trace")]
        let _guard_pco = crate::ingest_trace::enter(crate::ingest_trace::Stage::Pco);
        simple_compress_into(&other, &cfg, out).unwrap();
    }
}

// For split references, each add consumes one ID and each remaining row
// consumes one residual. The lane decoder already counted the add rows.
// One contiguous scratch vector permits a single indexed load per event.
pub fn restore_split(x: &[u8], n: usize, previous: &[ArrayRef], count: usize) -> Vec<u64> {
#[cfg(feature="ingest-trace")] let _guard_id=crate::ingest_trace::enter(crate::ingest_trace::Stage::Id);

    if x.first() != Some(&SPLIT) {
        return decode(x, n, previous);
    }
    assert!(n <= 65536 && count <= n);
    let (kind, loc) = refs(previous);
    assert_eq!((kind.len(), loc.len()), (n, n));
    let end = 5 + u32::from_le_bytes(x[1..5].try_into().unwrap()) as usize;
    let mut values = vec![0u64; n];
    let (a, b) = values.split_at_mut(count);
    for (src, dst) in [(&x[5..end], a), (&x[end..], b)] {
#[cfg(feature="ingest-trace")] let _guard_pco=crate::ingest_trace::enter(crate::ingest_trace::Stage::Pco);
        let done = pco::standalone::simple_decompress_into(src, dst).unwrap();
        assert!(done.finished && done.n_processed == dst.len());
    }
    // One spare write-only entry allows a uniform update even on non-adds.
    // A real locate can use any u16, including zero or u16::MAX.
    let mut last = vec![0u64; 65537];
    let mut latest = 0u64;
    let mut adds = 0;
    let mut result = Vec::with_capacity(n);
    for (i, (&k, &key)) in kind.iter().zip(loc).enumerate() {
        let is_add = add(k);
        let key = key as usize;
        let stream_idx = if is_add { adds } else { count + i - adds };
        let v = values[stream_idx];
        let prior = last[key];
        let base = if prior == 0 { latest } else { prior };
        let restored = base.wrapping_add((v >> 1) ^ 0u64.wrapping_sub(v & 1));
        let update = if is_add { key } else { 65536 };
        last[update] = v;
        latest = if is_add { v } else { latest };
        adds += usize::from(is_add);
        result.push(if linked(k) { restored } else { v });
    }
    assert_eq!(adds, count);
    result
}

pub fn decode(x: &[u8], n: usize, previous: &[ArrayRef]) -> Vec<u64> {
    assert!(n <= 65536);
    let unpack = |buf: &[u8], len: usize| {
        let mut vals = vec![0u64; len];
#[cfg(feature="ingest-trace")] let _guard_pco=crate::ingest_trace::enter(crate::ingest_trace::Stage::Pco);
        let done = pco::standalone::simple_decompress_into(buf, &mut vals).unwrap();
        assert!(done.finished && done.n_processed == len);
        vals
    };
    if x == [11] {
        return vec![0; n];
    }
    if x[0] == 0 {
        return unpack(&x[1..], n);
    }
    assert_eq!(x[0], SPLIT);
    let (kind, loc) = refs(previous);
    assert_eq!(kind.len(), n);
    let count = kind.iter().filter(|&&v| add(v)).count();
    let end = 5 + u32::from_le_bytes(x[1..5].try_into().unwrap()) as usize;
    let mut ids = unpack(&x[5..end], count).into_iter();
    let mut other = unpack(&x[end..], n - count).into_iter();
    let mut last = vec![0u64; 65536];
    let mut latest = 0u64;
    let mut vals = Vec::with_capacity(n);
    for (i, &k) in kind.iter().enumerate() {
        let prev = &mut last[loc[i] as usize];
        if add(k) {
            latest = ids.next().unwrap();
            *prev = latest;
            vals.push(latest);
        } else {
            let d = other.next().unwrap();
            if linked(k) {
                let base = if *prev == 0 { latest } else { *prev };
                vals.push(base.wrapping_add((d >> 1) ^ 0u64.wrapping_sub(d & 1)));
            } else {
                vals.push(d)
            }
        }
    }
    vals
}

#[test]
fn round_trip_shadow() {
    for v in 0u32..=10001 {
        for d in [v, v.wrapping_neg()] {
            assert_eq!(grid(grid(d)), d)
        }
    }
    let mut writer = Shadow::new(3);
    let mut reader = Shadow::new(3);
    for i in 0..1024 {
        let p = [0, 100, 0, 100, 0, 100, 0, u32::MAX, 1 << 31, 7, 1 << 31][(i / 3) % 11];
        let q = [100, 100, 100, 100, 0, 0, u32::MAX, 0, 1 << 31][(i / 3) % 9];
        let (a, b) = writer.encode(i % 3, p, q);
        if i < 3 {
            assert_eq!((a, b), (p, q))
        }
        assert_eq!(reader.decode(i % 3, a, b), (p, q));
    }
}

#[test]
fn round_trip_shadow_ids() {
    for n in [8, 128] {
        let mut wire: Vec<u8> = Vec::new();
        for i in 0..n {
            let add = i % 2 == 0;
            wire.extend(if add { [0, 36, b'A'] } else { [0, 19, b'D'] });
            wire.extend([0, 7, 0, 0]);
            wire.extend(&(i as u64).to_be_bytes()[2..]);
            let id = [0, 1, u64::MAX, 1 << 63, 10, 11][i % 6];
            wire.extend(id.to_be_bytes());
            if add {
                wire.push(b'B');
                wire.extend(100u32.to_be_bytes());
                wire.extend(b"TEST    ");
                wire.extend(10000u32.to_be_bytes());
            }
        }
        let batches = input::batches(&wire, "itch", n);
        let b = &batches[0];
        let mut encoded = vec![];
        encode(b, 7, &mut encoded);
        assert_eq!(encoded[0], if n == 8 { 0 } else { SPLIT });
        let recovered = decode(&encoded, n, &b.columns()[..7]);
        assert_eq!(
            recovered.as_slice(),
            b.column(7)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .values()
                .as_ref()
        );
    }
}

// Stage 25. A backward link is legal only when a prior A/F row in the
// same block has this exact (locate, order id). A collision or a U-created
// order simply falls through to a verbatim value. No book continuity needed.
pub fn links(b: &RecordBatch, out: &mut Vec<u8>) {
    let (k, loc) = refs(b.columns());
    let ids = b
        .column(7)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap()
        .values();
    assert!(ids.len() <= 65536);
    let mut adds = Vec::new();
    let mut other = Vec::new();
    let mut distances = Vec::new();
    let mut slots = vec![u16::MAX; 65536];
    for i in 0..ids.len() {
        if !add(k[i]) && !linked(k[i]) {
            other.push(ids[i]);
            continue;
        }
        let slot = &mut slots[(ids[i].wrapping_mul(0x9e3779b97f4a7c15) >> 48) as usize];
        if add(k[i]) {
            *slot = i as u16;
            adds.push(ids[i]);
        } else {
            let p = *slot as usize;
            if p < i && ids[p] == ids[i] && loc[p] == loc[i] {
                distances.push((i - p) as u16);
            } else {
                distances.push(0);
                other.push(ids[i]);
            }
        }
    }
    out.push(27);
    for n in [adds.len(), distances.len(), other.len()] {
        put(n, out)
    }
    if !adds.is_empty() {
        pack(&adds, out)
    }
    if !distances.is_empty() {
        pack(&distances, out)
    }
    if !other.is_empty() {
        pack(&other, out)
    }
}

pub fn unlinks(mut x: &[u8], n: usize, cols: &[ArrayRef]) -> Vec<u64> {
    let (k, loc) = refs(cols);
    assert_eq!(x[0], 27);
    let (a, b, c) = (word(&x[1..]), word(&x[5..]), word(&x[9..]));
    assert!(a + b <= n && a + c <= n && n <= 65536);
    x = &x[13..];
    let mut adds = if a > 0 {
        take::<u64>(&mut x, a)
    } else {
        vec![]
    }
    .into_iter();
    let mut distances = if b > 0 {
        take::<u16>(&mut x, b)
    } else {
        vec![]
    }
    .into_iter();
    let mut other = if c > 0 {
        take::<u64>(&mut x, c)
    } else {
        vec![]
    }
    .into_iter();
    assert!(x.is_empty());
    let mut ids = Vec::with_capacity(n);
    for i in 0..n {
        let value = if add(k[i]) {
            adds.next().unwrap()
        } else {
            let d = if linked(k[i]) {
                distances.next().unwrap() as usize
            } else {
                0
            };
            if d == 0 {
                other.next().unwrap()
            } else {
                let p = i.checked_sub(d).unwrap();
                assert!(add(k[p]) && loc[p] == loc[i]);
                ids[p]
            }
        };
        ids.push(value);
    }
    assert_eq!((adds.len(), distances.len(), other.len()), (0, 0, 0));
    ids
}
