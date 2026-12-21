// Stage 6 research streams. A route byte identifies each complete stream.
// No route encodes two candidates. Decode uses only the archive.
use super::*;
const DIRECT: u8 = 0;
const LAG: u8 = 1;
const SPREAD: u8 = 2;
const MID: u8 = 3;
const LAST: u8 = 4;
const SECOND: u8 = 5;
const PLANES: u8 = 6;
const VAR: u8 = 7;
const DICT: u8 = 8;
const SPARSE: u8 = 9;
const RUN: u8 = 10;
const ZERO: u8 = 11;
const SYMBOL: u8 = 12;
const Z1: u8 = 13;
const Z3: u8 = 14;
const RAW: u8 = 15;
const FAST: u8 = 16;
const MASK: u8 = 17;
const LAG_DELTA: u8 = 18;
const HIGH: u8 = 19;
const FLAT: u8 = 20;
const U32: u8 = 21;
const DELAY32: u8 = 22;
const KEY_SYMBOL: u8 = 23;
const KEY_PRICE: u8 = 24;

pub(super) const FLAGS: &[&str] = &[
    "variant",
    "sample",
    "narrow",
    "control",
    "lag",
    "spread",
    "mid",
    "last",
    "second",
    "planes",
    "varint",
    "dictionary",
    "sparse",
    "runs",
    "empty",
    "symbols",
    "mask",
    "high",
    "mixed",
    "vector",
];

fn route<T: Word>(flag: &str, j: usize, itch: bool, x: &[T], lag: bool) -> u8 {
    let quote_price = !itch && matches!(j, 2 | 3);
    let price = quote_price || (itch && j == 3);
    let cat = if itch {
        matches!(j, 1 | 4 | 5 | 15)
    } else {
        matches!(j, 1 | 7)
    };
    let receipt = !itch && j == 4;
    match flag {
        "variant" if itch => {
            // Fixed schema gate. A short zero prefix is only a hint, never
            // sufficient to omit a column. Start each predictor anew per block.
            if j >= 6 && x.iter().all(|v| (*v).into() == 0) {
                return ZERO;
            }
            match j {
                1 => SYMBOL,
                3 => LAST,
                _ => DIRECT,
            }
        }
        "lag" if receipt => LAG,
        "vector" if receipt && lag => LAG_DELTA,
        "spread" if !itch && j == 3 => SPREAD,
        "mid" if quote_price => {
            if j == 2 {
                MID
            } else {
                SPREAD
            }
        }
        "last" if price => LAST,
        "second" if j == 0 || receipt => SECOND,
        "planes" if price || j == 0 || itch && j == 7 => PLANES,
        "varint" if price || j == 0 => VAR,
        "dictionary" if cat => DICT,
        "sparse" if itch && !matches!(j, 0 | 4 | 5) => SPARSE,
        "runs" if quote_price || j == 0 || itch && j == 4 => RUN,
        "empty" if itch && x.iter().all(|v| (*v).into() == 0) => ZERO,
        "symbols" if itch && j == 1 => SYMBOL,
        "mask" if itch && matches!(j, 2 | 3) => MASK,
        "high" if itch && j == 7 => HIGH,
        "mixed" => {
            let sample = &x[..x.len().min(512)];
            let zeros = sample.iter().filter(|v| (**v).into() == 0).count();
            let changes = sample
                .windows(2)
                .filter(|v| v[0].into() != v[1].into())
                .count();
            if zeros == sample.len() && x.iter().all(|v| (*v).into() == 0) {
                return ZERO;
            }
            if receipt && lag {
                return LAG;
            }
            if itch && j == 1 && zeros > 0 {
                return SYMBOL;
            }
            if itch && matches!(j, 2 | 3) && zeros > sample.len() / 4 {
                return MASK;
            }
            if x.len() <= 8 {
                return RAW;
            }
            if changes == 0 && cat {
                return RUN;
            }
            if cat && changes < sample.len() / 8 {
                return DICT;
            }
            if quote_price && changes < sample.len() / 4 {
                return RUN;
            }
            if zeros * 10 > sample.len() * 9 {
                return Z1;
            }
            if itch && j == 4 {
                return Z3;
            }
            if changes * 4 > sample.len() * 3 && j != 0 {
                return FAST;
            }
            DIRECT
        }
        _ => DIRECT,
    }
}
fn u64col(b: &RecordBatch, j: usize) -> &[u64] {
    b.column(j)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap()
        .values()
}
fn keys(b: &RecordBatch) -> &[u16] {
    b.column(5)
        .as_any()
        .downcast_ref::<UInt16Array>()
        .unwrap()
        .values()
}
fn kinds(b: &RecordBatch) -> &[u8] {
    b.column(4)
        .as_any()
        .downcast_ref::<UInt8Array>()
        .unwrap()
        .values()
}
fn put(mut v: u64, out: &mut Vec<u8>) {
    while v >= 128 {
        out.push(v as u8 | 128);
        v >>= 7;
    }
    out.push(v as u8)
}
fn get(s: &mut &[u8]) -> u64 {
    let mut v = 0;
    for i in (0..64).step_by(7) {
        let c = s[0];
        *s = &s[1..];
        v |= ((c & 127) as u64) << i;
        if c < 128 {
            return v;
        }
    }
    panic!("bad varint")
}
fn inverse(d: u64) -> u64 {
    (d >> 1) ^ 0u64.wrapping_sub(d & 1)
}
fn add(k: u8) -> bool {
    matches!(k, b'A' | b'F')
}

// Probe repeated A/F keys using a small direct-mapped table. A collision
// evicts the previous sample and never changes the decoded data.
fn keyed<T: Word>(b: &RecordBatch, j: usize, x: &[T]) -> bool {
    let keys = keys(b);
    let events = kinds(b);
    let sides = b
        .column(15)
        .as_any()
        .downcast_ref::<UInt8Array>()
        .unwrap()
        .values();
    let mut table = [(u32::MAX, 0u64); 1024];
    let (mut bits, mut errors, mut hits) = (0, 0, 0);
    for (i, &v) in x.iter().take(2048).enumerate() {
        if !add(events[i]) {
            continue;
        }
        let key = keys[i] as u32 * 2 + u32::from(j == 3 && sides[i] == b'B');
        let slot = &mut table[(key as usize) & 1023];
        if slot.0 == key {
            hits += 1;
            let err = if j == 1 {
                v.into() ^ slot.1
            } else {
                residual(v, slot.1).into()
            };
            bits += 64 - v.into().leading_zeros();
            errors += 64 - err.leading_zeros();
        }
        *slot = (key, v.into());
    }
    hits >= 16 && errors * 4 < bits * 3
}
fn sample<T: Word>(flag: &str, b: &RecordBatch, j: usize, x: &[T], lag: bool) -> u8 {
    if b.num_columns() == 21 {
        if j >= 6 && x.iter().all(|v| (*v).into() == 0) {
            return ZERO;
        }
        if matches!(j, 1 | 3) && keyed(b, j, x) {
            return if j == 1 { KEY_SYMBOL } else { KEY_PRICE };
        }
        return DIRECT;
    }
    if matches!(j, 1 | 7) && x.iter().all(|v| (*v).into() == x[0].into()) {
        return FLAT;
    }
    if j == 4 && lag {
        if flag == "narrow"
            && x.iter()
                .zip(u64col(b, 0))
                .all(|(&v, &t)| v.into().wrapping_sub(t) <= u32::MAX as u64)
        {
            return DELAY32;
        }
        return LAG;
    }
    if flag == "narrow" && matches!(j, 5 | 6) && x.iter().all(|&v| v.into() <= u32::MAX as u64) {
        return U32;
    }
    DIRECT
}
pub(super) fn write(
    flag: &str,
    b: &RecordBatch,
    j: usize,
    m: Method,
    lag: bool,
    out: &mut Vec<u8>,
    stats: &mut Timings,
) {
    let itch = b.num_columns() == 21;
    macro_rules! write {
        ($a:ty) => {{
            let x = b.column(j).as_any().downcast_ref::<$a>().unwrap().values();
            let t = Instant::now();
            let mut tag = if matches!(flag, "sample" | "narrow") {
                sample(flag, b, j, x, lag)
            } else {
                route(flag, j, itch, x, lag)
            };
            // A/F slots may be omitted only if every absent value is exactly zero.
            if tag == MASK && x.iter().zip(kinds(b)).any(|(&v, &k)| !add(k) && v != 0) {
                tag = DIRECT;
            }
            stats.selector_ns += t.elapsed().as_nanos() as u64;
            encode_stream(tag, b, j, x, m, out, stats);
        }};
    }
    match b.column(j).data_type() {
        UInt64 => write!(UInt64Array),
        UInt32 => write!(UInt32Array),
        UInt16 => write!(UInt16Array),
        UInt8 => write!(UInt8Array),
        _ => unreachable!(),
    }
}

fn encode_stream<T: Word>(
    tag: u8,
    b: &RecordBatch,
    j: usize,
    x: &[T],
    mut m: Method,
    out: &mut Vec<u8>,
    stats: &mut Timings,
) {
    out.push(tag);
    let n = x.len();
    let w = size_of::<T>();
    let mut vals = Vec::<T>::new();
    match tag {
        FLAT => {
            out.extend(x[0].into().to_le_bytes());
            return;
        }
        U32 | DELAY32 => {
            let small: Vec<u32> = if tag == U32 {
                x.iter().map(|&v| v.into() as u32).collect()
            } else {
                x.iter()
                    .zip(u64col(b, 0))
                    .map(|(&v, &t)| v.into().wrapping_sub(t) as u32)
                    .collect()
            };
            return compress(&small, m, out, stats);
        }
        LAG => {
            vals.extend(
                x.iter()
                    .zip(u64col(b, 0))
                    .map(|(&v, &t)| T::narrow(v.into().wrapping_sub(t))),
            );
        }
        KEY_SYMBOL | KEY_PRICE => {
            vals.extend_from_slice(x);
            let side = b.column(15).as_any().downcast_ref::<UInt8Array>().unwrap();
            apply_key::<T, false>(tag, &mut vals, keys(b), kinds(b), side.values());
        }
        DIRECT | FAST => {
            if tag == FAST {
                m.level = Some(m.level.unwrap().min(4))
            }
            return compress(x, m, out, stats);
        }
        ZERO => return,
        RAW => {
            out.extend_from_slice(bytemuck::cast_slice(x));
            return;
        }
        Z1 | Z3 | PLANES => {
            let src: &[u8] = bytemuck::cast_slice(x);
            if tag == PLANES {
                let mut planes = vec![0; n * w];
                for lane in 0..w {
                    for i in 0..n {
                        planes[lane * n + i] = src[i * w + lane]
                    }
                }
                zstd::stream::copy_encode(&planes[..], out, 3).unwrap()
            } else {
                zstd::stream::copy_encode(src, out, if tag == Z1 { 1 } else { 3 }).unwrap()
            }
            return;
        }
        DICT => {
            let mut map = std::collections::HashMap::new();
            let mut table = Vec::new();
            let ids: Vec<u32> = x
                .iter()
                .map(|&v| {
                    *map.entry(v.into()).or_insert_with(|| {
                        table.push(v.into());
                        table.len() as u32 - 1
                    })
                })
                .collect();
            let base = *table.iter().min().unwrap();
            put(base, out);
            put(table.len() as u64, out);
            for v in table {
                put(v - base, out)
            }
            return compress(&ids, m, out, stats);
        }
        SPARSE => {
            let start = out.len();
            out.resize(start + n.div_ceil(8), 0);
            for (i, &v) in x.iter().enumerate() {
                if v.into() != 0 {
                    out[start + i / 8] |= 1 << (i % 8);
                    vals.push(v)
                }
            }
        }
        MASK => vals.extend(
            x.iter()
                .zip(kinds(b))
                .filter_map(|(&v, &k)| add(k).then_some(v)),
        ),
        RUN => {
            let mut i = 0;
            let mut prev = 0;
            while i < n {
                let v = x[i];
                let start = i;
                i += 1;
                while i < n && x[i].into() == v.into() {
                    i += 1
                }
                put((i - start) as u64, out);
                put(residual(v, prev).into(), out);
                prev = v.into();
            }
            return;
        }
        _ => {
            vals.reserve(n);
            let mut prev = 0u64;
            let mut speed = 0u64;
            let itch = b.num_columns() == 21;
            let mut cache = if matches!(tag, SYMBOL | LAST) {
                vec![0u64; 65536]
            } else {
                vec![]
            };
            let key = itch.then(|| keys(b));
            let kind = itch.then(|| kinds(b));
            let side = (itch && tag == LAST).then(|| {
                b.column(15)
                    .as_any()
                    .downcast_ref::<UInt8Array>()
                    .unwrap()
                    .values()
            });
            for (i, &v) in x.iter().enumerate() {
                let a: u64 = v.into();
                let r = match tag {
                    LAG | LAG_DELTA => {
                        let lag = a.wrapping_sub(u64col(b, 0)[i]);
                        let r = if tag == LAG { lag } else { residual(lag, prev) };
                        prev = lag;
                        r
                    }
                    MID => {
                        let spread = a.wrapping_sub(u64col(b, 3)[i]);
                        let mid = a.wrapping_sub(spread >> 1);
                        let r = residual(mid, prev);
                        prev = mid;
                        r
                    }
                    SPREAD => u64col(b, 2)[i].wrapping_sub(a),
                    LAST | SYMBOL => {
                        if itch && !add(kind.unwrap()[i]) {
                            a
                        } else {
                            let slot = if tag == SYMBOL {
                                key.unwrap()[i] as usize
                            } else if itch {
                                (2 * key.unwrap()[i] as usize + (side.unwrap()[i] == 66) as usize)
                                    & 65535
                            } else {
                                (u64col(b, 1)[i] >> 32) as usize & 65535
                            };
                            let old = cache[slot];
                            cache[slot] = a;
                            if tag == SYMBOL {
                                old ^ a
                            } else {
                                residual(v, old).into()
                            }
                        }
                    }
                    VAR => {
                        put(residual(v, prev).into(), out);
                        prev = a;
                        continue;
                    }
                    SECOND => {
                        let d = a.wrapping_sub(prev);
                        let r = residual(d, speed);
                        speed = d;
                        prev = a;
                        r
                    }
                    HIGH => {
                        let r = residual(a, prev);
                        prev = prev.max(a);
                        r
                    }
                    _ => unreachable!("route {tag} for {j}"),
                };
                vals.push(T::narrow(r))
            }
            if tag == VAR {
                return;
            }
        }
    }
    if !vals.is_empty() {
        compress(&vals, m, out, stats)
    }
}

// Non-add messages pass unchanged. The mask keeps prior state intact
// without a data-dependent branch. Key tables reset on each block.
fn apply_key<T: Word, const DECODE: bool>(
    tag: u8,
    x: &mut [T],
    keys: &[u16],
    events: &[u8],
    side: &[u8],
) {
    let mut cache = vec![T::default(); 65536];
    for (((v, &k), &e), &s) in x.iter_mut().zip(keys).zip(events).zip(side) {
        let slot = if tag == KEY_SYMBOL {
            k as usize
        } else {
            (k.wrapping_mul(2) | u16::from(s == b'B')) as usize
        };
        let old = cache[slot].into();
        let a = (*v).into();
        let mask = 0u64.wrapping_sub(u64::from(add(e)));
        let r = if tag == KEY_SYMBOL {
            a ^ old
        } else if DECODE {
            old.wrapping_add(inverse(a))
        } else {
            residual(*v, old).into()
        };
        let original = if DECODE { r } else { a };
        cache[slot] = T::narrow((original & mask) | (old & !mask));
        *v = T::narrow((r & mask) | (a & !mask));
    }
}
fn decode_stream<T: Word>(
    mut src: &[u8],
    n: usize,
    cols: &[Option<ArrayRef>],
    itch: bool,
    midpoint: bool,
    restore_len: usize,
) -> Vec<T> {
    let tag = src[0];
    src = &src[1..];
    trace::phase(trace::Phase::Allocate);
    let mut vals = vec![T::default(); n];
    trace::phase(trace::Phase::Materialize);
    let w = size_of::<T>();
    macro_rules! col {
        ($j:expr,$t:ty) => {
            cols[$j]
                .as_ref()
                .unwrap()
                .as_any()
                .downcast_ref::<$t>()
                .unwrap()
                .values()
        };
    }
    match tag {
        FLAT => vals.fill(T::narrow(u64::from_le_bytes(src.try_into().unwrap()))),
        U32 | DELAY32 => {
            let mut small = vec![0u32; n];
            pco_read(src, &mut small);
            if tag == U32 {
                for (v, a) in vals.iter_mut().zip(small) {
                    *v = T::narrow(a as u64)
                }
            } else {
                for ((v, a), &t) in vals.iter_mut().zip(small).zip(col!(0, UInt64Array).iter()) {
                    *v = T::narrow(t.wrapping_add(a as u64))
                }
            }
        }
        KEY_SYMBOL | KEY_PRICE => {
            pco_read(src, &mut vals);
            apply_key::<T, true>(
                tag,
                &mut vals[..restore_len],
                col!(5, UInt16Array),
                col!(4, UInt8Array),
                if tag == KEY_SYMBOL {
                    col!(4, UInt8Array)
                } else {
                    col!(15, UInt8Array)
                },
            );
        }
        ZERO => assert!(src.is_empty()),
        RAW => bytemuck::cast_slice_mut(&mut vals).copy_from_slice(src),
        Z1 | Z3 | PLANES => {
            let dst: &mut [u8] = bytemuck::cast_slice_mut(&mut vals);
            if tag == PLANES {
                let planes = zstd::bulk::decompress(src, n * w).unwrap();
                assert_eq!(planes.len(), n * w);
                for lane in 0..w {
                    for i in 0..n {
                        dst[i * w + lane] = planes[lane * n + i]
                    }
                }
            } else {
                assert_eq!(zstd::bulk::decompress_to_buffer(src, dst).unwrap(), n * w)
            }
        }
        DICT => {
            let base = get(&mut src);
            let count = get(&mut src) as usize;
            assert!(count <= n);
            let table: Vec<T> = (0..count)
                .map(|_| T::narrow(base + get(&mut src)))
                .collect();
            let mut ids = vec![0u32; n];
            pco_read(src, &mut ids);
            for (v, id) in vals.iter_mut().zip(ids) {
                *v = table[id as usize]
            }
        }
        SPARSE | MASK => {
            let bits = if tag == SPARSE {
                let (a, b) = src.split_at(n.div_ceil(8));
                src = b;
                a
            } else {
                col!(4, UInt8Array).as_ref()
            };
            let present = |i: usize| {
                if tag == MASK {
                    add(bits[i])
                } else {
                    bits[i / 8] & (1 << (i % 8)) != 0
                }
            };
            let count = (0..n).filter(|&i| present(i)).count();
            if count > 0 {
                let mut dense = vec![T::default(); count];
                pco_read(src, &mut dense);
                let mut k = 0;
                for (i, v) in vals.iter_mut().enumerate() {
                    if present(i) {
                        *v = dense[k];
                        k += 1
                    }
                }
            } else {
                assert!(src.is_empty())
            }
        }
        VAR | RUN => {
            let mut i = 0;
            let mut prev = 0u64;
            while i < n {
                let len = if tag == VAR {
                    1
                } else {
                    get(&mut src) as usize
                };
                assert!(len > 0 && len <= n - i);
                prev = prev.wrapping_add(inverse(get(&mut src)));
                vals[i..i + len].fill(T::narrow(prev));
                i += len
            }
            assert!(src.is_empty())
        }
        _ => {
            pco_read(src, &mut vals);
            let mut prev = 0u64;
            match tag {
                DIRECT | FAST => {}
                LAG | LAG_DELTA => {
                    let ticks = col!(0, UInt64Array);
                    if tag == LAG_DELTA {
                        for v in &mut vals {
                            prev = prev.wrapping_add(inverse((*v).into()));
                            *v = T::narrow(prev)
                        }
                    }
                    // Separate independent lanes from the serial sum.
                    for (v, &t) in vals.iter_mut().zip(ticks.iter()) {
                        *v = T::narrow((*v).into().wrapping_add(t))
                    }
                }
                MID => {
                    for v in &mut vals {
                        prev = prev.wrapping_add(inverse((*v).into()));
                        *v = T::narrow(prev)
                    }
                }
                SPREAD => {
                    for (v, &a) in vals.iter_mut().zip(col!(2, UInt64Array).iter()) {
                        let spread = (*v).into();
                        let ask = if midpoint {
                            a.wrapping_add(spread >> 1)
                        } else {
                            a
                        };
                        *v = T::narrow(ask.wrapping_sub(spread))
                    }
                }
                LAST | SYMBOL if itch && !trace::LEGACY.get() => {
                    trace::phase(trace::Phase::Restore);
                    apply_key::<T, true>(
                        if tag == SYMBOL { KEY_SYMBOL } else { KEY_PRICE },
                        &mut vals[..restore_len],
                        col!(5, UInt16Array),
                        col!(4, UInt8Array),
                        if tag == SYMBOL {
                            col!(4, UInt8Array)
                        } else {
                            col!(15, UInt8Array)
                        },
                    );
                    trace::phase(trace::Phase::Materialize);
                }
                LAST | SYMBOL => {
                    trace::phase(trace::Phase::Restore);
                    let mut cache = vec![0u64; 65536];
                    let symbols = (!itch).then(|| col!(1, UInt64Array));
                    let key = itch.then(|| col!(5, UInt16Array));
                    let kind = itch.then(|| col!(4, UInt8Array));
                    let side = (itch && tag == LAST).then(|| col!(15, UInt8Array));
                    for (i, v) in vals.iter_mut().enumerate() {
                        if itch && !add(kind.unwrap()[i]) {
                            continue;
                        }
                        let slot = if tag == SYMBOL {
                            key.unwrap()[i] as usize
                        } else if itch {
                            (2 * key.unwrap()[i] as usize + (side.unwrap()[i] == 66) as usize)
                                & 65535
                        } else {
                            (symbols.unwrap()[i] >> 32) as usize & 65535
                        };
                        let old = cache[slot];
                        *v = T::narrow(if tag == SYMBOL {
                            old ^ (*v).into()
                        } else {
                            old.wrapping_add(inverse((*v).into()))
                        });
                        cache[slot] = (*v).into();
                    }
                    trace::phase(trace::Phase::Materialize);
                }
                SECOND => {
                    let mut d = 0u64;
                    for v in &mut vals {
                        d = d.wrapping_add(inverse((*v).into()));
                        prev = prev.wrapping_add(d);
                        *v = T::narrow(prev)
                    }
                }
                HIGH => {
                    for v in &mut vals {
                        let a = prev.wrapping_add(inverse((*v).into()));
                        prev = prev.max(a);
                        *v = T::narrow(a)
                    }
                }
                _ => panic!("invalid stream"),
            }
        }
    }
    vals
}
fn pco_read<T: Word>(src: &[u8], out: &mut [T]) {
    trace::phase(trace::Phase::Pcodec);
    let r = simple_decompress_into(src, out).unwrap();
    trace::phase(trace::Phase::Materialize);
    assert!(r.finished && r.n_processed == out.len());
}
pub(super) fn group<R: ChunkReader>(
    src: &R,
    offset: &mut u64,
    entry: &[u8],
    n: usize,
    schema: &Arc<arrow::datatypes::Schema>,
    view: &Arc<arrow::datatypes::Schema>,
    trim: Option<&query::Filter>,
) -> RecordBatch {
    let count = schema.fields().len();
    let itch = count == 21;
    let projected = view.fields().len();
    let mut restore_len = n;
    let mut slices: Vec<Bytes> = Vec::with_capacity(count);
    for l in entry[36..].chunks_exact(4) {
        let size = u32::from_le_bytes(l.try_into().unwrap()) as usize;
        let j = slices.len();
        // These tags are in the already-requested columns. A direct stream
        // has no predictor dependency, even in an adaptive archive.
        let required = j < projected
            || itch
                && match j {
                    5 => {
                        matches!(slices[1][0], SYMBOL | KEY_SYMBOL)
                            || matches!(slices[3][0], LAST | KEY_PRICE)
                    }
                    15 => matches!(slices[3][0], LAST | KEY_PRICE),
                    _ => false,
                };
        slices.push(if required {
            src.get_bytes(*offset, size).unwrap()
        } else {
            Bytes::new()
        });
        *offset += size as u64;
    }
    let mut cols: Vec<Option<ArrayRef>> = vec![None; count];
    let midpoint = !itch && slices[2][0] == MID;
    // Decode predictors' dependencies before their residuals.
    let order = if itch {
        &[
            0usize, 4, 5, 15, 1, 2, 3, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16, 17, 18, 19, 20,
        ][..]
    } else {
        &[0, 1, 2, 3, 4, 5, 6, 7][..]
    };
    for &j in order {
        if slices[j].is_empty() {
            continue;
        }
        if midpoint && j == 3 {
            let mid = cols[2]
                .as_ref()
                .unwrap()
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            let mut bid = vec![0u64; n];
            pco_read(&slices[3][1..], &mut bid);
            let mut ask = Vec::with_capacity(n);
            for (&center, s) in mid.values().iter().zip(&mut bid) {
                let a = center.wrapping_add(*s >> 1);
                ask.push(a);
                *s = a.wrapping_sub(*s);
            }
            cols[2] = Some(Arc::new(UInt64Array::from(ask)));
            cols[3] = Some(Arc::new(UInt64Array::from(bid)));
            continue;
        }
        macro_rules! read {
            ($t:ty,$u:ty) => {
                Arc::new(<$t>::from(decode_stream::<$u>(
                    &slices[j],
                    n,
                    &cols,
                    itch,
                    midpoint,
                    restore_len,
                ))) as ArrayRef
            };
        }
        cols[j] = Some(match schema.field(j).data_type() {
            UInt64 => read!(UInt64Array, u64),
            UInt32 => read!(UInt32Array, u32),
            UInt16 => read!(UInt16Array, u16),
            UInt8 => read!(UInt8Array, u8),
            _ => unreachable!(),
        });
        if j == 0 {
            if let Some(q) = trim {
                restore_len = q.prefix(cols[0].as_ref().unwrap());
            }
        }
    }
    RecordBatch::try_new(
        view.clone(),
        cols.into_iter()
            .take(projected)
            .map(|c| {
                let a = c.unwrap();
                if restore_len < n {
                    a.slice(0, restore_len)
                } else {
                    a
                }
            })
            .collect(),
    )
    .unwrap()
}
