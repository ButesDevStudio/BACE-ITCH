// Single complete BCOL0001 stage-26 group inside the checked reader. This
// does not interpret the outer BACEITCH header, CRCs or terminal directory.
// Its caller validates those and converts rejected inner groups to errors.
use super::*;
#[path = "order_lane.rs"]
pub(crate) mod order_lane;
use arrow::datatypes::SchemaRef;
use std::cell::RefCell;

#[derive(Default)]
struct Scratch {
    lane: Lane,
    loc: Vec<u16>,
    kinds: Vec<u8>,
    refs: Vec<u64>,
    history: Vec<u64>,
    schema: Option<(Vec<u8>, SchemaRef)>,
}

thread_local! {
    // A scratch area belongs to one worker, never to an output batch.
    static WORK: RefCell<Scratch> = RefCell::new(Scratch::default());
}

pub fn decode(p: &[u8], n: usize) -> RecordBatch {
    WORK.with(|s| {
        let mut s = s.borrow_mut();
        let (schema, cols) = split(p, n, &mut s);
        let (headers, mut body) = cols[2].split_at(INDEX);
        let mut buckets = order_lane::Buckets::default();
        for (src, h) in buckets.lanes.iter_mut().zip(headers.chunks_exact(4)) {
            (*src, body) = body.split_at(word(h));
        }
        assert!(body.is_empty());
        decode_inner(schema, cols, buckets, n, &mut s)
    })
}

pub(crate) fn decode_placed(
    meta: &[u8],
    cols: [&[u8]; 21],
    buckets: order_lane::Buckets<'_>,
    n: usize,
) -> RecordBatch {
    assert!((1..=65536).contains(&n));
    WORK.with(|s| {
        let mut s = s.borrow_mut();
        let schema = cached_schema(meta, &mut s);
        decode_inner(schema, cols, buckets, n, &mut s)
    })
}

// Return exact borrowed column slices. j0/j1 lengths live in the directory,
// j2..20 in the block's final 57 bytes, each a little-endian 24-bit integer.
fn split<'a>(p: &'a [u8], n: usize, s: &mut Scratch) -> (SchemaRef, [&'a [u8]; 21]) {
    #[cfg(feature = "ingest-trace")]
    let _stage = crate::ingest_trace::enter(crate::ingest_trace::Stage::Metadata);

    assert!((1..=65536).contains(&n));
    assert_eq!(&p[..10], b"BCOL0001\x1a\x08");
    assert_eq!(word(&p[14..]), 1);
    let d = 18 + word(&p[10..]);
    assert!(d <= 4114);
    let meta = &p[18..d];
    let schema = cached_schema(meta, s);
    let entry = &p[d..d + 48];
    assert_eq!(word(entry), n);
    let data = &p[d + 48..];
    assert!(data.len() >= 57 && data.len() == word(&entry[44..]));
    let (mut body, sizes) = data.split_at(data.len() - 57);
    let mut cols: [&[u8]; 21] = [&[]; 21];
    for (i, col) in cols.iter_mut().enumerate() {
        let size = if i < 2 {
            word(&entry[36 + 4 * i..])
        } else {
            let j = 3 * (i - 2);
            u32::from_le_bytes([sizes[j], sizes[j + 1], sizes[j + 2], 0]) as usize
        };
        (*col, body) = body.split_at(size);
    }
    assert!(body.is_empty());
    (schema, cols)
}

fn cached_schema(meta: &[u8], s: &mut Scratch) -> SchemaRef {
    if s.schema
        .as_ref()
        .is_none_or(|(bytes, _)| bytes.as_slice() != meta)
    {
        let schema = input::schema(serde_json::from_slice(meta).unwrap());
        assert_eq!(schema.fields().len(), 21);
        assert_eq!(schema.metadata()["edges"], "[[],[]]");
        s.schema = Some((meta.to_owned(), schema));
    }
    s.schema.as_ref().unwrap().1.clone()
}

struct Rows {
    sym: Vec<u64>,
    qty: Vec<u32>,
    price: Vec<u32>,
    kind: Vec<u8>,
    locate: Vec<u16>,
    adds: usize,
}

fn scatter(cols: &[&[u8]; 21], buckets: order_lane::Buckets<'_>, n: usize, s: &mut Scratch) -> Rows {
    #[cfg(feature = "ingest-trace")]
    let _stage = crate::ingest_trace::enter(crate::ingest_trace::Stage::Scatter);

    let (mut adds, mut dict) = (0usize, 0usize);
    for src in &buckets.lanes {
        let cnt = word(src);
        if cnt > 0 {
            let keys = word(&src[4..]);
            assert!(keys > 0 && keys <= cnt && cnt <= n - adds);
            dict += keys;
            adds += cnt;
        }
    }
    // Recover true locate IDs while scattering. This avoids a second
    // indexed dictionary lookup per row during the reference merge.
    let others = n - adds;
    let mut loc = cols[5];
    refill(&mut loc, others + dict, &mut s.loc);
    assert!(loc.is_empty());
    let mut ks = cols[4];
    if others > 0 {
        refill(&mut ks, others, &mut s.kinds);
        assert!(!s.kinds.iter().copied().any(add));
    } else {
        s.kinds.clear();
    }
    assert!(ks.is_empty());
    // One safe slot for unconditional reads after the final non-add.
    s.kinds.push(0);
    s.loc.push(0);
    let mut keys = &s.loc[others..others + dict];
    let mut out = Rows {
        sym: vec![0; n],
        qty: vec![0; n],
        price: vec![0; n],
        kind: vec![0; n],
        locate: vec![0; n],
        adds,
    };
    let a = &mut s.lane;
    for (mut stream, qty) in buckets.lanes.into_iter().zip(buckets.qty) {
        a.refill_combined(&mut stream, qty);
        assert!(stream.is_empty());
        if a.rows.is_empty() {
            continue;
        }
        let (locations, tail) = keys.split_at(a.tickers.len());
        keys = tail;
        for (((&row, &id), &amount), &d) in a.rows.iter().zip(&a.ids).zip(&a.qty).zip(&a.price) {
            let i = row as usize;
            let id = id as usize;
            let prior = &mut a.last[id];
            *prior = prior.wrapping_add((d >> 1) ^ 0u32.wrapping_sub(d & 1));
            // Until merge, 0 marks a vacant slot even for a zero ticker,
            // zero price, or any of the 65536 possible locate values.
            assert_eq!(out.kind[i], 0);
            out.kind[i] = b'A';
            out.sym[i] = a.tickers[id];
            out.qty[i] = amount;
            out.price[i] = *prior;
            out.locate[i] = locations[id];
        }
        for &f in &a.f {
            out.kind[a.rows[f as usize] as usize] = b'F';
        }
    }
    assert!(keys.is_empty());
    let e = cols[3];
    let (symbols, fields) = e[4..].split_at(word(e));
    for v in [symbols, fields] {
        assert_eq!(v.len() % 10, 0);
    }
    for x in symbols.chunks_exact(10) {
        let row = u16::from_le_bytes([x[0], x[1]]) as usize;
        assert_eq!(out.kind[row], 0);
        out.sym[row] = u64::from_le_bytes(x[2..].try_into().unwrap());
    }
    for x in fields.chunks_exact(10) {
        let row = u16::from_le_bytes([x[0], x[1]]) as usize;
        assert_eq!(out.kind[row], 0);
        out.qty[row] = word(&x[2..]) as u32;
        out.price[row] = word(&x[6..]) as u32;
    }
    out
}

fn references(x: &[u8], n: usize, adds: usize, s: &mut Scratch) {
    #[cfg(feature = "ingest-trace")]
    let _stage = crate::ingest_trace::enter(crate::ingest_trace::Stage::Id);

    assert_eq!(x[0], 26);
    let (ids, rest) = x[5..].split_at(word(&x[1..]));
    s.refs.resize(n, 0);
    let (a, b) = s.refs.split_at_mut(adds);
    for (buf, dst) in [(ids, a), (rest, b)] {
        #[cfg(feature = "ingest-trace")]
        let _stage = crate::ingest_trace::enter(crate::ingest_trace::Stage::Pco);

        let d = simple_decompress_into(buf, dst).unwrap();
        assert!(d.finished && d.n_processed == dst.len());
    }
    // The compact locate stream covers every non-add and every add
    // dictionary key. Reset only the reachable prefix and one sink slot.
    let slots = usize::from(*s.loc.iter().max().unwrap()) + 2;
    s.history.clear();
    s.history.reserve_exact(slots);
    s.history.resize(slots, 0);
}

const LINKED: [bool; 256] = {
    let mut t = [false; 256];
    t[b'C' as usize] = true;
    t[b'D' as usize] = true;
    t[b'E' as usize] = true;
    t[b'U' as usize] = true;
    t[b'X' as usize] = true;
    t
};

// A single non-add cursor addresses the three compact streams. Only the
// choice of stream varies by row. The split-reference fallback and wrapping
// semantics are identical to shadow::restore_split.
fn merge<const SPLIT: bool>(out: &mut Rows, s: &mut Scratch, ids: &mut [u64]) {
    #[cfg(feature = "ingest-trace")]
    let _stage = crate::ingest_trace::enter(crate::ingest_trace::Stage::Id);

    let mut cursor = 0usize;
    let mut latest = 0u64;
    let count = out.adds;
    let n = out.kind.len();
    assert_eq!(out.locate.len(), n);
    let sink = if SPLIT {
        assert_eq!(ids.len(), n);
        s.history.len() - 1
    } else {
        0
    };
    for i in 0..n {
        let marker = out.kind[i];
        let is_add = marker != 0;
        let other = s.kinds[cursor];
        let key = if is_add { out.locate[i] } else { s.loc[cursor] };
        let kind = if is_add { marker } else { other };
        out.kind[i] = kind;
        out.locate[i] = key;
        if SPLIT {
            let key = key as usize;
            let index = if is_add { i - cursor } else { count + cursor };
            let value = s.refs[index];
            let prior = s.history[key];
            let base = if prior == 0 { latest } else { prior };
            let restored = base.wrapping_add((value >> 1) ^ 0u64.wrapping_sub(value & 1));
            s.history[if is_add { key } else { sink }] = value;
            latest = if is_add { value } else { latest };
            ids[i] = if LINKED[kind as usize] {
                restored
            } else {
                value
            };
        }
        cursor += usize::from(!is_add);
    }
    assert_eq!(cursor, n - count);
}

// All-zero streams are immutable, so multiple absent fields can safely
// share the same typed Arrow buffer. Live columns always own fresh vectors.
fn plain(x: &[u8], j: usize, n: usize) -> ArrayRef {
    #[cfg(feature = "ingest-trace")]
    let _stage = crate::ingest_trace::enter(crate::ingest_trace::Stage::Other);

    macro_rules! field {
        ($ty:ty,$array:ty) => {{
            match x[0] {
                0 => Arc::new(<$array>::from(unpack::<$ty>(&x[1..], n))) as ArrayRef,
                11 => {
                    assert_eq!(x.len(), 1);
                    // Every worker can use the same immutable zero column.
                    // Only cache full groups, so short tails never extend
                    // the lifetime of a large per-worker allocation.
                    static ZERO: std::sync::OnceLock<ArrayRef> = std::sync::OnceLock::new();
                    let build = || Arc::new(<$array>::from(vec![0 as $ty; n])) as ArrayRef;
                    if n == 65536 { ZERO.get_or_init(build).clone() } else { build() }
                }
                _ => panic!("unknown stage 26 field encoding"),
            }
        }};
    }
    match j {
        6 => field!(u16, UInt16Array),
        7..=10 => field!(u64, UInt64Array),
        11..=14 => field!(u32, UInt32Array),
        15..=20 => field!(u8, UInt8Array),
        _ => unreachable!(),
    }
}

fn decode_inner(
    schema: SchemaRef,
    cols: [&[u8]; 21],
    buckets: order_lane::Buckets<'_>,
    n: usize,
    s: &mut Scratch,
) -> RecordBatch {
    let ts = pages::restore_stage(26, cols[0], cols[1], n);
    let mut rows = scatter(&cols, buckets, n, s);
    let refs: ArrayRef = if cols[7].first() == Some(&26) {
        references(cols[7], n, rows.adds, s);
        let mut values = vec![0u64; n];
        merge::<true>(&mut rows, s, &mut values);
        Arc::new(UInt64Array::from(values))
    } else {
        merge::<false>(&mut rows, s, &mut []);
        plain(cols[7], 7, n)
    };
    #[cfg(feature = "ingest-trace")]
    let _stage = crate::ingest_trace::enter(crate::ingest_trace::Stage::Arrow);
    let mut data = Vec::<ArrayRef>::with_capacity(21);
    data.push(Arc::new(UInt64Array::from(ts)));
    data.push(Arc::new(UInt64Array::from(rows.sym)));
    data.push(Arc::new(UInt32Array::from(rows.qty)));
    data.push(Arc::new(UInt32Array::from(rows.price)));
    data.push(Arc::new(UInt8Array::from(rows.kind)));
    data.push(Arc::new(UInt16Array::from(rows.locate)));
    data.push(plain(cols[6], 6, n));
    data.push(refs);
    for (j, col) in cols.iter().enumerate().skip(8) {
        data.push(plain(col, j, n));
    }
    RecordBatch::try_new(schema, data).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compare(batch: &RecordBatch) -> (Vec<u8>, RecordBatch) {
        let n = batch.num_rows();
        let p = codec::encode(std::slice::from_ref(batch), "fusion-pco8");
        let decoded = decode(&p, n);
        let (oracle, rows) = super::super::read(Bytes::copy_from_slice(&p), None);
        assert_eq!(rows, n);
        assert_eq!(oracle.len(), 1);
        assert_eq!(&oracle[0], batch);
        assert_eq!(&decoded, batch);
        (p, decoded)
    }
    #[test]
    fn full_fast_fused_typed_and_scratch() {
        use arrow::datatypes::DataType;
        let schema = input::schema(std::collections::HashMap::from([
            ("format".into(), "itch".into()),
            ("edges".into(), "[[],[]]".into()),
        ]));
        // Include sparse exceptions, alternate F rows, same ticker across
        // locates, references before the first add, zigzag wrapping, missing
        // fields and nonzero values in *all* slots of the tagged union.
        let mut held = Vec::new();
        for (n, pattern) in [
            (65536usize, b"EXDAFDCUAF".as_slice()),
            (9, b"A"),
            (101, b"D"),
            (4097, b"AD"),
            (8, b"F"),
        ] {
            let data = schema
                .fields()
                .iter()
                .enumerate()
                .map(|(j, f)| -> ArrayRef {
                    let values = (0..n).map(|i| {
                        let k = pattern[i % pattern.len()];
                        match j {
                            0 => (i ^ 3) as u64,
                            1 => {
                                if i % 7 == 0 {
                                    0
                                } else {
                                    (i % 301) as u64
                                }
                            }
                            4 => k as u64,
                            5 => [0, u16::MAX as u64, 7, 11][i % 4],
                            7 if n == 101 => 0,
                            7 => [0, 1, u64::MAX, 1 << 63, i as u64][i % 5],
                            _ if n <= 101 => 0,
                            _ => ((i + j) as u64).wrapping_mul(0xd6e8feb86659fd93),
                        }
                    });
                    match f.data_type() {
                        DataType::UInt64 => Arc::new(UInt64Array::from_iter_values(values)),
                        DataType::UInt32 => {
                            Arc::new(UInt32Array::from_iter_values(values.map(|v| v as u32)))
                        }
                        DataType::UInt16 => {
                            Arc::new(UInt16Array::from_iter_values(values.map(|v| v as u16)))
                        }
                        DataType::UInt8 => {
                            Arc::new(UInt8Array::from_iter_values(values.map(|v| v as u8)))
                        }
                        _ => unreachable!(),
                    }
                })
                .collect();
            let b = RecordBatch::try_new(schema.clone(), data).unwrap();
            let (p, recovered) = compare(&b);
            let mut bad = p.clone();
            *bad.last_mut().unwrap() ^= 128;
            assert!(std::panic::catch_unwind(|| decode(&bad, n)).is_err());
            assert_eq!(decode(&p, n), b);
            held.push((b, recovered));
        }
        for (b, recovered) in held {
            assert_eq!(b, recovered);
        }
    }

    #[test]
    fn full_fast_wire_order() {
        let mut raw = vec![];
        for i in 0..129u64 {
            let k = if i % 2 == 0 { b'F' } else { b'D' };
            raw.extend([0, if k == b'F' { 40 } else { 19 }, k, 0, 17, 0, 0]);
            raw.extend_from_slice(&i.to_be_bytes()[2..]);
            raw.extend((i / 2).to_be_bytes());
            if k == b'F' {
                raw.push(b'B');
                raw.extend(101u32.to_be_bytes());
                raw.extend(b"TEST    ");
                raw.extend(9999u32.to_be_bytes());
                raw.extend(b"ABCD");
            }
        }
        let data = input::batches(&raw, "itch", 129);
        let (_, b) = compare(&data[0]);
        assert_eq!(input::rebuild(&b), raw);
    }
}
