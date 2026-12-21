// ITCH A/F lanes. Only the 1-second, single-stock add-order query is
// specialized here. Full decode restores original wire order and kinds.
use super::*;
use parquet::file::reader::ChunkReader;
use pco::{
    standalone::{simple_compress_into, simple_decompress_into},
    ChunkConfig,
};
use std::io::Read;

#[cfg(feature="full-fast")]
#[path="full_fast.rs"] pub mod full_fast;
#[path = "clock_model.rs"]
pub mod clock_model;
#[path = "fast.rs"]
pub mod fast;
#[path = "fence.rs"]
pub mod fence;
#[path = "pages.rs"]
pub mod pages;
#[path = "shadow.rs"]
pub mod shadow;
const K: usize = 8;
const STRIDE: usize = 120;
const INDEX: usize = 4 * K;
fn lane(s: u64) -> usize {
    (s.wrapping_mul(0x9e3779b97f4a7c15) >> 61) as usize
}
fn add(k: u8) -> bool {
    matches!(k, b'A' | b'F')
}
fn word(x: &[u8]) -> usize {
    u32::from_le_bytes(x[..4].try_into().unwrap()) as usize
}
fn put(n: usize, out: &mut Vec<u8>) {
    out.extend(u32::try_from(n).unwrap().to_le_bytes())
}
fn pack<T: pco::data_types::Number>(x: &[T], out: &mut Vec<u8>) {
    #[cfg(feature = "ingest-trace")]
    let _guard_pco = crate::ingest_trace::enter(crate::ingest_trace::Stage::Pco);

    let start = out.len();
    put(0, out);
    simple_compress_into(
        x,
        &ChunkConfig::default()
            .with_enable_8_bit(true)
            .with_compression_level(8),
        &mut *out,
    )
    .unwrap();
    let n = u32::try_from(out.len() - start - 4).unwrap();
    out[start..start + 4].copy_from_slice(&n.to_le_bytes());
}
fn unpack<T: pco::data_types::Number + Default + Copy>(x: &[u8], n: usize) -> Vec<T> {
    let mut a = vec![T::default(); n];
#[cfg(feature="ingest-trace")] let _guard_pco=crate::ingest_trace::enter(crate::ingest_trace::Stage::Pco);
    let r = simple_decompress_into(x, &mut a).unwrap();
    assert!(r.finished && r.n_processed == n);
    a
}
fn take<T: pco::data_types::Number + Default + Copy>(x: &mut &[u8], n: usize) -> Vec<T> {
    let len = word(x);
    let v = unpack(&x[4..4 + len], n);
    *x = &x[4 + len..];
    v
}
#[derive(Default)]
struct Lane {
    f: Vec<u16>,
    rows: Vec<u16>,
    tickers: Vec<u64>,
    locates: Vec<u16>,
    ids: Vec<u16>,
    qty: Vec<u32>,
    price: Vec<u32>,
    last: Vec<u32>,
}
impl Lane {
    fn transform<const READ: bool>(&mut self) {
        let mut state = shadow::Shadow::new(self.tickers.len());
        for ((&id, price), qty) in self.ids.iter().zip(&mut self.price).zip(&mut self.qty) {
            (*price, *qty) = if READ {
                state.decode(id as usize, *price, *qty)
            } else {
                state.encode(id as usize, *price, *qty)
            };
        }
    }
    fn read_stage(x: &mut &[u8], stage: u8) -> Self {
        let mut lane = Self::read(x, !matches!(stage, 17 | 22));
        if stage == 22 {
            lane.transform::<true>();
        }
        lane
    }
    fn write(&self, out: &mut Vec<u8>) {
        put(self.rows.len(), out);
        if self.rows.is_empty() {
            return;
        }
        put(self.tickers.len(), out);
        put(self.f.len(), out);
        for i in &self.f {
            out.extend(i.to_le_bytes())
        }
        pack(&self.rows, out);
        pack(&self.tickers, out);
        pack(&self.ids, out);
        pack(&self.qty, out);
        pack(&self.price, out);
    }
    fn read(x: &mut &[u8], predict: bool) -> Self {
        let n = word(x);
        *x = &x[4..];
        assert!(n <= 65536);
        if n == 0 {
            return Self::default();
        }
        let k = word(x);
        *x = &x[4..];
        assert!(k <= n);
        let nf = word(x);
        *x = &x[4..];
        assert!(nf <= n);
        let f = x[..2 * nf]
            .chunks_exact(2)
            .map(|p| u16::from_le_bytes(p.try_into().unwrap()))
            .collect();
        *x = &x[2 * nf..];
        let mut a = Self {
            f,
            rows: take(x, n),
            tickers: take(x, k),
            locates: Vec::new(),
            ids: take(x, n),
            qty: take(x, n),
            price: take(x, n),
            last: vec![0; k],
        };
        if !predict {
            return a;
        }
        for (&id, p) in a.ids.iter().zip(&mut a.price) {
            let prev = &mut a.last[id as usize];
            *p = prev.wrapping_add(((*p) >> 1) ^ 0u32.wrapping_sub(*p & 1));
            *prev = *p;
        }
        a
    }
}

// Reuse decoder scratch across all eight lanes and successive groups. The
// standalone decoder fills the entire requested slice, including when a
// previously larger allocation has been truncated.
fn refill<T: pco::data_types::Number + Default + Copy>(
    src: &mut &[u8],
    count: usize,
    dst: &mut Vec<T>,
) {
    let len = word(src);
    dst.resize(count, T::default());
#[cfg(feature="ingest-trace")] let _guard_pco=crate::ingest_trace::enter(crate::ingest_trace::Stage::Pco);
    let p = simple_decompress_into(&src[4..4 + len], dst.as_mut_slice()).unwrap();
    assert!(p.finished && p.n_processed == count);
    *src = &src[4 + len..];
}

impl Lane {
    fn refill_combined(&mut self, src: &mut &[u8], quantity: Option<&[u8]>) {
        let n = word(src);
        *src = &src[4..];
        assert!(n <= 65536);
        if n == 0 {
            self.rows.clear();
            self.tickers.clear();
            self.f.clear();
            return;
        }
        let k = word(src);
        let nf = word(&src[4..]);
        assert!(k <= n && nf <= n);
        self.f.clear();
        self.f.extend(
            src[8..8 + 2 * nf]
                .chunks_exact(2)
                .map(|x| u16::from_le_bytes(x.try_into().unwrap())),
        );
        *src = &src[8 + 2 * nf..];
        refill(src, n, &mut self.rows);
        refill(src, k, &mut self.tickers);
        refill(src, n, &mut self.ids);
        if let Some(q) = quantity {
            // In AP1 the first word is a row count. The checked placement
            // table has already bounded the compressed slice.
            assert_eq!(word(q), n);
            self.qty.resize(n, 0);
            let d = simple_decompress_into(&q[4..], &mut self.qty).unwrap();
            assert!(d.finished && d.n_processed == n);
        } else {
            refill(src, n, &mut self.qty);
        }
        refill(src, n, &mut self.price);
        self.last.clear();
        self.last.resize(k, 0);
    }
}

macro_rules! column {
    ($b:expr,$j:expr,$t:ty) => {
        $b.column($j)
            .as_any()
            .downcast_ref::<$t>()
            .unwrap()
            .values()
    };
}
// Stage 10 stores add-order locate once per ticker dictionary entry.
// Keep non-add kinds and locates in original order for exact full restore.
#[derive(Default)]
pub struct Remainder {
    kinds: Vec<u8>,
    symbols: Vec<u8>,
    fields: Vec<u8>,
    locates: Vec<u16>,
}
impl Remainder {
    pub fn write(&self, j: usize, out: &mut Vec<u8>) {
        if j == 2 {
            put(self.symbols.len(), out);
            out.extend_from_slice(&self.symbols);
            out.extend_from_slice(&self.fields);
        } else if j == 4 {
            if !self.kinds.is_empty() {
                pack(&self.kinds, out)
            }
        } else {
            assert_eq!(j, 5);
            pack(&self.locates, out)
        }
    }
}
pub fn write(b: &RecordBatch, stage: u8, out: &mut Vec<u8>, rest: &mut Remainder) {
    let index = stage >= 9;
    let compact = stage >= 10;
    let fenced = stage >= 11;
    assert!(b.num_rows() <= 65536 && b.num_columns() == 21);
    let mut lanes: [Lane; K] = Default::default();
    if fenced {
        rest.kinds.reserve(b.num_rows());
        rest.locates.reserve(b.num_rows());
        for a in &mut lanes {
            let n = b.num_rows() / K;
            a.rows.reserve(n);
            a.ids.reserve(n);
            a.qty.reserve(n);
            a.price.reserve(n);
        }
    }
    let kind = column!(b, 4, UInt8Array);
    let locate = column!(b, 5, UInt16Array);
    let sym = column!(b, 1, UInt64Array);
    let qty = column!(b, 2, UInt32Array);
    let price = column!(b, 3, UInt32Array);
    // Every cache hit checks the ticker. Stage 10 must also check locate
    // because distinct locate IDs can refer to the same ticker.
    let mut cache = vec![0u16; 65536];
    for (i, &k) in kind.iter().enumerate() {
        if !add(k) {
            if compact {
                rest.kinds.push(k);
                rest.locates.push(locate[i]);
                if fenced {
                    if sym[i] != 0 {
                        rest.symbols.extend((i as u16).to_le_bytes());
                        rest.symbols.extend(sym[i].to_le_bytes());
                    }
                    if qty[i] != 0 || price[i] != 0 {
                        rest.fields.extend((i as u16).to_le_bytes());
                        rest.fields.extend(qty[i].to_le_bytes());
                        rest.fields.extend(price[i].to_le_bytes());
                    }
                }
            }
            continue;
        }
        let ticker = sym[i];
        let a = &mut lanes[if stage == 16 { 0 } else { lane(ticker) }];
        let id = &mut cache[locate[i] as usize];
        if a.tickers.get(*id as usize) != Some(&ticker)
            || (compact && a.locates.get(*id as usize) != Some(&locate[i]))
        {
            if compact {
                a.locates.push(locate[i]);
            }
            *id = u16::try_from(a.tickers.len()).unwrap();
            a.tickers.push(ticker);
            a.last.push(0)
        }
        let prev = &mut a.last[*id as usize];
        let d = price[i].wrapping_sub(*prev);
        *prev = price[i];
        if k == b'F' {
            a.f.push(a.rows.len() as u16)
        }
        a.rows.push(i as u16);
        a.ids.push(*id);
        a.qty.push(qty[i]);
        a.price.push(if matches!(stage, 17 | 22) {
            price[i]
        } else {
            (d << 1) ^ 0u32.wrapping_sub(d >> 31)
        });
    }
    let start = out.len();
    if index {
        out.resize(start + INDEX, 0)
    }
    if fenced && !pages::paged(stage) {
        fence::write_step(
            column!(b, 0, UInt64Array),
            out,
            if stage == 14 { 256 } else { 128 },
        );
    }
    for (i, a) in lanes.iter_mut().enumerate() {
        if stage == 22 {
            a.transform::<false>();
        }
        let pos = out.len();
        a.write(out);
        if compact {
            rest.locates.extend_from_slice(&a.locates);
        }
        if index {
            let length = u32::try_from(out.len() - pos).unwrap();
            out[start + 4 * i..start + 4 * i + 4].copy_from_slice(&length.to_le_bytes());
        }
    }
}
// Even non-A/F messages can carry symbols. Keep those bytes too.
pub fn exceptions(b: &RecordBatch, out: &mut Vec<u8>) {
    let kind = column!(b, 4, UInt8Array);
    let sym = column!(b, 1, UInt64Array);
    let qty = column!(b, 2, UInt32Array);
    let price = column!(b, 3, UInt32Array);
    for (i, &k) in kind.iter().enumerate() {
        if !add(k) && (sym[i] != 0 || qty[i] != 0 || price[i] != 0) {
            out.extend((i as u16).to_le_bytes());
            out.extend(sym[i].to_le_bytes());
            out.extend(qty[i].to_le_bytes());
            out.extend(price[i].to_le_bytes());
        }
    }
}
fn lengths(entry: &[u8]) -> Vec<usize> {
    entry[36..].chunks_exact(4).map(word).collect()
}
pub fn read<R: ChunkReader>(src: R, filter: Option<&query::Filter>) -> (Vec<RecordBatch>, usize) {
#[cfg(feature="ingest-trace")] let _guard_metadata=crate::ingest_trace::enter(crate::ingest_trace::Stage::Metadata);
    let mut f = src.get_read(0).unwrap();
    let mut h = [0; 18];
    f.read_exact(&mut h).unwrap();
    assert_eq!(&h[..8], b"BCOL0001");
    assert!(matches!(h[8], 8..=19|22..=26) && h[9] == 8);
    assert!(filter.is_none_or(|q| q.itch));
    let indexed = h[8] >= 9;
    let compact = h[8] >= 10;
    let stage = h[8];
    let fenced = stage >= 11;
    let paged = pages::paged(stage);
    let slim = pages::slim(stage);
    let stride = pages::stride(stage);
    assert!(
        stage <= 11 || filter.is_none(),
        "use the typed reader for experimental queries"
    );
    let mut meta = vec![0; word(&h[10..])];
    f.read_exact(&mut meta).unwrap();
    let schema = input::schema(serde_json::from_slice(&meta).unwrap());
    assert_eq!(schema.fields().len(), 21);
    let view = Arc::new(schema.project(&[0, 1, 2, 3, 4]).unwrap());
    let mut dir = vec![0; stride * word(&h[14..])];
    f.read_exact(&mut dir).unwrap();
    let mut pos = (18 + meta.len() + dir.len()) as u64;
    let fast_restore = cfg!(feature = "fast-restore") && matches!(stage, 15 | 26);
    let mut scratch = Lane::default();
    let mut result = vec![];
    let mut rows = 0;
    for entry in dir.chunks_exact(stride) {
        let mut l = lengths(entry);
        let n = word(entry);
        let extra = if paged {
            0
        } else if stage == 14 {
            n.div_ceil(256) * 4
        } else if fenced {
            fence::bytes(n)
        } else {
            0
        };
        let start = pos;
        let total: usize = if slim { l[2] } else { l.iter().sum() };
        pos += total as u64;
        let val = |i| u64::from_le_bytes(entry[i..i + 8].try_into().unwrap());
        if let Some(q) = filter {
            if !q.overlap(val(4), val(12), val(20), val(28)) {
                continue;
            }
            let prefix = src
                .get_bytes(start, l[0] + if indexed { INDEX + extra } else { l[1] })
                .unwrap();
            let t = unpack::<u64>(&prefix[1..l[0]], n);
            let target = lane(q.symbol);
            let data = if indexed {
                let sizes = &prefix[l[0]..];
                let offset: usize = sizes[..4 * target].chunks_exact(4).map(word).sum();
                src.get_bytes(
                    start + (l[0] + INDEX + extra + offset) as u64,
                    word(&sizes[4 * target..]),
                )
                .unwrap()
            } else {
                prefix.slice(l[0]..)
            };
            let mut buf = data.as_ref();
            let mut kinds = Vec::new();
            let (mut ts, mut symbols, mut qty, mut price) = (vec![], vec![], vec![], vec![]);
            for _ in 0..if indexed { 1 } else { K } {
                let a = Lane::read(&mut buf, stage != 17);
                rows += a.rows.len();
                let base = kinds.len();
                kinds.resize(base + a.rows.len(), b'A');
                for &j in &a.f {
                    kinds[base + j as usize] = b'F'
                }
                for (&i, &id) in a.rows.iter().zip(&a.ids) {
                    ts.push(t[i as usize]);
                    symbols.push(a.tickers[id as usize]);
                }
                qty.extend(a.qty);
                price.extend(a.price);
            }
            assert!(buf.is_empty());
            result.push(
                RecordBatch::try_new(
                    view.clone(),
                    vec![
                        Arc::new(UInt64Array::from(ts)),
                        Arc::new(UInt64Array::from(symbols)),
                        Arc::new(UInt32Array::from(qty)),
                        Arc::new(UInt32Array::from(price)),
                        Arc::new(UInt8Array::from(kinds)),
                    ],
                )
                .unwrap(),
            );
        } else {
            let bytes = src.get_bytes(start, total).unwrap();
            if slim {
                let all = pages::expand(entry, &bytes);
                l = all.chunks_exact(4).map(word).collect();
            }
#[cfg(feature="ingest-trace")] let _guard_layout=crate::ingest_trace::enter(crate::ingest_trace::Stage::Layout);
            let mut timestamps = None;
            if paged {
                timestamps = Some(pages::restore_stage(
                    stage,
                    &bytes[..l[0]],
                    &bytes[l[0]..l[0] + l[1]],
                    n,
                ));
                l[0] += l[1];
                l[1] = l[2];
                l[2] = l[3];
                l[3] = 0;
            }
            let mut payload = &bytes[l[0] + if indexed { INDEX + extra } else { 0 }..l[0] + l[1]];
            let (mut sym, mut qty, mut price) = (vec![0u64; n], vec![0u32; n], vec![0u32; n]);
            let mut seen = vec![false; n];
            let mut kinds = vec![b'A'; if compact { n } else { 0 }];
            let mut ids = vec![0u16; kinds.len()];
            let mut ndict = 0;
            let mut others = n;
#[cfg(feature="ingest-trace")] let _guard_scatter=crate::ingest_trace::enter(crate::ingest_trace::Stage::Scatter);
            for k in 0..K {
                let old = payload.len();
                if fast_restore {
                    scratch.refill_combined(&mut payload, None);
                    assert_eq!(old - payload.len(), word(&bytes[l[0] + 4 * k..]));
                    let a = &mut scratch;
                    for &f in &a.f {
                        kinds[a.rows[f as usize] as usize] = b'F';
                    }
                    // Restore prices directly into final output instead of
                    // materializing the values and rereading them to scatter.
                    for (((&row, &id), &amount), &d) in
                        a.rows.iter().zip(&a.ids).zip(&a.qty).zip(&a.price)
                    {
                        let i = row as usize;
                        let id = id as usize;
                        let prev = &mut a.last[id];
                        *prev = prev.wrapping_add((d >> 1) ^ 0u32.wrapping_sub(d & 1));
                        assert!(!seen[i]);
                        seen[i] = true;
                        ids[i] = u16::try_from(ndict + id).unwrap();
                        sym[i] = a.tickers[id];
                        qty[i] = amount;
                        price[i] = *prev;
                    }
                    ndict += a.tickers.len();
                    others -= a.rows.len();
                    continue;
                }
                let a = Lane::read_stage(&mut payload, stage);
                if indexed {
                    assert_eq!(old - payload.len(), word(&bytes[l[0] + 4 * k..]));
                }
                if compact {
                    for &f in &a.f {
                        kinds[a.rows[f as usize] as usize] = b'F';
                    }
                    for (&i, &id) in a.rows.iter().zip(&a.ids) {
                        ids[i as usize] = u16::try_from(ndict + id as usize).unwrap();
                    }
                    ndict += a.tickers.len();
                    others -= a.rows.len();
                }
                for (j, &i) in a.rows.iter().enumerate() {
                    let i = i as usize;
                    assert!(!seen[i]);
                    seen[i] = true;
                    sym[i] = a.tickers[a.ids[j] as usize];
                    qty[i] = a.qty[j];
                    price[i] = a.price[j];
                }
            }
            assert!(payload.is_empty());
            if stage == 18 {
                let mut x = &bytes[l[0] + l[1]..l[0] + l[1] + l[2]];
                let sy = take::<u64>(&mut x, n);
                let qu = take::<u32>(&mut x, n);
                let pr = take::<u32>(&mut x, n);
                assert!(x.is_empty());
                for i in 0..n {
                    if !seen[i] {
                        sym[i] = sy[i];
                        qty[i] = qu[i];
                        price[i] = pr[i];
                    }
                }
            } else if fenced {
                let e = &bytes[l[0] + l[1]..l[0] + l[1] + l[2]];
                let end = 4 + word(e);
                assert_eq!((end - 4) % 10, 0);
                assert_eq!((e.len() - end) % 10, 0);
                for x in e[4..end].chunks_exact(10) {
                    let i = u16::from_le_bytes(x[..2].try_into().unwrap()) as usize;
                    assert!(!seen[i]);
                    sym[i] = u64::from_le_bytes(x[2..].try_into().unwrap());
                }
                for x in e[end..].chunks_exact(10) {
                    let i = u16::from_le_bytes(x[..2].try_into().unwrap()) as usize;
                    assert!(!seen[i]);
                    qty[i] = word(&x[2..]) as u32;
                    price[i] = word(&x[6..]) as u32;
                }
            } else {
                assert_eq!(l[2] % 18, 0);
                for e in bytes[l[0] + l[1]..l[0] + l[1] + l[2]].chunks_exact(18) {
                    let i = u16::from_le_bytes(e[..2].try_into().unwrap()) as usize;
                    assert!(!seen[i]);
                    sym[i] = u64::from_le_bytes(e[2..10].try_into().unwrap());
                    qty[i] = word(&e[10..]) as u32;
                    price[i] = word(&e[14..]) as u32;
                }
            }
            let mut at = 0;
#[cfg(feature="ingest-trace")] drop(_guard_scatter);
#[cfg(feature="ingest-trace")] let _guard_arrow=crate::ingest_trace::enter(crate::ingest_trace::Stage::Arrow);
            let mut cols = Vec::<ArrayRef>::new();
            for (j, &len) in l.iter().enumerate() {
                let x = &bytes[at..at + len];
                at += len;
                macro_rules! plain {
                    ($a:ty,$t:ty) => {{
#[cfg(feature="ingest-trace")] let _guard_other=crate::ingest_trace::enter(crate::ingest_trace::Stage::Other);
                        let v = match x[0] {
                            0 => unpack::<$t>(&x[1..], n),
                            11 => vec![0 as $t; n],
                            _ => unreachable!(),
                        };
                        Arc::new(<$a>::from(v)) as ArrayRef
                    }};
                }
                cols.push(match j {
                    7 if stage == 25 => Arc::new(UInt64Array::from(shadow::unlinks(x, n, &cols))),
                    7 if fast_restore && stage == 26 => Arc::new(UInt64Array::from(
                        shadow::restore_split(x, n, &cols, n - others),
                    )),
                    7 if matches!(stage, 24 | 26) => {
                        Arc::new(UInt64Array::from(shadow::decode(x, n, &cols)))
                    }
                    7 if stage == 19 => Arc::new(UInt64Array::from(bookcode::decode(x, n, &cols))),
                    0 if paged => Arc::new(UInt64Array::from(timestamps.take().unwrap())),
                    1 => Arc::new(UInt64Array::from(std::mem::take(&mut sym))),
                    2 => Arc::new(UInt32Array::from(std::mem::take(&mut qty))),
                    3 => Arc::new(UInt32Array::from(std::mem::take(&mut price))),
                    4 if matches!(stage, 15 | 26) => {
                        // Both streams use the same non-add cursor. Decode locate
                        // here as well, then move the completed vector at j=5.
#[cfg(feature="ingest-trace")] let _guard_kind=crate::ingest_trace::enter(crate::ingest_trace::Stage::Kind);
                        let mut xs = &bytes[at..at + l[5]];
                        let locates = take::<u16>(&mut xs, others + ndict);
                        assert!(xs.is_empty());
                        let mut ks = x;
                        if others == 0 {
                            for id in &mut ids {
                                *id = locates[*id as usize];
                            }
                        } else {
                            let rest = take::<u8>(&mut ks, others);
                            let mut cursor = 0usize;
                            for ((kind, id), &is_add) in kinds.iter_mut().zip(&mut ids).zip(&seen) {
                                // Clamp the speculative kind load for trailing
                                // adds. The value is discarded on every add.
                                let other_kind = rest[cursor.min(others - 1)];
                                let dictionary = others + *id as usize;
                                let index = if is_add { dictionary } else { cursor };
                                *id = locates[index];
                                *kind = if is_add { *kind } else { other_kind };
                                cursor += usize::from(!is_add);
                            }
                            assert_eq!(cursor, others);
                        }
                        assert!(ks.is_empty());
                        Arc::new(UInt8Array::from(std::mem::take(&mut kinds)))
                    }
                    5 if matches!(stage, 15 | 26) => {
                        Arc::new(UInt16Array::from(std::mem::take(&mut ids)))
                    }
                    4 if compact && stage != 18 => {
                        let mut x = x;
                        if others > 0 {
                            let values = take::<u8>(&mut x, others);
                            let mut rest = values.into_iter();
                            for (i, k) in kinds.iter_mut().enumerate() {
                                if !seen[i] {
                                    *k = rest.next().unwrap();
                                }
                            }
                            assert!(rest.next().is_none());
                        }
                        assert!(x.is_empty());
                        Arc::new(UInt8Array::from(std::mem::take(&mut kinds)))
                    }
                    5 if compact && stage != 18 => {
                        let mut x = x;
                        let all = take::<u16>(&mut x, others + ndict);
                        assert!(x.is_empty());
                        let (rest, dict) = all.split_at(others);
                        let mut rest = rest.iter();
                        for (i, id) in ids.iter_mut().enumerate() {
                            *id = if seen[i] {
                                dict[*id as usize]
                            } else {
                                *rest.next().unwrap()
                            };
                        }
                        assert!(rest.next().is_none());
                        Arc::new(UInt16Array::from(std::mem::take(&mut ids)))
                    }
                    _ => match schema.field(j).data_type() {
                        arrow::datatypes::DataType::UInt64 => plain!(UInt64Array, u64),
                        arrow::datatypes::DataType::UInt32 => plain!(UInt32Array, u32),
                        arrow::datatypes::DataType::UInt16 => plain!(UInt16Array, u16),
                        arrow::datatypes::DataType::UInt8 => plain!(UInt8Array, u8),
                        _ => unreachable!(),
                    },
                })
            }
            let batch = RecordBatch::try_new(schema.clone(), cols).unwrap();
            assert!(seen
                .iter()
                .zip(column!(batch, 4, UInt8Array).iter())
                .all(|(&a, &k)| a == add(k)));
            result.push(batch);
            rows += n;
        }
    }
    assert_eq!(pos, src.len());
    (result, rows)
}

// Control only. Keep the add lanes identical. Store the remaining fields
// as dense columns with literal zero slots and preserve full kind and locate.
pub fn dense_exceptions(b: &RecordBatch, out: &mut Vec<u8>) {
    let kind = column!(b, 4, UInt8Array);
    macro_rules! dense {
        ($j:expr,$t:ty) => {{
            let v: Vec<_> = column!(b, $j, $t)
                .iter()
                .zip(kind.iter())
                .map(|(&x, &k)| if add(k) { 0 } else { x })
                .collect();
            pack(&v, out);
        }};
    }
    dense!(1, UInt64Array);
    dense!(2, UInt32Array);
    dense!(3, UInt32Array);
}
