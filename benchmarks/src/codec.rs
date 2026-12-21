// Experimental column directory. Shared by every non-Parquet method.
// Inputs are trusted artifacts generated in this run, never external archives.
use super::*;
#[path = "experiments.rs"]
mod experiments;
#[path = "packed_words.rs"]
mod packed_words;
use arrow::datatypes::DataType::*;
use parquet::file::reader::ChunkReader;
use pco::{
    standalone::{simple_compress_into, simple_decompress_into},
    ChunkConfig,
};
use std::io::Read;

#[derive(Clone, Copy)]
struct Method {
    stage: u8,
    level: Option<usize>,
}
impl Method {
    fn parse(name: &str) -> Self {
        let (a, b) = name.split_once('-').unwrap();
        let stage = match a {
            "raw" => 1,
            "lanes" if b == "pco8" => 8,
            "indexed" if b == "pco8" => 9,
            "compact" if b == "pco8" => 10,
            "fence" if b == "pco8" => 11,
            "pages" => 12,
            "fast" => 13,
            "slim" => 14,
            "combined" => 15,
            "ungrouped" => 16,
            "nopredict" => 17,
            "dense" => 18,
            "state" => 19,
            "shadow" => 22,
            "clock" => 23,
            "splitid" => 24,
            "link" => 25,
            "fusion" => 26,
            "predict" => 2,
            "pack" if b == "zstd" => 3,
            "adaptive" if b.starts_with("pco") => 4,
            "oracle" if b.starts_with("pco") => 5,
            flag if experiments::FLAGS.contains(&flag) && b.starts_with("pco") => 6,
            _ => panic!("unknown stage"),
        };
        let level = if b == "zstd" {
            None
        } else {
            Some(b.strip_prefix("pco").unwrap().parse().unwrap())
        };
        Self { stage, level }
    }
}
trait Word: pco::data_types::Number + bytemuck::Pod + Default + Copy + Into<u64> {
    fn narrow(v: u64) -> Self;
}
macro_rules! words{($($ty:ty),*)=>{$(impl Word for $ty{fn narrow(v:u64)->Self{v as Self}})*}}
words!(u8, u16, u32, u64);
fn residual<T: Word>(x: T, prev: u64) -> T {
    let d = x.into().wrapping_sub(prev);
    let bits = size_of::<T>() * 8;
    T::narrow((d << 1) ^ 0u64.wrapping_sub((d >> (bits - 1)) & 1))
}
// Same 32-value grouping as engine/store.rs. Residuals have already
// been formed, so don't apply the store codec's predictor a second time.
fn pack<T: Word>(src: &[T]) -> Vec<u8> {
    let mut out = Vec::with_capacity(size_of_val(src));
    for group in src.chunks(32) {
        let w = 64
            - group
                .iter()
                .fold(0u64, |a, &v| a | v.into())
                .leading_zeros();
        out.push(w as u8);
        packed_words::append(group, w, &mut out);
    }
    out
}
fn unpack<T: Word>(mut src: &[u8], dst: &mut [T]) {
    for group in dst.chunks_mut(32) {
        let w = src[0] as usize;
        src = &src[1..];
        assert!(w <= 8 * size_of::<T>());
        let (mut pending, mut bits) = (0u128, 0);
        for v in group {
            while bits < w {
                pending |= (src[0] as u128) << bits;
                src = &src[1..];
                bits += 8;
            }
            *v = T::narrow((pending & ((1u128 << w) - 1)) as u64);
            pending >>= w;
            bits -= w;
        }
        assert_eq!(pending, 0);
    }
    assert!(src.is_empty())
}
fn compress<T: Word>(values: &[T], m: Method, dst: &mut Vec<u8>, stats: &mut Timings) {
    if let Some(l) = m.level {
        let cfg = ChunkConfig::default()
            .with_compression_level(l)
            .with_enable_8_bit(true);
        let start = Instant::now();
        simple_compress_into(values, &cfg, dst).unwrap();
        stats.pco_ns += start.elapsed().as_nanos() as u64;
        stats.calls += 1;
    } else {
        zstd::stream::copy_encode(bytemuck::cast_slice(values), dst, 3).unwrap();
    }
}
fn expand<T: Word>(src: &[u8], m: Method, values: &mut [T]) {
    if m.level.is_some() {
        #[cfg(feature="ingest-trace")]
        let _pco = crate::ingest_trace::enter(crate::ingest_trace::Stage::Pco);
        let r = simple_decompress_into(src, values).unwrap();
        assert!(r.finished && r.n_processed == values.len());
    } else {
        let n = size_of_val(values);
        let dst: &mut [u8] = bytemuck::cast_slice_mut(values);
        assert_eq!(zstd::bulk::decompress_to_buffer(src, dst).unwrap(), n);
    }
}
fn encode_field<T: Word>(x: &[T], m: Method, delta: bool, out: &mut Vec<u8>, stats: &mut Timings) {
    let tmp: Vec<T>;
    let vals = if m.stage >= 2 && delta {
        let mut prev = 0;
        tmp = x
            .iter()
            .map(|&v| {
                let r = residual(v, prev);
                prev = v.into();
                r
            })
            .collect();
        &tmp[..]
    } else {
        x
    };
    if m.stage == 3 {
        let packed = pack(vals);
        out.extend((packed.len() as u32).to_le_bytes());
        compress(&packed, m, out, stats)
    } else {
        compress(vals, m, out, stats)
    }
}
fn decode_field<T: Word>(src: &[u8], n: usize, m: Method, delta: bool) -> Vec<T> {
    trace::phase(trace::Phase::Allocate);
    let mut v = vec![T::default(); n];
    trace::phase(trace::Phase::Pcodec);
    if m.stage == 3 {
        let len = u32::from_le_bytes(src[..4].try_into().unwrap()) as usize;
        assert!(len <= n * size_of::<T>() + n.div_ceil(32));
        let mut bytes = vec![0u8; len];
        expand(&src[4..], m, &mut bytes);
        unpack(&bytes, &mut v);
    } else {
        expand(src, m, &mut v)
    }
    trace::phase(trace::Phase::Materialize);
    if m.stage >= 2 && delta {
        let mut prev = 0u64;
        for item in &mut v {
            let d = (*item).into();
            prev = prev.wrapping_add((d >> 1) ^ 0u64.wrapping_sub(d & 1));
            *item = T::narrow(prev);
        }
    }
    v
}
fn predict(col: &str) -> bool {
    matches!(
        col,
        "exchange_us"
            | "receipt_us"
            | "ns_since_midnight"
            | "ask_1e8"
            | "bid_1e8"
            | "add_price_1e4"
            | "word0"
            | "tracking"
    )
}
#[derive(Default)]
pub struct Timings {
    pub selector_ns: u64,
    pub pco_ns: u64,
    pub calls: usize,
}

// Estimate receipt delta vs delay delta using up to 512 adjacent pairs.
// Require a margin for the extra predictor work. All arithmetic is modular,
// matching the lossless residual transform even at the u64 boundary.
fn prefer_delay(exchange: &[u64], receipt: &[u64]) -> bool {
    let n = receipt.len().min(513);
    if n < 33 || exchange.len() != receipt.len() {
        return false;
    }
    let mut raw = 0;
    let mut lag = 0;
    for i in 1..n {
        let dt = exchange[i].wrapping_sub(exchange[i - 1]);
        let dr = receipt[i].wrapping_sub(receipt[i - 1]);
        raw += 64 - residual(dr, 0).leading_zeros();
        lag += 64 - residual(dr, dt).leading_zeros();
    }
    lag * 10 < raw * 9
}

fn choose(b: &RecordBatch) -> Option<usize> {
    // The current predictor only improved the paired clocks. Keep other
    // fields direct until independent evidence supports their transforms.
    let schema = b.schema();
    if schema.field(0).name() != "exchange_us" {
        return None;
    }
    let j = schema.index_of("receipt_us").ok()?;
    let exchange = b.column(0).as_any().downcast_ref::<UInt64Array>()?;
    let receipt = b.column(j).as_any().downcast_ref::<UInt64Array>()?;
    (exchange.null_count() == 0
        && receipt.null_count() == 0
        && prefer_delay(exchange.values(), receipt.values()))
    .then_some(j)
}

const PREDICTED: u32 = 1 << 31;
pub fn encode(data: &[RecordBatch], name: &str) -> Vec<u8> {
    encode_timed(data, name, &mut Timings::default())
}
pub fn encode_timed(data: &[RecordBatch], name: &str, stats: &mut Timings) -> Vec<u8> {
    let m = Method::parse(name);
    // Oracle and cheap selector share a wire representation.
    let flag_name = name.split_once('-').unwrap().0;
    let oracle = m.stage == 5;
    let m = if oracle { Method { stage: 4, ..m } } else { m };
    let schema = data[0].schema();
    let meta =
        serde_json::to_vec(&std::collections::BTreeMap::from_iter(schema.metadata())).unwrap();
    let mut out = b"BCOL0001".to_vec();
    out.push(m.stage);
    out.push(m.level.map_or(255, |l| l as u8));
    out.extend((meta.len() as u32).to_le_bytes());
    out.extend((data.len() as u32).to_le_bytes());
    out.extend(meta);
    let mut i = out.len();
    let stride = if lanes::pages::slim(m.stage) {
        48
    } else {
        36 + 4 * schema.fields().len()
    };
    out.resize(i + data.len() * stride, 0);
    for b in data {
        let n = b.num_rows();
        out[i..i + 4].copy_from_slice(&(n as u32).to_le_bytes());
        i += 4;
        for col in 0..2 {
            let a = b
                .column(col)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .values();
            for v in [a.iter().min().unwrap(), a.iter().max().unwrap()] {
                out[i..i + 8].copy_from_slice(&v.to_le_bytes());
                i += 8;
            }
        }
        if m.stage >= 12 {
            assert_eq!(m.level, Some(8));
            assert_eq!(b.num_columns(), 21);
            let mut sizes = [0u8; 84];
            let mut temp = Vec::new();
            let mut rest = lanes::Remainder::default();
            let paged = lanes::pages::paged(m.stage);
            for j in 0..21 {
                let at = out.len();
                match j {
                    0 if m.stage == 23 => lanes::clock_model::write(
                        b.column(0)
                            .as_any()
                            .downcast_ref::<UInt64Array>()
                            .unwrap()
                            .values(),
                        &mut out,
                        &mut temp,
                    ),
                    0 if paged => lanes::pages::write(
                        b.column(0)
                            .as_any()
                            .downcast_ref::<UInt64Array>()
                            .unwrap()
                            .values(),
                        &mut out,
                        &mut temp,
                    ),
                    1 if paged => out.extend_from_slice(&temp),
                    1 => lanes::write(b, m.stage, &mut out, &mut rest),
                    2 if paged => lanes::write(b, m.stage, &mut out, &mut rest),
                    2 if m.stage == 18 => lanes::dense_exceptions(b, &mut out),
                    2 => rest.write(2, &mut out),
                    3 if paged => rest.write(2, &mut out),
                    3 => {}
                    4 | 5 if m.stage != 18 => rest.write(j, &mut out),
                    7 if m.stage == 25 => lanes::shadow::links(b, &mut out),
                    7 if matches!(m.stage, 24 | 26) => lanes::shadow::encode(b, 7, &mut out),
                    7 if m.stage == 19 => bookcode::encode(b, 7, &mut out),
                    6..=20 if matches!(m.stage, 13 | 15 | 26) => lanes::fast::write(b, j, &mut out),
                    _ => experiments::write(
                        if m.stage == 18 { "control" } else { "variant" },
                        b,
                        j,
                        m,
                        false,
                        &mut out,
                        stats,
                    ),
                }
                sizes[4 * j..4 * j + 4]
                    .copy_from_slice(&u32::try_from(out.len() - at).unwrap().to_le_bytes())
            }
            if stride == 48 {
                let mut entry = [0; 48];
                lanes::pages::shrink(&mut entry, &mut out, &sizes);
                out[i..i + 12].copy_from_slice(&entry[36..]);
            } else {
                out[i..i + 84].copy_from_slice(&sizes);
            }
            i += stride - 36;
            continue;
        }
        let selected = if m.stage == 4 && !oracle
            || matches!(flag_name, "mixed" | "vector" | "sample" | "narrow")
        {
            let start = Instant::now();
            let selected = choose(b);
            stats.selector_ns += start.elapsed().as_nanos() as u64;
            selected
        } else {
            None
        };
        let mut rest = lanes::Remainder::default();
        for (j, c) in b.columns().iter().enumerate() {
            let at = out.len();
            if matches!(m.stage, 6 | 8..=11) {
                match (m.stage, j) {
                    (8..=11, 1) => lanes::write(b, m.stage, &mut out, &mut rest),
                    (10 | 11, 4 | 5) | (11, 2) => rest.write(j, &mut out),
                    (8..=11, 2) => lanes::exceptions(b, &mut out),
                    (8..=11, 3) => {}
                    (8..=11, _) => experiments::write("variant", b, j, m, false, &mut out, stats),
                    _ => {
                        experiments::write(flag_name, b, j, m, selected == Some(j), &mut out, stats)
                    }
                }
                let len = u32::try_from(out.len() - at).unwrap();
                out[i..i + 4].copy_from_slice(&len.to_le_bytes());
                i += 4;
                continue;
            }
            let mut encode_one = |m: Method, out: &mut Vec<u8>| {
                let d = predict(schema.field(j).name());
                if m.stage >= 2 && schema.field(j).name() == "receipt_us" {
                    let exchange = b.column(0).as_any().downcast_ref::<UInt64Array>().unwrap();
                    let receipt = c.as_any().downcast_ref::<UInt64Array>().unwrap();
                    let lag: Vec<u64> = receipt
                        .values()
                        .iter()
                        .zip(exchange.values().iter())
                        .map(|(&r, &t)| r.wrapping_sub(t))
                        .collect();
                    encode_field(&lag, m, d, out, stats);
                } else {
                    macro_rules! enc {
                        ($t:ty) => {
                            encode_field(
                                c.as_any().downcast_ref::<$t>().unwrap().values().as_ref(),
                                m,
                                d,
                                out,
                                stats,
                            )
                        };
                    }
                    match c.data_type() {
                        UInt64 => enc!(UInt64Array),
                        UInt32 => enc!(UInt32Array),
                        UInt16 => enc!(UInt16Array),
                        UInt8 => enc!(UInt8Array),
                        _ => unreachable!(),
                    }
                }
            };
            // Only the explicitly requested diagnostic oracle tries both streams.
            // The high length bit records the winner without growing the directory.
            let mut flag = 0;
            if m.stage == 4 && !oracle {
                let stage = if selected == Some(j) {
                    flag = PREDICTED;
                    2
                } else {
                    1
                };
                encode_one(Method { stage, ..m }, &mut out);
            } else if oracle {
                encode_one(Method { stage: 1, ..m }, &mut out);
                if predict(schema.field(j).name()) {
                    let mid = out.len();
                    encode_one(Method { stage: 2, ..m }, &mut out);
                    let trial = out.len() - mid;
                    if trial < mid - at {
                        out.copy_within(mid.., at);
                        out.truncate(at + trial);
                        flag = PREDICTED;
                    } else {
                        out.truncate(mid);
                    }
                }
            } else {
                encode_one(m, &mut out);
            }
            let len = u32::try_from(out.len() - at).unwrap();
            assert!(m.stage != 4 || len < PREDICTED);
            out[i..i + 4].copy_from_slice(&(len | flag).to_le_bytes());
            i += 4;
        }
    }
    out
}
pub fn read<R: ChunkReader>(src: R, filter: Option<&query::Filter>) -> Vec<RecordBatch> {
    read_counted(src, filter, &mut 0, true)
}
pub fn read_counted<R: ChunkReader>(
    src: R,
    filter: Option<&query::Filter>,
    rows: &mut usize,
    project: bool,
) -> Vec<RecordBatch> {
    let mut h = src.get_read(0).unwrap();
    let mut header = [0; 18];
    h.read_exact(&mut header).unwrap();
    assert_eq!(&header[..8], b"BCOL0001");
    let m = Method {
        stage: header[8],
        level: (header[9] != 255).then_some(header[9] as usize),
    };
    assert!(matches!(
        (m.stage, m.level),
        (1 | 2, _) | (3, None) | (4 | 6, Some(_))
    ));
    let len = u32::from_le_bytes(header[10..14].try_into().unwrap()) as usize;
    let groups = u32::from_le_bytes(header[14..18].try_into().unwrap()) as usize;
    let mut meta = vec![0; len];
    h.read_exact(&mut meta).unwrap();
    let schema = input::schema(serde_json::from_slice(&meta).unwrap());
    let stride = 36 + 4 * schema.fields().len();
    let mut dir = vec![0; groups * stride];
    h.read_exact(&mut dir).unwrap();
    let mut offset = (18 + len + dir.len()) as u64;
    // Disable only column skipping for the paired control. Block selection,
    // time cutoff, state reconstruction and aggregation stay identical.
    let projected = filter
        .filter(|_| project)
        .map_or(schema.fields().len(), |q| q.projection());
    let view = Arc::new(schema.project(&(0..projected).collect::<Vec<_>>()).unwrap());
    let mut batches = vec![];
    trace::phase(trace::Phase::Materialize);
    for entry in dir.chunks_exact(stride) {
        let n = u32::from_le_bytes(entry[..4].try_into().unwrap()) as usize;
        let val = |i: usize| u64::from_le_bytes(entry[i..i + 8].try_into().unwrap());
        let skip = filter.is_some_and(|q| !q.overlap(val(4), val(12), val(20), val(28)));
        if !skip {
            *rows += n;
        }
        let trim = filter.filter(|q| q.itch && !trace::LEGACY.get());
        if m.stage == 6 {
            if skip {
                for l in entry[36..].chunks_exact(4) {
                    offset += u32::from_le_bytes(l.try_into().unwrap()) as u64;
                }
            } else {
                batches.push(experiments::group(
                    &src,
                    &mut offset,
                    entry,
                    n,
                    &schema,
                    &view,
                    trim,
                ));
            }
            continue;
        }
        let mut cols: Vec<ArrayRef> = vec![];
        for (j, l) in entry[36..].chunks_exact(4).enumerate() {
            let tag = u32::from_le_bytes(l.try_into().unwrap());
            let (size, m) = if m.stage == 4 {
                let stage = if tag & PREDICTED == 0 { 1 } else { 2 };
                ((tag & !PREDICTED) as usize, Method { stage, ..m })
            } else {
                (tag as usize, m)
            };
            if !skip && j < projected {
                let buf = src.get_bytes(offset, size).unwrap();
                let d = predict(schema.field(j).name());
                macro_rules! dec {
                    ($t:ty,$u:ty) => {
                        Arc::new(<$t>::from(decode_field::<$u>(&buf, n, m, d))) as ArrayRef
                    };
                }
                if m.stage >= 2 && schema.field(j).name() == "receipt_us" {
                    let mut lag = decode_field::<u64>(&buf, n, m, d);
                    let exchange = cols[0].as_any().downcast_ref::<UInt64Array>().unwrap();
                    for (l, &t) in lag.iter_mut().zip(exchange.values().iter()) {
                        *l = l.wrapping_add(t)
                    }
                    cols.push(Arc::new(UInt64Array::from(lag)));
                } else {
                    cols.push(match schema.field(j).data_type() {
                        UInt8 => dec!(UInt8Array, u8),
                        UInt16 => dec!(UInt16Array, u16),
                        UInt32 => dec!(UInt32Array, u32),
                        UInt64 => dec!(UInt64Array, u64),
                        _ => unreachable!(),
                    })
                }
            }
            offset += size as u64;
        }
        if !skip {
            let mut batch = RecordBatch::try_new(view.clone(), cols).unwrap();
            if let Some(q) = trim {
                q.trim(&mut batch);
            }
            batches.push(batch);
        }
    }
    assert_eq!(offset, src.len());
    batches
}

#[test]
#[should_panic(expected = "unknown stage")]
fn no_packed_pcodec() {
    Method::parse("pack-pco12");
}

#[test]
fn clock_selector() {
    let ticks: Vec<_> = (0..600u64)
        .map(|i| u64::MAX.wrapping_sub(i * 500))
        .collect();
    let receipts: Vec<_> = ticks.iter().map(|x| x.wrapping_add(1250)).collect();
    assert!(prefer_delay(&ticks, &receipts));
    assert!(!prefer_delay(&ticks, &[42; 600]));
    assert!(!prefer_delay(&ticks[..10], &receipts[..10]));
    assert!(!prefer_delay(&ticks, &receipts[..10]));
}
