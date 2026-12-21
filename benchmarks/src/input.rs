// These two functions come directly from BACE's wire and quote readers.
use super::*;
#[cfg(feature="fast-wire")]
#[path="wire_out.rs"]
pub(crate) mod wire_out;
use arrow::datatypes::{DataType::*, Field, Schema};
use std::collections::HashMap;
include!("layout.rs");
const HEADER: &str =
    "exchange,symbol,timestamp,local_timestamp,ask_amount,ask_price,bid_price,bid_amount";
const QUOTE: &[(&str, u8)] = &[
    ("exchange_us", 8),
    ("symbol", 8),
    ("ask_1e8", 8),
    ("bid_1e8", 8),
    ("receipt_us", 8),
    ("ask_qty_1e8", 8),
    ("bid_qty_1e8", 8),
    ("venue", 8),
];
// A tagged union. Named add-order columns come first. All other payload
// fields keep their wire order within each width, keyed by message kind.
const ITCH: &[(&str, u8)] = &[
    ("ns_since_midnight", 8),
    ("symbol", 8),
    ("add_shares", 4),
    ("add_price_1e4", 4),
    ("kind", 1),
    ("locate", 2),
    ("tracking", 2),
    ("word0", 8),
    ("word1", 8),
    ("word2", 8),
    ("word3", 8),
    ("int0", 4),
    ("int1", 4),
    ("int2", 4),
    ("int3", 4),
    ("byte0", 1),
    ("byte1", 1),
    ("byte2", 1),
    ("byte3", 1),
    ("byte4", 1),
    ("byte5", 1),
];
pub fn schema(meta: HashMap<String, String>) -> Arc<Schema> {
    let cols = match meta["format"].as_str() {
        "itch" => ITCH,
        "quotes" => QUOTE,
        _ => panic!("unrecognized dataset"),
    };
    Arc::new(Schema::new_with_metadata(
        cols.iter()
            .map(|&(name, w)| {
                Field::new(
                    name,
                    match w {
                        1 => UInt8,
                        2 => UInt16,
                        4 => UInt32,
                        8 => UInt64,
                        _ => unreachable!(),
                    },
                    false,
                )
            })
            .collect::<Vec<_>>(),
        meta,
    ))
}
fn key(s: &[u8]) -> u64 {
    assert!(!s.is_empty() && s.len() <= 8 && !s.contains(&0));
    let mut bytes = [0; 8];
    bytes[..s.len()].copy_from_slice(s);
    u64::from_be_bytes(bytes)
}
fn dec(v: u64) -> String {
    if v == u64::MAX {
        return String::new();
    }
    let x = format!("{}.{:08}", v / 100000000, v % 100000000);
    x.trim_end_matches('0').trim_end_matches('.').into()
}
fn csv(raw: &[u8], meta: &mut HashMap<String, String>) -> Vec<Vec<u64>> {
    let mut cols = vec![vec![]; QUOTE.len()];
    let mut lines = std::str::from_utf8(raw).unwrap().split_terminator('\n');
    assert_eq!(lines.next(), Some(HEADER));
    meta.insert("final_lf".into(), raw.ends_with(b"\n").to_string());
    let mut literals = Vec::new();
    for (i, line) in lines.enumerate() {
        let f: Vec<_> = line.split(',').collect();
        assert_eq!(f.len(), 8);
        for (j, k) in [2, 1, 5, 6, 3, 4, 7, 0].into_iter().enumerate() {
            let s = f[k];
            let v = match j {
                0 | 4 => {
                    let t = s.parse::<u64>().unwrap();
                    assert_eq!(s, t.to_string());
                    t
                }
                1 | 7 => key(s.as_bytes()),
                _ => {
                    let v = if s.is_empty() {
                        u64::MAX
                    } else {
                        literal(s.as_bytes())
                            .filter(|v| *v != u64::MAX)
                            .expect("unrepresentable decimal")
                    };
                    if dec(v) != s {
                        literals.push((i, j, s))
                    }
                    v
                }
            };
            cols[j].push(v);
        }
    }
    meta.insert(
        "spellings".into(),
        serde_json::to_string(&literals).unwrap(),
    );
    cols
}
fn frame(x: &[u8]) -> Option<(usize, usize, &'static [usize])> {
    if x.len() < 3 || x[0] != 0 {
        return None;
    }
    let (id, w) = layout(u16::from_be_bytes([x[1], x[2]]))?;
    Some((2 + x[1] as usize, id, w))
}
fn mapping(kind: u8, id: usize, widths: &[usize]) -> Vec<usize> {
    let mut next = [0, 15, 0, 0, 11, 7, 0, 0, 7];
    let mut slots = Vec::new();
    for (j, &w) in widths.iter().enumerate() {
        let c = match id + j {
            7 | 17 | 27 | 30 | 37 | 41 | 47 | 58 | 64 | 72 | 78 | 80 | 84 => 1,
            6 | 26 => 2,
            8 | 28 => 3,
            _ => {
                let k = if w == 5 { 8 } else { w };
                let c = next[k];
                next[k] += 1;
                c
            }
        };
        assert_eq!(
            ITCH[c].1 as usize,
            if w == 5 { 8 } else { w },
            "kind {kind}"
        );
        assert!(!slots.contains(&c));
        slots.push(c)
    }
    slots
}
fn itch(raw: &[u8], meta: &mut HashMap<String, String>) -> Vec<Vec<u64>> {
    #[cfg(feature = "ingest-trace")]
    let _guard_parse = crate::ingest_trace::enter(crate::ingest_trace::Stage::Parse);

    let mut cols = vec![vec![]; ITCH.len()];
    let start = (0..raw.len().min(66))
        .find(|&s| {
            let mut b = &raw[s..];
            for _ in 0..8 {
                let Some((n, _, _)) = frame(b) else {
                    return false;
                };
                if b.len() < n {
                    return false;
                }
                b = &b[n..];
            }
            true
        })
        .expect("need eight consecutive supported ITCH messages");
    let mut b = &raw[start..];
    let mut maps = HashMap::new();
    while b.len() >= 3 {
        let (n, id, w) = frame(b).expect("unsupported ITCH type/length");
        if n > b.len() {
            break;
        }
        let m = &b[..n];
        let mut row = [0u64; ITCH.len()];
        row[4] = m[2] as u64;
        row[5] = be(&m[3..5]);
        row[6] = be(&m[5..7]);
        row[0] = be(&m[7..13]);
        let slots = maps.entry(m[2]).or_insert_with(|| mapping(m[2], id, w));
        let mut at = 13;
        for (&j, &width) in slots.iter().zip(w) {
            row[j] = be(&m[at..at + width]);
            at += width;
        }
        assert_eq!(at, n);
        for (c, v) in cols.iter_mut().zip(row) {
            c.push(v)
        }
        b = &b[n..];
    }
    meta.insert(
        "edges".into(),
        serde_json::to_string(&(&raw[..start], b)).unwrap(),
    );
    cols
}
fn be(x: &[u8]) -> u64 {
    x.iter().fold(0, |n, &b| n << 8 | b as u64)
}
// Range-check all high bits before narrowing. The cast loop is branch-free,
// enabling SIMD lowering without architecture-specific unsafe loads.
macro_rules! narrow_column {
    ($name:ident,$ty:ty) => {
        #[inline(never)]
        fn $name(c: Vec<u64>) -> Vec<$ty> {
            let bits = c.iter().fold(0u64, |acc, &v| acc | v);
            assert!(bits <= <$ty>::MAX as u64, "ITCH field overflow");
            c.into_iter().map(|v| v as $ty).collect()
        }
    };
}
narrow_column!(to_u32, u32);
narrow_column!(to_u16, u16);
narrow_column!(to_u8, u8);

#[test]
fn checked_narrowing_tails() {
    for n in [0, 1, 15, 16, 17, 256, 65537] {
        let v = (0..n).map(|i| (i % 256) as u64).collect::<Vec<_>>();
        assert!(to_u8(v.clone())
            .into_iter()
            .map(u64::from)
            .eq(v.iter().copied()));
        assert!(to_u16(v.clone())
            .into_iter()
            .map(u64::from)
            .eq(v.iter().copied()));
        assert!(to_u32(v.clone()).into_iter().map(u64::from).eq(v));
    }
    assert!(std::panic::catch_unwind(|| to_u8(vec![0, 256])).is_err());
    assert!(std::panic::catch_unwind(|| to_u16(vec![65536])).is_err());
    assert!(std::panic::catch_unwind(|| to_u32(vec![1 << 32])).is_err());
}
#[cfg(feature = "typed-itch")]
#[path = "typed_itch.rs"]
mod typed_itch;
#[cfg(feature="bulk-ingest")]
pub(crate) fn typed_unchecked_rebuild(raw:&[u8], n:usize)->RecordBatch { typed_itch::parse(raw,n) }
#[cfg(feature = "checked-pages")]
pub(crate) fn aligned(raw: &[u8], _n: usize, group: usize) -> Vec<RecordBatch> {
    #[cfg(feature = "typed-itch")]
    {
        assert!(_n <= group);
        let batch = typed_itch::parse(raw, _n);
        assert_eq!(rebuild(&batch), raw, "source reconstruction failed");
        vec![batch]
    }
    #[cfg(not(feature = "typed-itch"))]
    {
        batches(raw, "itch", group)
    }
}
pub fn batches(raw: &[u8], kind: &str, chunk: usize) -> Vec<RecordBatch> {
    #[cfg(feature = "ingest-trace")]
    let _guard_arrow = crate::ingest_trace::enter(crate::ingest_trace::Stage::Arrow);

    let mut meta = HashMap::from([("format".into(), kind.into())]);
    let cols = if kind == "itch" {
        itch(raw, &mut meta)
    } else {
        csv(raw, &mut meta)
    };
    let schema = schema(meta);
    let n = cols[0].len();
    assert!(n > 0);
    let arrays = cols
        .into_iter()
        .enumerate()
        .map(|(i, c)| -> ArrayRef {
            match schema.field(i).data_type() {
                UInt64 => Arc::new(UInt64Array::from(c)),
                UInt32 => Arc::new(UInt32Array::from(to_u32(c))),
                UInt16 => Arc::new(UInt16Array::from(to_u16(c))),
                UInt8 => Arc::new(UInt8Array::from(to_u8(c))),
                _ => unreachable!(),
            }
        })
        .collect();
    let full = RecordBatch::try_new(schema, arrays).unwrap();
    assert_eq!(
        rebuild(&full).as_slice(),
        raw,
        "source reconstruction failed"
    );
    (0..n)
        .step_by(chunk)
        .map(|i| full.slice(i, chunk.min(n - i)))
        .collect()
}
pub fn value(b: &RecordBatch, j: usize, i: usize) -> u64 {
    let c = b.column(j);
    macro_rules! val {
        ($ty:ty) => {
            c.as_any().downcast_ref::<$ty>().unwrap().value(i) as u64
        };
    }
    match c.data_type() {
        UInt64 => val!(UInt64Array),
        UInt32 => val!(UInt32Array),
        UInt16 => val!(UInt16Array),
        UInt8 => val!(UInt8Array),
        _ => unreachable!(),
    }
}
pub(super) fn rebuild(b: &RecordBatch) -> Vec<u8> {
    #[cfg(feature = "ingest-trace")]
    let _guard_wire = crate::ingest_trace::enter(crate::ingest_trace::Stage::Wire);

    let s = b.schema();
    let meta = s.metadata();
    let mut out = vec![];
    if meta["format"] == "quotes" {
        let edits: Vec<(usize, usize, String)> = serde_json::from_str(&meta["spellings"]).unwrap();
        let mut edits = edits.into_iter().peekable();
        writeln!(out, "{HEADER}").unwrap();
        for i in 0..b.num_rows() {
            let mut fields = Vec::new();
            for j in 0..8 {
                let v = value(b, j, i);
                let mut f = match j {
                    0 | 4 => v.to_string(),
                    1 | 7 => String::from_utf8(v.to_be_bytes().to_vec())
                        .unwrap()
                        .trim_end_matches('\0')
                        .to_string(),
                    _ => dec(v),
                };
                if edits.peek().is_some_and(|e| (e.0, e.1) == (i, j)) {
                    f = edits.next().unwrap().2
                }
                fields.push(f);
            }
            for j in [7, 1, 0, 4, 5, 2, 3, 6] {
                out.extend(fields[j].as_bytes());
                out.push(if j == 6 { 10 } else { 44 });
            }
        }
        assert!(edits.next().is_none());
        if meta["final_lf"] == "false" {
            out.pop();
        }
    } else {
        let (head, tail): (Vec<u8>, Vec<u8>) = serde_json::from_str(&meta["edges"]).unwrap();
        out.extend(head);
        let mut layouts = HashMap::new();
        for i in 0..b.num_rows() {
            let k = value(b, 4, i) as u8;
            let (n, w, slots) = layouts.entry(k).or_insert_with(|| {
                (1..=65u8)
                    .find_map(|n| {
                        layout(u16::from_be_bytes([n, k])).map(|(id, w)| (n, w, mapping(k, id, w)))
                    })
                    .unwrap()
            });
            out.extend([0, *n, k]);
            for (j, width) in [(5, 2), (6, 2), (0, 6)]
                .into_iter()
                .chain(slots.iter().copied().zip(w.iter().copied()))
            {
                out.extend(&value(b, j, i).to_be_bytes()[8 - width..]);
            }
        }
        out.extend(tail);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::{arrow::arrow_reader::ParquetRecordBatchReaderBuilder, basic::Encoding};
    #[test]
    fn all_wire_layouts_with_cut_edges() {
        let mut raw = vec![0xbe, 0xef];
        for code in 0..=u16::MAX {
            if let Some((_, widths)) = layout(code) {
                let [n, k] = code.to_be_bytes();
                assert_eq!(n as usize, 11 + widths.iter().sum::<usize>());
                raw.extend([0, n, k]);
                raw.extend((1..n).map(|v| v.wrapping_mul(159)));
            }
        }
        raw.extend([0, 36, b'A', 0]);
        let data = batches(&raw, "itch", 7);
        assert_eq!(data.iter().map(|b| b.num_rows()).sum::<usize>(), 22);
        check(&data, true, 7);
        for method in ["lanes-pco8", "indexed-pco8", "compact-pco8", "fence-pco8"] {
            let bytes = Bytes::from(codec::encode(&data, method));
            let restored = lanes::read(bytes.clone(), None).0;
            assert_eq!(restored, data);
            assert_eq!(
                rebuild(&arrow::compute::concat_batches(&restored[0].schema(), &restored).unwrap()),
                raw
            );
            let q = query::Filter::select(&data, true);
            assert_eq!(q.compute(&lanes::read(bytes, Some(&q)).0), q.compute(&data));
        }
    }
    #[test]
    fn quote_spellings_missing_values_and_exact_projection() {
        let mut csv = format!("{HEADER}\n");
        for i in 0..129 {
            let price = if i == 5 { "" } else { "2.5000" };
            let venue = if i % 2 == 0 { "AAA" } else { "BBB" };
            csv.push_str(&format!(
                "v,{venue},{},{},1e-8,{price},1.5,2\n",
                100 + i,
                i + 12
            ));
        }
        csv.pop();
        let data = batches(csv.as_bytes(), "quotes", 33);
        check(&data, false, 33);
    }
    fn check(data: &[RecordBatch], itch: bool, group: usize) {
        let q = query::Filter::select(data, itch);
        let expected = q.compute(data);
        for name in [
            "raw-zstd",
            "predict-zstd",
            "pack-zstd",
            "raw-pco0",
            "predict-pco4",
            "adaptive-pco8",
            "variant-pco8",
            "sample-pco8",
            "narrow-pco8",
            "raw-pco12",
            "pq-plain",
            "pq-dict",
            "pq-delta",
        ] {
            let (all, projection) = if name.starts_with("pq-") {
                let bytes = Bytes::from(pq::encode(data, name));
                let builder = ParquetRecordBatchReaderBuilder::try_new(bytes.clone()).unwrap();
                let cols = builder.metadata().row_group(0).columns();
                assert!(cols
                    .iter()
                    .all(|col| matches!(col.compression(), parquet::basic::Compression::ZSTD(_))));
                if name == "pq-dict" {
                    assert!(cols[1].encodings().contains(&Encoding::RLE_DICTIONARY));
                }
                if name == "pq-delta" {
                    assert!(cols[0].encodings().contains(&Encoding::DELTA_BINARY_PACKED));
                }
                (
                    pq::read(bytes.clone(), None, group),
                    pq::read(bytes, Some(&q), group),
                )
            } else {
                let bytes = Bytes::from(codec::encode(data, name));
                (
                    codec::read(bytes.clone(), None),
                    codec::read(bytes, Some(&q)),
                )
            };
            assert_eq!(data, all, "{}", name);
            assert_eq!(expected, q.compute(&projection), "{name}");
            assert!(projection.iter().all(|b| b.num_columns() == q.projection()));
        }
    }
}

#[cfg(test)]
#[test]
fn projected_itch_matches_full_including_state_before_window() {
    // Include both sides, non-add rows, a locate collision, large price
    // changes, an out-of-order tick and a cutoff inside one row group.
    let mut raw = Vec::new();
    for i in 0..8192u64 {
        let add = i % 7 != 0;
        raw.extend(if add { [0, 36, b'A'] } else { [0, 19, b'D'] });
        let locate = if i % 3 == 0 { 32770u16 } else { 2 };
        raw.extend(locate.to_be_bytes());
        raw.extend(0u16.to_be_bytes());
        let t = if i == 3000 { 1901 } else { i };
        raw.extend(&t.to_be_bytes()[2..]);
        raw.extend(i.to_be_bytes());
        if add {
            raw.push(if i % 2 == 0 { b'B' } else { b'S' });
            raw.extend(10u32.to_be_bytes());
            raw.extend(if locate == 2 {
                b"TEST    "
            } else {
                b"ALT     "
            });
            raw.extend((u32::MAX - i as u32).to_be_bytes());
        }
    }
    let data = batches(&raw, "itch", 4096);
    for method in ["variant-pco8", "sample-pco8", "raw-pco8"] {
        let bytes = Bytes::from(codec::encode(&data, method));
        assert_eq!(codec::read(bytes.clone(), None), data);
        for (start, end) in [(1900, 2000), (4090, 4099), (0, 1), (9000, 10000)] {
            let q = query::Filter {
                itch: true,
                symbol: u64::from_be_bytes(*b"TEST    "),
                start,
                end,
            };
            let selected = codec::read(bytes.clone(), Some(&q));
            let expected: Vec<_> = data
                .iter()
                .filter_map(|b| {
                    let n = q.prefix(b.column(0));
                    (n > 0).then(|| b.slice(0, n).project(&[0, 1, 2, 3, 4]).unwrap())
                })
                .collect();
            assert_eq!(selected, expected, "{method}, {start}..{end}");
            assert_eq!(q.compute(&selected), q.compute(&data));
        }
    }
}

// Independent external readers send Arrow IPC over a local pipe. The supplied
// slice contains complete ITCH frames, so there are no literal edge bytes.
pub fn verify_stream(args: &[String]) {
    use std::io::{BufReader, Read, Seek, SeekFrom};
    assert_eq!(args.len(), 6);
    let start = args[3].parse::<u64>().unwrap();
    let end = args[4].parse::<u64>().unwrap();
    let expected = args[5].parse::<usize>().unwrap();
    let mut source = BufReader::new(File::open(&args[2]).unwrap());
    source.seek(SeekFrom::Start(start)).unwrap();
    let mut count = 0;
    let stream = arrow_ipc::reader::StreamReader::try_new(std::io::stdin().lock(), None).unwrap();
    let spec = schema(HashMap::from([
        ("format".into(), "itch".into()),
        ("edges".into(), "[[],[]]".into()),
    ]));
    let mut original = Vec::new();
    for batch in stream {
        let batch = batch.unwrap();
        assert_eq!(batch.num_columns(), spec.fields().len());
        for ((input, expected), col) in batch
            .schema()
            .fields()
            .iter()
            .zip(spec.fields())
            .zip(batch.columns())
        {
            assert_eq!(input.name(), expected.name());
            assert_eq!(col.null_count(), 0);
        }
        let typed = RecordBatch::try_new(spec.clone(), batch.columns().to_vec()).unwrap();
        let bytes = rebuild(&typed);
        original.resize(bytes.len(), 0);
        source.read_exact(&mut original).unwrap();
        assert!(
            bytes == original,
            "external stream mismatch at batch starting at {count}"
        );
        count += typed.num_rows();
    }
    assert_eq!(count, expected);
    assert_eq!(source.stream_position().unwrap(), end);
    println!(
        "{}",
        serde_json::json!({"verified_rows":count,"verified_bytes":end-start})
    );
}
