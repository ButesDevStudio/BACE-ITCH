// Streaming ITCH comparison. No private side index or preparsed file metadata.
use super::*;
use parquet::{
    arrow::{
        arrow_reader::{
            ArrowReaderMetadata, ParquetRecordBatchReaderBuilder as Builder, RowSelection,
            RowSelector,
        },
        ArrowWriter, ProjectionMask,
    },
    basic::{Compression, Encoding, ZstdLevel},
    file::{
        metadata::{PageIndexPolicy, ParquetMetaDataReader},
        page_index::index::Index,
        properties::{EnabledStatistics, WriterProperties},
        statistics::Statistics,
    },
};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom};

fn pack(a: &[String]) -> serde_json::Value {
    let group: usize = a[4].parse().unwrap();
    let bss = match a[5].as_str() {
        "bss" => true,
        "delta" => false,
        _ => panic!(),
    };
    let from: u64 = a[7].parse().unwrap();
    let to: u64 = a[8].parse().unwrap();
    let rows: usize = a[9].parse().unwrap();
    let mut f = BufReader::with_capacity(1 << 20, File::open(&a[6]).unwrap());
    f.seek(SeekFrom::Start(from)).unwrap();
    let mut out = BufWriter::with_capacity(1 << 20, File::create_new(&a[3]).unwrap());
    let mut buf = Vec::with_capacity(12 << 20);
    let mut w = None;
    let mut typed_ns = 0u64;
    let mut done = 0;
    while done < rows {
        let remaining = rows - done;
        let mut count = remaining.min(262144);
        if remaining - count < 8 {
            count = remaining;
        }
        buf.clear();
        for _ in 0..count {
            let mut prefix = [0; 2];
            f.read_exact(&mut prefix).unwrap();
            let n = u16::from_be_bytes(prefix) as usize;
            assert!((12..=65).contains(&n));
            buf.extend(prefix);
            let start = buf.len();
            buf.resize(start + n, 0);
            f.read_exact(&mut buf[start..]).unwrap();
        }
        let data = input::batches(&buf, "itch", 262144);
        assert_eq!(data[0].schema().metadata()["edges"], "[[],[]]");
        assert_eq!(data.iter().map(RecordBatch::num_rows).sum::<usize>(), count);
        done += count;
        let t = Instant::now();
        let writer = w.get_or_insert_with(|| {
            let schema = data[0].schema();
            let mut p = WriterProperties::builder()
                .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
                .set_dictionary_enabled(false)
                .set_statistics_enabled(EnabledStatistics::Page)
                .set_max_row_group_size(group)
                .set_data_page_row_count_limit(4096)
                .set_write_batch_size(1024);
            for field in schema.fields() {
                let name = field.name().as_str();
                p = match name {
                    "symbol" | "locate" | "kind" => {
                        p.set_column_dictionary_enabled(name.into(), true)
                    }
                    "ns_since_midnight" | "tracking" => {
                        p.set_column_encoding(name.into(), Encoding::DELTA_BINARY_PACKED)
                    }
                    _ => p.set_column_encoding(
                        name.into(),
                        if bss {
                            Encoding::BYTE_STREAM_SPLIT
                        } else {
                            Encoding::DELTA_BINARY_PACKED
                        },
                    ),
                };
            }
            ArrowWriter::try_new(Vec::new(), schema, Some(p.build())).unwrap()
        });
        for b in &data {
            writer.write(b).unwrap();
        }
        if done == rows {
            writer.finish().unwrap();
        }
        typed_ns += t.elapsed().as_nanos() as u64;
        out.write_all(writer.inner()).unwrap();
        writer.inner_mut().clear();
    }
    assert_eq!(f.stream_position().unwrap(), to);
    out.flush().unwrap();
    out.get_ref().sync_all().unwrap();
    json!({"bytes":out.get_ref().metadata().unwrap().len(),"typed_ns":typed_ns,"rows":done})
}

fn scan(a: &[String]) -> serde_json::Value {
    let src = query::Source::open(&a[3], false);
    let b = Builder::try_new(src.clone())
        .unwrap()
        .with_batch_size(65536);
    let schema = b.schema().clone();
    let mut rows = 0;
    let mut wire = 0;
    let mut path = a.get(4).map(|p| {
        let mut f = BufReader::with_capacity(1 << 20, File::open(p).unwrap());
        f.seek(SeekFrom::Start(a[5].parse().unwrap())).unwrap();
        f
    });
    let mut cmp = Vec::new();
    for item in b.build().unwrap() {
        let batch = item.unwrap().with_schema(schema.clone()).unwrap();
        rows += batch.num_rows();
        if let Some(f) = path.as_mut() {
            let bytes = input::rebuild(&batch);
            cmp.resize(bytes.len(), 0);
            f.read_exact(&mut cmp).unwrap();
            assert!(cmp == bytes, "wire mismatch");
            wire += bytes.len();
        }
        std::hint::black_box(batch);
    }
    if let Some(mut f) = path {
        assert_eq!(f.stream_position().unwrap(), a[6].parse::<u64>().unwrap());
    }
    json!({"rows":rows,"requested":src.bytes_read(),"wire_checked":wire})
}

// Benchmark the same unfiltered integer reduction as checked::v1-sum.
// Project the stored add_shares field alone, counting every input row.
fn sum_shares(path: &str) -> (u128, usize, u64) {
    let src = query::Source::open(path, false);
    let b = Builder::try_new(src.clone()).unwrap();
    assert_eq!(b.schema().field(2).name(), "add_shares");
    let projection = ProjectionMask::roots(b.parquet_schema(), [2]);
    let reader = b
        .with_projection(projection)
        .with_batch_size(65_536)
        .build()
        .unwrap();
    let mut sum = 0u128;
    let mut rows = 0usize;
    for item in reader {
        let batch = item.unwrap();
        let shares = batch.column(0).as_any().downcast_ref::<UInt32Array>().unwrap();
        assert_eq!(shares.null_count(), 0);
        sum += shares.values().iter().map(|&x| x as u64).sum::<u64>() as u128;
        rows += batch.num_rows();
    }
    (sum, rows, src.bytes_read())
}

// Match v1's timer boundary. Both readers return the exact integer
// aggregate and counters before allocating strings or serializing JSON.
struct Selection {
    answer: [u128; 3],
    groups: usize,
    selected: usize,
    requested: u64,
    footer: u64,
    index: u64,
}

fn select(path: &str, q: &query::Filter) -> Selection {
    let src = query::Source::open(path, false);
    let mut builder = ParquetMetaDataReader::new()
        .parse_and_finish(&src)
        .unwrap()
        .into_builder();
    let footer = src.bytes_read();
    let mut gs = builder.take_row_groups();
    gs.retain(|g| match g.column(0).statistics() {
        Some(Statistics::Int64(x)) => {
            *x.min_opt().unwrap() < q.end as i64 && *x.max_opt().unwrap() >= q.start as i64
        }
        _ => true,
    });
    if gs.is_empty() {
        return Selection {
            answer: [0; 3],
            groups: 0,
            selected: 0,
            requested: footer,
            footer,
            index: 0,
        };
    }
    // Read only candidate groups. The two tables are at different offsets
    // in the file: asking for both at once reads every intervening group.
    let mut reader = ParquetMetaDataReader::new_with_metadata(builder.set_row_groups(gs).build())
        .with_column_index_policy(PageIndexPolicy::Required);
    reader.read_page_indexes(&src).unwrap();
    let mut builder = reader.finish().unwrap().into_builder();
    let cols = builder.take_column_index().unwrap();
    let mut reader = ParquetMetaDataReader::new_with_metadata(builder.build())
        .with_offset_index_policy(PageIndexPolicy::Required);
    reader.read_page_indexes(&src).unwrap();
    let meta = reader.finish().unwrap();
    let index = src.bytes_read() - footer;
    let mut selections = vec![];
    let mut selected = 0;
    for (i, g) in meta.row_groups().iter().enumerate() {
        let Index::INT64(ts) = &cols[i][0] else {
            panic!()
        };
        let loc = &meta.offset_index().unwrap()[i][0].page_locations;
        assert_eq!(ts.indexes.len(), loc.len());
        for (j, p) in ts.indexes.iter().enumerate() {
            let n = (loc.get(j + 1).map_or(g.num_rows(), |l| l.first_row_index)
                - loc[j].first_row_index) as usize;
            if p.min.unwrap() < q.end as i64 && p.max.unwrap() >= q.start as i64 {
                selected += n;
                selections.push(RowSelector::select(n));
            } else {
                selections.push(RowSelector::skip(n));
            }
        }
    }
    let groups = meta.num_row_groups();
    let data = ArrowReaderMetadata::try_new(Arc::new(meta), Default::default()).unwrap();
    let b = Builder::new_with_metadata(src.clone(), data);
    let projection = ProjectionMask::roots(b.parquet_schema(), 0..5);
    let batches = b
        .with_batch_size(65536)
        .with_projection(projection)
        .with_row_selection(RowSelection::from(selections))
        .build()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        selected,
        batches.iter().map(RecordBatch::num_rows).sum::<usize>()
    );
    Selection {
        answer: q.compute(&batches),
        groups,
        selected,
        requested: src.bytes_read(),
        footer,
        index,
    }
}

pub fn run(a: &[String]) {
    let (info, mut out) = match a[2].as_str() {
        "pack" => measure(|| pack(a)),
        "scan" => measure(|| scan(a)),
        "sum" if a.len() == 4 => {
            let ((sum, rows, requested), timing) = measure(|| sum_shares(&a[3]));
            (json!({"sum":sum.to_string(),"rows":rows,"requested":requested}), timing)
        }
        "query" => {
            let spec: serde_json::Value = serde_json::from_str(&a[4]).unwrap();
            let q = query::Filter {
                itch: true,
                symbol: spec["symbol"].as_u64().unwrap(),
                start: spec["start"].as_u64().unwrap(),
                end: spec["end"].as_u64().unwrap(),
            };
            let (s, timing) = measure(|| select(&a[3], &q));
            let answer = s.answer.map(|x| x.to_string());
            assert_eq!(json!(answer), spec["reference"]);
            let info = json!({
                "answer": answer, "groups": s.groups, "selected": s.selected,
                "requested": s.requested, "footer": s.footer, "index": s.index
            });
            (info, timing)
        }
        _ => panic!("bad tuned command"),
    };
    out.as_object_mut()
        .unwrap()
        .extend(info.as_object().unwrap().clone());
    println!("{out}");
}
