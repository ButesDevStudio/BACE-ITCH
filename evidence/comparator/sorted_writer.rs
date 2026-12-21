// Offline full-fidelity control. Sort every ITCH event by the same symbol
// field as chronological Parquet (zero for messages lacking a ticker).
// Store the source ordinal in-band so ties and disordered clocks are reversible.
use super::*;
use arrow::datatypes::{DataType, Field, Schema};
use parquet::{
    arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ArrowWriter},
    basic::{Compression, Encoding, ZstdLevel},
    file::properties::{EnabledStatistics, WriterProperties},
};
use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    fs,
    io::{BufRead, BufReader, BufWriter, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
};

const GROUP: usize = 262_144;
const RUN: usize = 1 << 22;
const MAX_FRAME: usize = 52;

// Each invocation owns just this child directory. Never reuse stale runs.
struct Scratch(PathBuf);
impl Scratch {
    fn new(parent: &Path) -> Self {
        fs::create_dir_all(parent).unwrap();
        let dir = parent.join(format!("sort-{}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }
    fn path(&self, i: usize) -> PathBuf {
        self.0.join(i.to_string())
    }
    fn writer(&self, i: usize) -> BufWriter<File> {
        BufWriter::with_capacity(256 << 10, File::create_new(self.path(i)).unwrap())
    }
    fn reader(&self, i: usize) -> BufReader<File> {
        BufReader::with_capacity(256 << 10, File::open(self.path(i)).unwrap())
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn read_frame(f: &mut impl Read, buf: &mut [u8; MAX_FRAME]) -> usize {
    f.read_exact(&mut buf[..2]).unwrap();
    let n = 2 + u16::from_be_bytes([buf[0], buf[1]]) as usize;
    assert!((14..=MAX_FRAME).contains(&n));
    f.read_exact(&mut buf[2..n]).unwrap();
    n
}

fn values(b: &RecordBatch, j: usize) -> &[u64] {
    b.column(j)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap()
        .values()
}

// Keep offsets into the run's compact source buffer. Only the keys move
// during sorting. Persist the symbol and ordinal; time is already on wire.
fn make_runs(raw: &mut impl Read, rows: usize, dir: &Scratch) {
    let mut frame = [0; MAX_FRAME];
    for (run, start) in (0..rows).step_by(RUN).enumerate() {
        let n = RUN.min(rows - start);
        let mut buf = Vec::with_capacity(n * MAX_FRAME);
        let mut keys = Vec::with_capacity(n);
        for base in (0..n).step_by(GROUP) {
            let begin = buf.len();
            let count = GROUP.min(n - base);
            for _ in 0..count {
                let len = read_frame(raw, &mut frame);
                buf.extend_from_slice(&frame[..len]);
            }
            let batch = input::typed_unchecked_rebuild(&buf[begin..], count);
            let (sym, ts) = (values(&batch, 1), values(&batch, 0));
            let mut pos = begin;
            for i in 0..count {
                keys.push((sym[i], ts[i], (start + base + i) as u32, pos as u32));
                pos += 2 + buf[pos + 1] as usize;
            }
            assert_eq!(pos, buf.len());
        }
        keys.sort_unstable();
        let mut file = dir.writer(run);
        for (sym, _, ord, offset) in keys {
            let at = offset as usize;
            file.write_all(&sym.to_be_bytes()).unwrap();
            file.write_all(&ord.to_le_bytes()).unwrap();
            file.write_all(&buf[at..at + 2 + buf[at + 1] as usize])
                .unwrap();
        }
        file.flush().unwrap();
    }
}

type Queue = BinaryHeap<Reverse<(u64, u64, u32, usize)>>;
fn advance(i: usize, file: &mut BufReader<File>, frame: &mut [u8; MAX_FRAME], queue: &mut Queue) {
    if file.fill_buf().unwrap().is_empty() {
        return;
    }
    let mut key = [0; 12];
    file.read_exact(&mut key).unwrap();
    let symbol = u64::from_be_bytes(key[..8].try_into().unwrap());
    let ordinal = u32::from_le_bytes(key[8..].try_into().unwrap());
    read_frame(file, frame);
    let ts = u64::from_be_bytes(frame[5..13].try_into().unwrap()) & 0xffff_ffff_ffff;
    queue.push(Reverse((symbol, ts, ordinal, i)));
}

fn sorted_schema() -> Arc<Schema> {
    let base = input::schema(std::collections::HashMap::from([
        ("format".into(), "itch".into()),
        ("edges".into(), "[[],[]]".into()),
    ]));
    let mut fields = base.fields().to_vec();
    fields.push(Arc::new(Field::new("ordinal", DataType::UInt32, false)));
    Arc::new(Schema::new_with_metadata(fields, base.metadata().clone()))
}

fn merge(rows: usize, dir: &Scratch, output: &Path) {
    let schema = sorted_schema();
    let mut p = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_max_row_group_size(GROUP)
        .set_data_page_row_count_limit(4096)
        .set_write_batch_size(1024);
    for field in schema.fields() {
        let name = field.name().as_str();
        p = match name {
            "symbol" | "locate" | "kind" => p.set_column_dictionary_enabled(name.into(), true),
            "ns_since_midnight" | "tracking" | "ordinal" => {
                p.set_column_encoding(name.into(), Encoding::DELTA_BINARY_PACKED)
            }
            _ => p.set_column_encoding(name.into(), Encoding::BYTE_STREAM_SPLIT),
        };
    }
    let file = File::create_new(output).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(p.build())).unwrap();
    let mut files: Vec<_> = (0..rows.div_ceil(RUN)).map(|i| dir.reader(i)).collect();
    let mut frames = vec![[0u8; MAX_FRAME]; files.len()];
    let mut queue = Queue::new();
    for (i, file) in files.iter_mut().enumerate() {
        advance(i, file, &mut frames[i], &mut queue);
    }
    let mut buf = Vec::with_capacity(GROUP * MAX_FRAME);
    for base in (0..rows).step_by(GROUP) {
        let n = GROUP.min(rows - base);
        let mut ordinals = Vec::with_capacity(n);
        buf.clear();
        for _ in 0..n {
            let Reverse((_, _, ord, i)) = queue.pop().expect("short sort run");
            ordinals.push(ord);
            let f = &mut frames[i];
            buf.extend_from_slice(&f[..2 + f[1] as usize]);
            advance(i, &mut files[i], f, &mut queue);
        }
        let mut cols = input::typed_unchecked_rebuild(&buf, n).columns().to_vec();
        cols.push(Arc::new(UInt32Array::from(ordinals)));
        let batch = RecordBatch::try_new(schema.clone(), cols).unwrap();
        writer.write(&batch).unwrap();
    }
    assert!(queue.is_empty());
    writer.finish().unwrap();
    writer.inner().sync_all().unwrap();
}

// Recover only from the new Parquet file. Validate global key order, then
// partition by ordinal range to scatter back to source order in bounded RAM.
fn verify(raw: &mut impl Read, rows: usize, dir: &Scratch, output: &Path) {
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(output).unwrap()).unwrap();
    let schema = sorted_schema();
    assert_eq!(builder.schema().fields(), schema.fields());
    let projected = Arc::new(schema.project(&(0..21).collect::<Vec<_>>()).unwrap());
    let mut files: Vec<_> = (0..rows.div_ceil(RUN)).map(|i| dir.writer(i)).collect();
    let mut prior = None;
    let mut seen = 0;
    let mut wire = Vec::new();
    for b in builder.with_batch_size(65536).build().unwrap() {
        let b = b.unwrap();
        assert!(b.columns().iter().all(|c| c.null_count() == 0));
        let (syms, ts) = (values(&b, 1), values(&b, 0));
        let ord = b.column(21).as_any().downcast_ref::<UInt32Array>().unwrap();
        let batch = RecordBatch::try_new(projected.clone(), b.columns()[..21].to_vec()).unwrap();
        assert!(input::wire_out::rebuild_into(&batch, &mut wire));
        let mut at = 0;
        for i in 0..b.num_rows() {
            let ordinal = ord.value(i);
            let key = (syms[i], ts[i], ordinal);
            assert!(
                prior.is_none_or(|x| x < key),
                "not globally ticker/time/ordinal sorted"
            );
            prior = Some(key);
            assert!((ordinal as usize) < rows);
            let file = &mut files[ordinal as usize / RUN];
            let end = at + 2 + wire[at + 1] as usize;
            file.write_all(&ordinal.to_le_bytes()).unwrap();
            file.write_all(&wire[at..end]).unwrap();
            at = end;
        }
        assert_eq!(at, wire.len());
        seen += b.num_rows();
    }
    assert_eq!(seen, rows);
    for mut f in files {
        f.flush().unwrap();
    }
    let mut expected = [0; MAX_FRAME];
    for (j, base) in (0..rows).step_by(RUN).enumerate() {
        let mut file = dir.reader(j);
        let n = RUN.min(rows - base);
        let mut frames = vec![[0; MAX_FRAME]; n];
        for _ in 0..n {
            let mut ord = [0; 4];
            file.read_exact(&mut ord).unwrap();
            let row = u32::from_le_bytes(ord) as usize;
            assert!((base..base + n).contains(&row));
            let dst = &mut frames[row - base];
            assert_eq!(dst[1], 0, "duplicate original ordinal");
            read_frame(&mut file, dst);
        }
        assert!(file.fill_buf().unwrap().is_empty());
        for (i, frame) in frames.iter().enumerate() {
            let len = read_frame(raw, &mut expected);
            assert!(
                frame[1] != 0 && frame[..len] == expected[..len],
                "source mismatch at row {}",
                base + i
            );
        }
    }
}

pub fn run(a: &[String]) {
    assert_eq!(a.len(), 8);
    let start = Instant::now();
    let lo: u64 = a[3].parse().unwrap();
    let hi: u64 = a[4].parse().unwrap();
    let rows: usize = a[5].parse().unwrap();
    assert!((1..=u32::MAX as usize).contains(&rows));
    let mut raw = BufReader::with_capacity(1 << 20, File::open(&a[2]).unwrap());
    assert!(lo < hi && hi <= raw.get_ref().metadata().unwrap().len());
    raw.seek(SeekFrom::Start(lo)).unwrap();
    let output = Path::new(&a[6]);
    let dir = Scratch::new(Path::new(&a[7]));
    let checked = match a[1].as_str() {
        "sort-pack" => {
            make_runs(&mut raw, rows, &dir);
            assert_eq!(raw.stream_position().unwrap(), hi);
            merge(rows, &dir, output);
            false
        }
        "sort-verify" => {
            verify(&mut raw, rows, &dir, output);
            assert_eq!(raw.stream_position().unwrap(), hi);
            true
        }
        _ => panic!("expected sort-pack or sort-verify"),
    };
    drop(dir);
    println!(
        "{}",
        json!({"status":"ok","rows":rows,"bytes":output.metadata().unwrap().len(),
        "checked_rows":if checked {rows} else {0},"wire_checked":if checked {hi-lo} else {0},
        "wall_s":start.elapsed().as_secs_f64(),"peak_rss_bytes":cpu().2})
    );
}
