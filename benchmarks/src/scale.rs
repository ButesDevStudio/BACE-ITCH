// Local streaming replay of a length-prefixed ITCH slice. No feed is loaded
// wholesale. The files have ordinary BCOL0001 / Parquet directories.
use super::*;
use parquet::{
    arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ArrowWriter},
    basic::{Compression, Encoding, ZstdLevel},
    file::properties::{EnabledStatistics, WriterProperties},
};
use std::{
    io::{BufReader, BufWriter, Read, Seek, SeekFrom},
    path::Path,
};

const STRIDE: usize = 36 + 4 * 21;
const FENCE: [&str; 4] = ["raw-pco8", "variant-pco8", "compact", "fence"];
const RACE: [&str; 6] = [
    "raw-pco8",
    "variant-pco8",
    "cluster",
    "lanes",
    "indexed",
    "compact",
];
const CODECS: [&str; 2] = ["raw-pco8", "variant-pco8"];
fn output(dir: &Path, name: &str) -> File {
    let f = File::options()
        .create_new(true)
        .write(true)
        .open(dir.join(name))
        .unwrap();
    #[cfg(target_os = "macos")]
    {
        use std::os::fd::AsRawFd;
        assert_eq!(unsafe { libc::fcntl(f.as_raw_fd(), libc::F_NOCACHE, 1) }, 0);
    }
    f
}

struct ColumnFile {
    f: BufWriter<File>,
    head: Vec<u8>,
    dir: Vec<u8>,
    groups: usize,
}
impl ColumnFile {
    fn append(&mut self, x: &[u8]) {
        let (h, g) = header(x);
        let stride = lanes::pages::stride(x[8]);
        if self.head.is_empty() {
            self.head = x[..h].to_vec();
            self.head[14..18].copy_from_slice(&u32::try_from(self.groups).unwrap().to_le_bytes());
            self.f
                .seek(SeekFrom::Start((h + self.groups * stride) as u64))
                .unwrap();
        }
        assert_eq!(self.head[..14], x[..14]);
        assert_eq!(self.head[18..], x[18..h]);
        self.dir.extend_from_slice(&x[h..h + g * stride]);
        self.f.write_all(&x[h + g * stride..]).unwrap();
    }
    fn finish(mut self) {
        let stride = lanes::pages::stride(self.head[8]);
        assert_eq!(self.dir.len(), self.groups * stride);
        self.f.rewind().unwrap();
        self.f.write_all(&self.head).unwrap();
        self.f.write_all(&self.dir).unwrap();
        self.f.flush().unwrap();
        self.f.get_ref().sync_all().unwrap();
    }
}
fn number(x: &[u8]) -> usize {
    u32::from_le_bytes(x.try_into().unwrap()) as usize
}
fn header(x: &[u8]) -> (usize, usize) {
    assert_eq!(&x[..8], b"BCOL0001");
    (18 + number(&x[10..14]), number(&x[14..18]))
}
// Use the same options as pq-delta. Assert byte identity with that adapter
// on the first group before accepting any timings.
fn props(schema: &arrow::datatypes::Schema, group: usize) -> WriterProperties {
    let mut p = WriterProperties::builder()
        .set_max_row_group_size(group)
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
        .set_encoding(Encoding::PLAIN)
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::Chunk);
    for f in schema.fields() {
        if !matches!(f.name().as_str(), "symbol" | "locate" | "kind") {
            p = p.set_column_encoding(f.name().as_str().into(), Encoding::DELTA_BINARY_PACKED);
        }
    }
    p.build()
}
fn stream(file: &str, from: u64) -> BufReader<File> {
    let mut f = File::open(file).unwrap();
    f.seek(SeekFrom::Start(from)).unwrap();
    BufReader::with_capacity(2 << 20, f)
}
fn be(x: &[u8]) -> u64 {
    x.iter().fold(0u64, |v, &b| (v << 8) | b as u64)
}
struct Window {
    lo: u64,
    hi: u64,
    sym: u64,
    num: u128,
    den: u128,
    count: u64,
}
impl Window {
    fn event(&mut self, t: u64, m: &[u8]) {
        if t < self.lo || t >= self.hi {
            return;
        }
        let sym = be(&m[24..32]);
        if self.count == 0 {
            self.sym = sym
        }
        if self.sym == sym {
            let shares = be(&m[20..24]) as u128;
            self.num += shares * be(&m[32..36]) as u128;
            self.den += shares * 10000;
            self.count += 1
        }
    }
}
pub fn run(args: &[String]) {
    if args[1] == "ingest" {
        return sprint::ingest::run(args);
    }
    if args[1].starts_with("sprint-") {
        return sprint::run(args);
    }
    let file = &args[2];
    let group = args[3].parse::<usize>().unwrap();
    let dir = Path::new(&args[4]);
    let from = args[5].parse::<u64>().unwrap();
    let to = args[6].parse::<u64>().unwrap();
    let rows = args[7].parse::<usize>().unwrap();
    let groups = rows.div_ceil(group);
    let mut input_file = stream(file, from);
    if args[1] == "fence-build" {
        race(dir, file, from, to, rows, group, FENCE);
        return;
    }
    if args[1] == "race-build" {
        race(dir, file, from, to, rows, group, RACE);
        return;
    }
    if matches!(
        args[1].as_str(),
        "scale-check" | "race-check" | "fence-check"
    ) {
        let names: &[&str] = if args[1] == "race-check" {
            &RACE
        } else if args[1] == "fence-check" {
            &FENCE
        } else {
            &["raw-pco8", "variant-pco8", "pq-delta"]
        };
        for &name in names {
            input_file.seek(SeekFrom::Start(from)).unwrap();
            let mut count = 0;
            let mut check = |b: RecordBatch| {
                let restored = input::rebuild(&b);
                let mut original = vec![0; restored.len()];
                input_file.read_exact(&mut original).unwrap();
                assert!(
                    original == restored,
                    "restored data mismatch at row {count}"
                );
                count += b.num_rows();
            };
            let f = File::open(dir.join(name)).unwrap();
            if name == "pq-delta" {
                let p = ParquetRecordBatchReaderBuilder::try_new(f)
                    .unwrap()
                    .with_batch_size(group);
                let schema = p.schema().clone();
                for b in p.build().unwrap() {
                    check(b.unwrap().with_schema(schema.clone()).unwrap())
                }
            } else {
                let mut src = BufReader::new(f);
                let mut h = vec![0; 18];
                src.read_exact(&mut h).unwrap();
                let (n, g) = header(&h);
                assert_eq!(groups, g);
                h.resize(n, 0);
                src.read_exact(&mut h[18..]).unwrap();
                let stride = STRIDE;
                let mut d = vec![0; g * stride];
                src.read_exact(&mut d).unwrap();
                h[14..18].copy_from_slice(&1u32.to_le_bytes());
                for entry in d.chunks_exact(STRIDE) {
                    let size = entry[36..].chunks_exact(4).map(number).sum::<usize>();
                    let mut x = h.clone();
                    x.extend_from_slice(entry);
                    x.resize(n + STRIDE + size, 0);
                    src.read_exact(&mut x[n + STRIDE..]).unwrap();
                    let mut batch = match name {
                        "lanes" | "indexed" | "compact" | "fence" => {
                            lanes::read(Bytes::from(x), None).0
                        }
                        "cluster" => cluster::read(Bytes::from(x), None),
                        _ => codec::read(Bytes::from(x), None),
                    };
                    check(batch.pop().unwrap());
                }
                assert_eq!(
                    src.stream_position().unwrap(),
                    src.get_ref().metadata().unwrap().len()
                );
            }
            assert_eq!(count, rows);
            assert_eq!(input_file.stream_position().unwrap(), to);
            println!(
                "{}",
                json!({"method":name,"verified_bytes":to-from,"verified_rows":count})
            );
        }
        return;
    }
    let mut files = CODECS.map(|name| ColumnFile {
        f: BufWriter::with_capacity(1 << 20, output(dir, name)),
        head: vec![],
        dir: vec![],
        groups,
    });
    let mut parquet = None;
    let mut raw = Vec::with_capacity(12 << 20);
    let mut done = 0;
    let mut queries: Vec<_> = (0..24)
        .map(|i| {
            let lo = 34_200_000_000_000u64 + (2 * i + 1) * 112_500_000_000;
            Window {
                lo,
                hi: lo + 1_000_000_000,
                sym: 0,
                num: 0,
                den: 0,
                count: 0,
            }
        })
        .collect();
    while done < rows {
        let mut take = (rows - done).min(group * 4);
        if rows - done - take < 8 {
            take = rows - done;
        }
        raw.clear();
        for _ in 0..take {
            let mut prefix = [0; 2];
            input_file.read_exact(&mut prefix).unwrap();
            let n = u16::from_be_bytes(prefix) as usize;
            assert!((12..=65).contains(&n));
            raw.extend(prefix);
            let at = raw.len();
            raw.resize(at + n, 0);
            let m = &mut raw[at..];
            input_file.read_exact(m).unwrap();
            if matches!(m[0], b'A' | b'F') {
                let t = be(&m[5..11]);
                if let Some(delta) = t.checked_sub(34_200_000_000_000) {
                    if let Some(q) = queries.get_mut((delta / 225_000_000_000) as usize) {
                        q.event(t, m)
                    }
                }
            }
        }
        let batches = input::batches(&raw, "itch", group);
        assert_eq!(batches[0].schema().metadata()["edges"], "[[],[]]");
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), take);
        if parquet.is_none() {
            let b = &batches[0];
            let mut test =
                ArrowWriter::try_new(Vec::new(), b.schema(), Some(props(&b.schema(), group)))
                    .unwrap();
            test.write(b).unwrap();
            test.flush().unwrap();
            assert!(test.into_inner().unwrap() == pq::encode(&batches[..1], "pq-delta"));
            parquet = Some(
                ArrowWriter::try_new(
                    BufWriter::with_capacity(1 << 20, output(dir, "pq-delta")),
                    b.schema(),
                    Some(props(&b.schema(), group)),
                )
                .unwrap(),
            );
        }
        for (writer, name) in files.iter_mut().zip(CODECS) {
            let x = codec::encode(&batches, name);
            writer.append(&x)
        }
        for b in &batches {
            let p = parquet.as_mut().unwrap();
            p.write(b).unwrap();
            p.flush().unwrap();
        }
        done += take;
        if done % (group * 64) == 0 {
            eprintln!("{done}/{rows} rows");
            std::thread::sleep(std::time::Duration::from_millis(250));
        }
    }
    assert_eq!(input_file.stream_position().unwrap(), to);
    for writer in files {
        writer.finish()
    }
    let mut pqfile = parquet.unwrap().into_inner().unwrap();
    pqfile.flush().unwrap();
    pqfile.get_ref().sync_all().unwrap();
    let queries:Vec<_>=queries.into_iter().map(|q|{assert!(q.count>0&&q.den>0);
        json!({"itch":true,"symbol":q.sym,"start":q.lo,"end":q.hi,"reference":[q.num.to_string(),q.den.to_string(),q.count.to_string()]})
    }).collect();
    println!(
        "{}",
        json!({"rows":rows,"source_bytes":to-from,"from":from,"to":to,"group":group,"groups":groups,"queries":queries})
    );
}

// Same prepared four-group batches, equal turns at every rank. Encoding
// includes in-memory framing. Physical writes and validation are outside.
fn race<const M: usize>(
    dir: &Path,
    source: &str,
    from: u64,
    to: u64,
    rows: usize,
    group: usize,
    methods: [&str; M],
) {
    let mut files = methods.map(|name| ColumnFile {
        f: BufWriter::with_capacity(1 << 20, output(dir, name)),
        head: vec![],
        dir: vec![],
        groups: rows.div_ceil(group),
    });
    let mut src = stream(source, from);
    let mut elapsed = [0u64; M];
    let mut samples = vec![];
    let mut done = 0;
    let mut buf = Vec::with_capacity(12 << 20);
    while done < rows {
        let take = (rows - done).min(4 * group);
        buf.clear();
        for _ in 0..take {
            let mut prefix = [0; 2];
            src.read_exact(&mut prefix).unwrap();
            let n = u16::from_be_bytes(prefix) as usize;
            assert!((12..=65).contains(&n));
            buf.extend(prefix);
            let start = buf.len();
            buf.resize(start + n, 0);
            src.read_exact(&mut buf[start..]).unwrap();
        }
        let data = input::batches(&buf, "itch", group);
        assert_eq!(data[0].schema().metadata()["edges"], "[[],[]]");
        let mut times = [0u64; M];
        for step in 0..M {
            let idx = (samples.len() + step) % M;
            let start = Instant::now();
            let x = match methods[idx] {
                "cluster" => cluster::encode(&data),
                "lanes" => codec::encode(&data, "lanes-pco8"),
                "indexed" => codec::encode(&data, "indexed-pco8"),
                "compact" => codec::encode(&data, "compact-pco8"),
                "fence" => codec::encode(&data, "fence-pco8"),
                name => codec::encode(&data, name),
            };
            times[idx] = start.elapsed().as_nanos() as u64;
            elapsed[idx] += times[idx];
            files[idx].append(&x);
        }
        samples.push(times);
        done += take;
        if samples.len() % 16 == 0 {
            eprintln!("{done}/{rows}");
            std::thread::sleep(std::time::Duration::from_millis(500));
        }
    }
    assert_eq!(src.stream_position().unwrap(), to);
    let mut records = serde_json::Map::new();
    for (idx, writer) in files.into_iter().enumerate() {
        writer.finish();
        let name = methods[idx];
        let size = dir.join(name).metadata().unwrap().len();
        records.insert(name.into(),json!({"bytes":size,"source_bytes":to-from,"typed_bytes":rows*83,"elapsed_ns":elapsed[idx],"samples_ns":samples.iter().map(|x|x[idx]).collect::<Vec<_>>()}));
    }
    println!("{}", serde_json::Value::Object(records));
}

#[path = "sprint.rs"]
pub mod sprint;
pub fn pq_query(file: query::Source, q: &query::Filter, group: usize) -> lanes::fence::Stats {
    let mut s = lanes::fence::Stats::default();
    let data = pq::read(file, Some(q), group);
    for b in data {
        let t = b
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .values();
        let sy = b
            .column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .values();
        let qty = b
            .column(2)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap()
            .values();
        let pr = b
            .column(3)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap()
            .values();
        let kind = b
            .column(4)
            .as_any()
            .downcast_ref::<UInt8Array>()
            .unwrap()
            .values();
        s.candidates += t.len();
        s.blocks += 1;
        for i in 0..t.len() {
            if (q.symbol == u64::MAX || sy[i] == q.symbol)
                && t[i] >= q.start
                && t[i] < q.end
                && matches!(kind[i], b'A' | b'F')
            {
                s.answer[0] += qty[i] as u128 * pr[i] as u128;
                s.answer[1] += qty[i] as u128 * 10000;
                s.answer[2] += 1
            }
        }
    }
    s
}
