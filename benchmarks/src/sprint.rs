// Private validation driver. Keep the original raw bytes and expected query
// triplets independent from the Arrow representation and all query engines.
use super::*;
fn hybrid(schema: &arrow::datatypes::Schema, group: usize) -> WriterProperties {
    let mut p = WriterProperties::builder()
        .set_max_row_group_size(group)
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_dictionary_enabled(false);
    for field in schema.fields() {
        let path = field.name().as_str().into();
        p = match field.name().as_str() {
            "symbol" | "locate" | "kind" | "byte0" => p.set_column_dictionary_enabled(path, true),
            "ns_since_midnight" | "tracking" | "word0" => {
                p.set_column_encoding(path, Encoding::DELTA_BINARY_PACKED)
            }
            _ => p.set_column_encoding(path, Encoding::BYTE_STREAM_SPLIT),
        }
    }
    p.build()
}
fn batch(src: &mut BufReader<File>, take: usize, buf: &mut Vec<u8>, qs: &mut [Window]) {
    buf.clear();
    for _ in 0..take {
        let mut prefix = [0u8; 2];
        src.read_exact(&mut prefix).unwrap();
        let size = u16::from_be_bytes(prefix) as usize;
        assert!((12..=65).contains(&size));
        buf.extend(prefix);
        let p = buf.len();
        buf.resize(p + size, 0);
        let x = &mut buf[p..];
        src.read_exact(x).unwrap();
        if matches!(x[0], b'A' | b'F') {
            let t = be(&x[5..11]);
            if let Some(dt) = t.checked_sub(34_200_000_000_000) {
                if let Some(q) = qs.get_mut((dt / 225_000_000_000) as usize) {
                    q.event(t, x)
                }
            }
        }
    }
}
fn column(dir: &Path, name: &str, groups: usize) -> ColumnFile {
    ColumnFile {
        f: BufWriter::with_capacity(1 << 20, output(dir, name)),
        head: vec![],
        dir: vec![],
        groups,
    }
}
fn encode(name: &str, data: &[RecordBatch]) -> Vec<u8> {
    let id = if name.starts_with("raw-pco") {
        name.into()
    } else {
        format!("{name}-pco8")
    };
    codec::encode(data, &id)
}
pub fn run(args: &[String]) {
    let (src, dir) = (&args[2], Path::new(&args[4]));
    let group: usize = args[3].parse().unwrap();
    let from: u64 = args[5].parse().unwrap();
    let to: u64 = args[6].parse().unwrap();
    let count: usize = args[7].parse().unwrap();
    let methods = args[8].split(',').collect::<Vec<_>>();
    let groups = count.div_ceil(group);
    if args[1] == "sprint-check" {
        for name in methods {
            check(src, dir, name, from, to, count, group);
        }
        return;
    }
    let mut raw = stream(src, from);
    let mut buf = Vec::with_capacity(12 << 20);
    let mut qs = (0..24)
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
        .collect::<Vec<_>>();
    let mut files = methods
        .iter()
        .map(|&name| (name != "pq-hybrid").then(|| column(dir, name, groups)))
        .collect::<Vec<_>>();
    let mut pqout = methods
        .contains(&"pq-hybrid")
        .then(|| BufWriter::with_capacity(1 << 20, output(dir, "pq-hybrid")));
    let mut pq = None;
    let mut times = vec![Vec::new(); methods.len()];
    let mut done = 0;
    while done < count {
        let mut take = (count - done).min(4 * group);
        if count - done - take < 8 {
            take = count - done
        }
        batch(&mut raw, take, &mut buf, &mut qs);
        let data = input::batches(&buf, "itch", group);
        assert_eq!(data[0].schema().metadata()["edges"], "[[],[]]");
        assert_eq!(data.iter().map(|b| b.num_rows()).sum::<usize>(), take);
        let shift = times[0].len();
        for step in 0..methods.len() {
            let i = (step + shift) % methods.len();
            let start = Instant::now();
            if let Some(file) = files[i].as_mut() {
                let x = encode(methods[i], &data);
                times[i].push(start.elapsed().as_nanos() as u64);
                file.append(&x);
            } else {
                let a = pq.get_or_insert_with(|| {
                    ArrowWriter::try_new(
                        Vec::new(),
                        data[0].schema(),
                        Some(hybrid(&data[0].schema(), group)),
                    )
                    .unwrap()
                });
                for b in &data {
                    a.write(b).unwrap();
                    a.flush().unwrap();
                }
                if done + take == count {
                    a.finish().unwrap();
                }
                times[i].push(start.elapsed().as_nanos() as u64);
                pqout.as_mut().unwrap().write_all(a.inner()).unwrap();
                a.inner_mut().clear();
            }
        }
        done += take;
        if shift % 16 == 15 {
            eprintln!("{done}/{count}");
            std::thread::sleep(std::time::Duration::from_millis(300));
        }
    }
    assert_eq!(raw.stream_position().unwrap(), to);
    if let Some(mut f) = pqout {
        f.flush().unwrap();
        f.get_ref().sync_all().unwrap();
    }
    let mut records = serde_json::Map::new();
    for (i, file) in files.into_iter().enumerate() {
        if let Some(f) = file {
            f.finish();
        }
        let name = methods[i];
        let size = dir.join(name).metadata().unwrap().len();
        records.insert(name.into(),json!({"bytes":size,"source_bytes":to-from,"typed_bytes":count*83,"elapsed_ns":times[i].iter().sum::<u64>(),"samples_ns":times[i]}));
    }
    let queries=qs.iter().map(|q|json!({"itch":true,"symbol":q.sym,"start":q.lo,"end":q.hi,"reference":[q.num.to_string(),q.den.to_string(),q.count.to_string()]})).collect::<Vec<_>>();
    serde_json::to_writer(output(dir,"manifest.json"),&json!({"queries":queries,"from":from,"to":to,"source_bytes":to-from,"rows":count,"group":group,"groups":groups})).unwrap();
    println!("{}", serde_json::Value::Object(records));
}
fn check(src: &str, dir: &Path, name: &str, from: u64, to: u64, count: usize, group: usize) {
    let mut orig = stream(src, from);
    let mut rows = 0;
    let mut verify = |b: RecordBatch| {
        let restored = input::rebuild(&b);
        let mut x = vec![0; restored.len()];
        orig.read_exact(&mut x).unwrap();
        assert!(restored == x, "wire mismatch for {name} at row {rows}");
        rows += b.num_rows();
    };
    let t = Instant::now();
    let f = File::open(dir.join(name)).unwrap();
    let mut ns = 0u64;
    if name == "pq-hybrid" {
        let build = ParquetRecordBatchReaderBuilder::try_new(f)
            .unwrap()
            .with_batch_size(group);
        let schema = build.schema().clone();
        let mut read = build.build().unwrap();
        ns += t.elapsed().as_nanos() as u64;
        loop {
            let start = Instant::now();
            let Some(b) = read.next() else { break };
            let b = b.unwrap().with_schema(schema.clone()).unwrap();
            ns += start.elapsed().as_nanos() as u64;
            verify(b);
        }
    } else {
        let mut file = BufReader::new(f);
        let mut h = vec![0u8; 18];
        file.read_exact(&mut h).unwrap();
        let (head, groups) = header(&h);
        let stride = lanes::pages::stride(h[8]);
        assert_eq!(groups, count.div_ceil(group));
        h.resize(head, 0);
        file.read_exact(&mut h[18..]).unwrap();
        h[14..18].copy_from_slice(&1u32.to_le_bytes());
        let mut table = vec![0; stride * groups];
        file.read_exact(&mut table).unwrap();
        ns += t.elapsed().as_nanos() as u64;
        for e in table.chunks_exact(stride) {
            let start = Instant::now();
            let size = if stride == 48 {
                number(&e[44..])
            } else {
                e[36..].chunks_exact(4).map(number).sum()
            };
            let mut x = h.clone();
            x.extend(e);
            x.resize(head + stride + size, 0);
            file.read_exact(&mut x[head + stride..]).unwrap();
            let mut result = if h[8] == 1 {
                codec::read(Bytes::from(x), None)
            } else {
                lanes::read(Bytes::from(x), None).0
            };
            assert_eq!(result.len(), 1);
            ns += start.elapsed().as_nanos() as u64;
            verify(result.pop().unwrap());
        }
        assert_eq!(
            file.stream_position().unwrap(),
            file.get_ref().metadata().unwrap().len()
        );
    }
    assert_eq!(orig.stream_position().unwrap(), to);
    assert_eq!(rows, count);
    println!(
        "{}",
        json!({"method":name,"decode_ns":ns,"typed_decode_mb_s":rows as f64*83e3/ns as f64,"verified_rows":rows,"verified_bytes":to-from,"process_peak_bytes":cpu().2})
    );
}
#[path = "ingest.rs"]
pub mod ingest;

pub fn emit(a: &[String]) {
    let mut raw = stream(&a[2], a[3].parse().unwrap());
    let mut left: usize = a[5].parse().unwrap();
    let mut buf = vec![];
    let mut writer = None;
    while left > 0 {
        let mut take = left.min(262144);
        if left > take && left - take < 8 {
            take -= 8;
        }
        batch(&mut raw, take, &mut buf, &mut []);
        let data = input::batches(&buf, "itch", 65536);
        assert_eq!(data[0].schema().metadata()["edges"], "[[],[]]");
        let w = writer.get_or_insert_with(|| {
            arrow_ipc::writer::StreamWriter::try_new(std::io::stdout(), &data[0].schema()).unwrap()
        });
        for b in data {
            w.write(&b).unwrap();
        }
        left -= take;
    }
    assert_eq!(raw.stream_position().unwrap(), a[4].parse::<u64>().unwrap());
    writer.unwrap().finish().unwrap();
}

// Same validated raw block parser and 65,536-event batches as the opt-in
// v1 writer. The nested prepared timer charges assembly and write syscalls,
// including directory patching, with sync_all in raw wall time only.
#[cfg(feature = "checked-pages")]
pub fn mission_control(a: &[String]) {
    let method = &a[2];
    assert!(matches!(
        method.as_str(),
        "raw-pco0" | "raw-pco4" | "raw-pco8" | "raw-pco12" | "fusion"
    ));
    let group: usize = a.get(8).map(|v| v.parse().unwrap()).unwrap_or(65536);
    assert!(matches!(group, 16384 | 65536 | 262144) && (method != "fusion" || group == 65536));
    let from: u64 = a[4].parse().unwrap();
    let to: u64 = a[5].parse().unwrap();
    let count: usize = a[6].parse().unwrap();
    // The typed parser receives exact frame counts, even for short tails.
    let typed = cfg!(feature = "typed-itch") && method.starts_with("raw-pco");
    assert!(
        count > 0 && (typed || (count >= 8 && (count % group == 0 || count % group >= 8))),
        "unsupported short control tail"
    );
    let path = Path::new(&a[7]).join(method);
    let mut r = stream(&a[3], from).take(to - from);
    let mut buf = vec![];
    let mut rows = 0;
    let t = Instant::now();
    let mut file = ColumnFile {
        f: BufWriter::with_capacity(1 << 20, File::create_new(&path).unwrap()),
        head: vec![],
        dir: vec![],
        groups: count.div_ceil(group),
    };
    let mut prep = t.elapsed();
    loop {
        let n = container::frames(&mut r, &mut buf, group).unwrap();
        if n == 0 {
            break;
        }
        assert!(typed || n >= 8);
        let data = input::aligned(&buf, n, group);
        assert_eq!(data[0].schema().metadata()["edges"], "[[],[]]");
        let start = Instant::now();
        file.append(&encode(method, &data));
        prep += start.elapsed();
        rows += n;
    }
    assert_eq!(rows, count);
    assert_eq!(r.limit(), 0);
    let start = Instant::now();
    assert_eq!(
        file.dir.len(),
        file.groups * lanes::pages::stride(file.head[8])
    );
    file.f.rewind().unwrap();
    file.f.write_all(&file.head).unwrap();
    file.f.write_all(&file.dir).unwrap();
    file.f.flush().unwrap();
    prep += start.elapsed();
    file.f.get_ref().sync_all().unwrap();
    let wall = t.elapsed();
    println!(
        "{}",
        json!({"messages":rows,"archive_bytes":path.metadata().unwrap().len(),"source_bytes":to-from,"encode_ns":prep.as_nanos() as u64,"ingest_ns":wall.as_nanos() as u64})
    );
}
