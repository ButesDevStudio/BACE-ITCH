// Isolate the cost of fetching compressed stock locate and side in variant
// ITCH archives. Only the control gets preloaded Bytes. Both arms still
// decode both fields and reconstruct from the beginning of each block.
use super::*;
use parquet::{
    errors::Result as PResult,
    file::reader::{ChunkReader, Length},
};
use std::{
    io::{Read, Seek, SeekFrom},
    os::unix::fs::FileExt,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
};

struct Dependency {
    offset: u64,
    len: usize,
    side: bool,
    control: Option<Bytes>,
    requests: AtomicU64,
    returned: AtomicU64,
    ns: AtomicU64,
}

fn plan(path: &str, q: &query::Filter, original: bool) -> (Vec<Dependency>, u64, usize) {
    assert!(q.itch && q.projection() == 5);
    let mut file = File::open(path).unwrap();
    let mut header = [0; 18];
    file.read_exact(&mut header).unwrap();
    assert_eq!(&header[..8], b"BCOL0001");
    assert_eq!(header[8], 6);
    let word = |s: &[u8]| u32::from_le_bytes(s.try_into().unwrap()) as usize;
    let meta = word(&header[10..14]);
    let groups = word(&header[14..18]);
    const STRIDE: usize = 36 + 21 * 4;
    file.seek(SeekFrom::Current(meta as i64)).unwrap();
    let mut dir = vec![0; groups * STRIDE];
    file.read_exact(&mut dir).unwrap();
    let mut offset = (18 + meta + dir.len()) as u64;
    let mut expected = offset;
    let mut rows = 0;
    let mut deps = Vec::new();
    for entry in dir.chunks_exact(STRIDE) {
        let bound = |i: usize| u64::from_le_bytes(entry[i..i + 8].try_into().unwrap());
        let selected = q.overlap(bound(4), bound(12), bound(20), bound(28));
        if selected {
            rows += word(&entry[..4]);
        }
        for (j, l) in entry[36..].chunks_exact(4).enumerate() {
            let len = word(l);
            if selected && j < 5 {
                expected += len as u64;
            }
            // Fixed variant always uses SYMBOL and LAST, unlike sample/narrow.
            // No tag probes here, to avoid pre-reading any payload in live mode.
            if selected && matches!(j, 5 | 15) {
                assert!(len > 0);
                let control = (!original).then(|| {
                    let mut buf = vec![0; len];
                    file.read_exact_at(&mut buf, offset).unwrap();
                    Bytes::from(buf)
                });
                if original {
                    expected += len as u64;
                }
                deps.push(Dependency {
                    offset,
                    len,
                    side: j == 15,
                    control,
                    requests: AtomicU64::new(0),
                    returned: AtomicU64::new(0),
                    ns: AtomicU64::new(0),
                });
            }
            offset += len as u64;
        }
    }
    assert_eq!(offset, file.metadata().unwrap().len());
    assert!(
        !deps.is_empty(),
        "dependency experiment needs a matching group"
    );
    (deps, expected, rows)
}

struct Probe<'a> {
    file: query::Source,
    deps: &'a [Dependency],
}
impl Length for Probe<'_> {
    fn len(&self) -> u64 {
        self.file.len()
    }
}
impl ChunkReader for Probe<'_> {
    type T = query::Source;
    fn get_read(&self, start: u64) -> PResult<Self::T> {
        self.file.get_read(start)
    }
    fn get_bytes(&self, start: u64, len: usize) -> PResult<Bytes> {
        let Ok(i) = self.deps.binary_search_by_key(&start, |d| d.offset) else {
            return self.file.get_bytes(start, len);
        };
        let d = &self.deps[i];
        assert_eq!(d.len, len);
        let start_time = Instant::now();
        let bytes = match &d.control {
            Some(bytes) => bytes.clone(),
            None => self.file.get_bytes(start, len)?,
        };
        let ns = start_time.elapsed().as_nanos() as u64;
        d.ns.fetch_add(ns, Relaxed);
        d.requests.fetch_add(1, Relaxed);
        d.returned.fetch_add(bytes.len() as u64, Relaxed);
        Ok(bytes)
    }
}

pub fn measure(
    path: &str,
    q: &query::Filter,
    original: bool,
    planning_copy: &str,
) -> serde_json::Value {
    let (deps, expected, rows) = plan(planning_copy, q, original);
    let ((answer, bytes, scanned), mut m) = super::measure(|| {
        let file = query::Source::open(path, true);
        let data = codec::read(
            Probe {
                file: file.clone(),
                deps: &deps,
            },
            Some(q),
        );
        let result = (
            q.compute(&data),
            file.bytes_read(),
            data.iter().map(|b| b.num_rows()).sum::<usize>(),
        );
        drop(data);
        drop(file);
        result
    });
    assert_eq!(bytes, expected);
    m["answer"] = json!(answer.map(|v| v.to_string()));
    m["bytes_read"] = json!(bytes);
    m["rows_scanned"] = json!(scanned);
    m["rows_decoded"] = json!(rows);
    for (side, name) in [(false, "locate"), (true, "side")] {
        let (mut size, mut elapsed, mut count) = (0u64, 0u64, 0u64);
        for d in deps.iter().filter(|d| d.side == side) {
            assert_eq!(d.requests.load(Relaxed), 1);
            assert_eq!(d.returned.load(Relaxed), d.len as u64);
            size += d.len as u64;
            elapsed += d.ns.load(Relaxed);
            count += 1;
        }
        assert_eq!(count as usize, deps.len() / 2);
        m[format!("{name}_bytes")] = json!(size);
        m[format!("{name}_ns")] = json!(elapsed);
        m[format!("{name}_requests")] = json!(count);
    }
    m
}
