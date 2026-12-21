// Private experimental framing. CRC32C detects accidental corruption, not
// hostile edits. Use only trusted locally generated archives. Little endian.
// Header BACEITCH + u32 version. Each record has u32 sequence, rows,
// original length, payload length, original CRC32C, CRC32C(first 20 bytes
// and payload), then payload. An empty record terminates the archive.
// Rows 1..7 are a literal tail. Rows 8..65536 use one BCOL stage 11 group.
use super::*;
use io::Result;
#[cfg(feature = "checked-pages")]
#[path = "checked.rs"]
pub mod checked;
#[cfg(feature = "parallel-restore")]
#[path = "wire_workers.rs"]
mod wire_workers;
use std::{
    fs,
    io::{self, BufRead, BufReader, Read, Seek},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};
const HEADER: &[u8] = b"BACEITCH\x01\0\0\0";
const GROUP: usize = 65536;
const MAX: usize = 16 * 1024 * 1024;
const HELP: &str = "Private BACE ITCH v1 (experimental, trusted local files only)
  convert INPUT.itch OUTPUT.bace
  inspect INPUT.bace
  verify INPUT.bace [ORIGINAL.itch]
  restore INPUT.bace OUTPUT.itch
  recover INPUT.bace OUTPUT.itch
  query INPUT.bace SYMBOL START_NS END_NS
Only complete, supported 2-byte big-endian length-prefixed ITCH messages.
Outputs must be new files. Conversion re-reads and compares every byte.
Inspect validates the wrapper and stored CRCs. Verify also decodes all blocks.
CRC32C detects damage but does not authenticate an archive. Keep originals.";
#[allow(dead_code)]
pub(crate) mod wire {
    include!("layout.rs");
    pub fn valid(n: u8, k: u8) -> bool {
        layout(u16::from_be_bytes([n, k])).is_some()
    }
}
fn invalid(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}
fn check(ok: bool, msg: &str) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(invalid(msg))
    }
}
// Castagnoli with the same initial/final complement on both paths.
#[cfg(all(target_arch = "aarch64", feature = "checked-pages"))]
#[target_feature(enable = "crc")]
unsafe fn hw_crc(a: &[u8], b: &[u8]) -> u32 {
    use std::arch::aarch64::{__crc32cb, __crc32cd};
    let mut c = u32::MAX;
    for data in [a, b] {
        let mut chunks = data.chunks_exact(8);
        for v in &mut chunks {
            c = __crc32cd(c, u64::from_le_bytes(v.try_into().unwrap()));
        }
        for &v in chunks.remainder() {
            c = __crc32cb(c, v);
        }
    }
    !c
}
pub(crate) fn crc(a: &[u8], b: &[u8]) -> u32 {
    #[cfg(feature = "ingest-trace")]
    let _guard_crc = crate::ingest_trace::enter(crate::ingest_trace::Stage::Crc);

    #[cfg(all(target_arch = "aarch64", feature = "checked-pages"))]
    if std::arch::is_aarch64_feature_detected!("crc") {
        // SAFETY: guarded at runtime, no raw memory operations.
        return unsafe { hw_crc(a, b) };
    }
    scalar_crc(a, b)
}
fn scalar_crc(a: &[u8], b: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut t = [0; 256];
        let mut i = 0;
        while i < 256 {
            let mut v = i as u32;
            let mut k = 0;
            while k < 8 {
                v = (v >> 1) ^ (0x82f63b78 & 0u32.wrapping_sub(v & 1));
                k += 1;
            }
            t[i] = v;
            i += 1;
        }
        t
    };
    let mut c = u32::MAX;
    for &v in a.iter().chain(b) {
        c = TABLE[((c as u8) ^ v) as usize] ^ (c >> 8);
    }
    !c
}
fn word(s: &[u8]) -> usize {
    u32::from_le_bytes(s[..4].try_into().unwrap()) as usize
}
pub(crate) fn block(r: &mut impl BufRead, raw: &mut Vec<u8>) -> Result<usize> {
    frames(r, raw, GROUP)
}
pub(crate) fn frames(r: &mut impl BufRead, raw: &mut Vec<u8>, limit: usize) -> Result<usize> {
    #[cfg(feature = "ingest-trace")]
    let _guard_frame = crate::ingest_trace::enter(crate::ingest_trace::Stage::Frame);

    raw.clear();
    let mut n = 0;
    while n < limit && !r.fill_buf()?.is_empty() {
        let mut h = [0; 3];
        r.read_exact(&mut h)?;
        check(
            h[0] == 0 && wire::valid(h[1], h[2]),
            "unsupported ITCH message or invalid length",
        )?;
        raw.extend(h);
        let pos = raw.len();
        raw.resize(pos + h[1] as usize - 1, 0);
        r.read_exact(&mut raw[pos..])?;
        n += 1;
    }
    Ok(n)
}
fn pack(r: &mut impl BufRead, w: &mut impl Write) -> Result<()> {
    w.write_all(HEADER)?;
    let mut raw = Vec::new();
    for seq in 0..u32::MAX {
        let n = block(r, &mut raw)?;
        let coded;
        let payload = if n < 8 {
            raw.as_slice()
        } else {
            coded = std::panic::catch_unwind(|| {
                let data = input::batches(&raw, "itch", GROUP);
                codec::encode(&data, "fence-pco8")
            })
            .map_err(|_| invalid("ITCH encode failed"))?;
            coded.as_slice()
        };
        check(payload.len() <= MAX, "block exceeds maximum size")?;
        let mut h = [0; 20];
        for (s, v) in h.chunks_exact_mut(4).zip([
            seq,
            n as u32,
            raw.len() as u32,
            payload.len() as u32,
            crc(&raw, &[]),
        ]) {
            s.copy_from_slice(&v.to_le_bytes())
        }
        w.write_all(&h)?;
        w.write_all(&crc(&h, payload).to_le_bytes())?;
        w.write_all(payload)?;
        if n == 0 {
            return Ok(());
        }
    }
    Err(invalid("too many blocks"))
}

fn decode(payload: Vec<u8>, n: usize) -> Result<Vec<u8>> {
    if n < 8 {
        return Ok(payload);
    }
    #[cfg(feature = "checked-pages")]
    if matches!(payload.get(8), Some(26 | 27)) {
        return Ok(input::rebuild(&checked::typed(payload, n)?));
    }
    check(
        payload.len() >= 138 && &payload[..10] == b"BCOL0001\x0b\x08" && word(&payload[14..]) == 1,
        "bad inner header",
    )?;
    let dir = 18 + word(&payload[10..]);
    check(
        dir <= 4114 && dir + 120 <= payload.len() && word(&payload[dir..]) == n,
        "bad inner directory",
    )?;
    let lengths = &payload[dir + 36..dir + 120];
    check(
        lengths.chunks_exact(4).map(word).sum::<usize>() == payload.len() - dir - 120,
        "bad column sizes",
    )?;
    let meta: serde_json::Value =
        serde_json::from_slice(&payload[18..dir]).map_err(|_| invalid("bad schema"))?;
    check(
        meta["format"] == "itch" && meta["edges"] == "[[],[]]",
        "invalid schema or partial ITCH records",
    )?;
    std::panic::catch_unwind(|| {
        let batches = lanes::read(Bytes::from(payload), None).0;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), n);
        input::rebuild(&batches[0])
    })
    .map_err(|_| invalid("inner decode failed"))
}
// Wire reconstruction and output checks are identical in both modes.
// Payload framing and the outer CRC were already validated by records().
fn decode_wire(h: &[u8; 24], payload: Vec<u8>, wire: &mut Vec<u8>) -> Result<()> {
    let n = word(&h[4..]);
    #[cfg(feature = "fast-wire")]
    if n >= 8 && matches!(payload.get(8), Some(26 | 27)) {
        let b = checked::typed(payload, n)?;
        check(
            input::wire_out::rebuild_into(&b, wire, word(&h[8..])),
            "invalid ITCH wire fields",
        )?;
    } else {
        *wire = decode(payload, n)?;
    }
    #[cfg(not(feature = "fast-wire"))]
    {
        *wire = decode(payload, n)?;
    }
    check(
        wire.len() == word(&h[8..]) && crc(wire, &[]) as usize == word(&h[16..]),
        "restored block checksum mismatch",
    )?;
    if n < 8 {
        let mut rest = &wire[..];
        check(block(&mut rest, &mut Vec::new())? == n, "bad literal tail")?;
    }
    Ok(())
}

// Only the coordinator can consume source bytes or write restored bytes.
fn commit_wire(
    wire: &[u8],
    original: &mut Option<&mut dyn BufRead>,
    cmp: &mut Vec<u8>,
    w: &mut dyn Write,
) -> Result<()> {
    if let Some(src) = original.as_mut() {
        cmp.resize(wire.len(), 0);
        src.read_exact(cmp)?;
        check(
            cmp.as_slice() == wire,
            "restored bytes differ from original",
        )?;
    }
    w.write_all(wire)
}

fn segment(
    r: &mut impl BufRead,
    decode_all: bool,
    original: &mut Option<&mut dyn BufRead>,
    w: &mut dyn Write,
    workers: usize,
) -> Result<serde_json::Value> {
    #[cfg(feature = "parallel-restore")]
    if decode_all && workers > 1 {
        return wire_workers::segment(r, original, w, workers);
    }
    debug_assert_eq!(workers, 1);
    let mut wire = Vec::new();
    let mut cmp = Vec::new();
    records(r, decode_all, original.is_some(), |h, payload| {
        decode_wire(&h, payload, &mut wire)?;
        commit_wire(&wire, original, &mut cmp, w)
    })
}

// The serial parser owns the segment header, block order, stored CRCs,
// archive offsets, short-tail rules and canonical terminal directory.
fn records(
    r: &mut impl BufRead,
    decode_all: bool,
    source_compared: bool,
    mut emit: impl FnMut([u8; 24], Vec<u8>) -> Result<()>,
) -> Result<serde_json::Value> {
    let mut header = [0; 12];
    r.read_exact(&mut header)?;
    check(header == HEADER, "invalid BACE ITCH magic or version")?;
    let (mut rows, mut size, mut archive, mut tail) = (0u64, 0u64, 12u64, 0usize);
    #[cfg(feature = "checked-pages")]
    let mut directory = Vec::new();
    for seq in 0..u32::MAX {
        let mut h = [0; 24];
        r.read_exact(&mut h)?;
        let (n, raw_len, len) = (word(&h[4..]), word(&h[8..]), word(&h[12..]));
        check(
            word(&h) == seq as usize
                && n <= GROUP
                && len <= MAX
                && (14 * n..=52 * n).contains(&raw_len),
            "invalid block order or size",
        )?;
        check(
            if n == 0 && cfg!(feature = "checked-pages") {
                true
            } else if n < 8 {
                len == raw_len
            } else {
                len >= 101
            },
            "invalid payload size",
        )?;
        let mut payload = vec![0; len];
        r.read_exact(&mut payload)?;
        check(
            crc(&h[..20], &payload) as usize == word(&h[20..]),
            "block checksum mismatch",
        )?;
        archive += 24 + len as u64;
        if n == 0 {
            check(word(&h[16..]) == 0, "invalid footer")?;
            #[cfg(feature = "checked-pages")]
            if len != 0 || !directory.is_empty() && rows >= 8 {
                check(
                    directory.len() == seq as usize * checked::WIDTH
                        && payload == checked::finish(&directory, archive - 24 - len as u64)?,
                    "missing or inconsistent v1 page directory",
                )?;
            }
            let label = if len == 0 {
                "fence-pco8"
            } else if len >= 24 && &payload[len-24..len-16] == b"BTIME027" {
                "fusion-pco8-ap1"
            } else {
                "fusion-pco8"
            };
            return Ok(
                json!({"format":"BACEITCH","version":1,"codec":label,"blocks":seq,"messages":rows,"source_bytes":size,"archive_bytes":archive,"literal_tail_rows":tail,"decoded":decode_all,"source_compared":source_compared}),
            );
        }
        check(rows % GROUP as u64 == 0, "block after short final group")?;
        #[cfg(feature = "checked-pages")]
        if matches!(payload.get(8), Some(26 | 27)) && n >= 8 || n < 8 {
            if n >= 8 || !directory.is_empty() || seq == 0 {
                check(
                    directory.len() == seq as usize * checked::WIDTH
                        && directory.len() + checked::WIDTH <= MAX,
                    "mixed codec in segment",
                )?;
                directory.extend_from_slice(&checked::entry(&payload, n, archive - len as u64)?);
            }
        } else {
            check(directory.is_empty(), "mixed codec in a single segment")?;
        }
        if n < 8 {
            tail = n
        }
        if decode_all {
            emit(h, payload)?;
        }
        rows += n as u64;
        size += raw_len as u64;
    }
    Err(invalid("missing footer"))
}

fn scan(
    r: &mut impl BufRead,
    decode_all: bool,
    original: Option<&mut dyn BufRead>,
    w: &mut dyn Write,
) -> Result<serde_json::Value> {
    scan_segments(r, decode_all, original, w, false)
}
fn scan_segments(
    r: &mut impl BufRead,
    decode_all: bool,
    original: Option<&mut dyn BufRead>,
    w: &mut dyn Write,
    recover: bool,
) -> Result<serde_json::Value> {
    #[cfg(feature = "parallel-restore")]
    let workers = if decode_all {
        wire_workers::count(std::env::var_os("BACE_DECODE_WORKERS"))?
    } else {
        1
    };
    #[cfg(not(feature = "parallel-restore"))]
    let workers = 1;
    scan_with_workers(r, decode_all, original, w, recover, workers)
}

fn scan_with_workers(
    r: &mut impl BufRead,
    decode_all: bool,
    mut original: Option<&mut dyn BufRead>,
    w: &mut dyn Write,
    recover: bool,
    workers: usize,
) -> Result<serde_json::Value> {
    let mut result = json!({"format":"BACEITCH","version":1,"codec":"fence-pco8","blocks":0,"messages":0,"source_bytes":0,"archive_bytes":0,"literal_tail_rows":0,"decoded":decode_all,"source_compared":original.is_some(),"segments":0});
    let mut segments = 0u64;
    loop {
        let part = match segment(r, decode_all, &mut original, w, workers) {
            Ok(part) => part,
            Err(e)
                if recover
                    && segments > 0
                    && matches!(
                        e.kind(),
                        io::ErrorKind::UnexpectedEof | io::ErrorKind::InvalidData
                    ) =>
            {
                result["damage"] = json!(e.to_string());
                break;
            }
            Err(e) => {
                return Err(io::Error::new(
                    e.kind(),
                    format!(
                        "segment {} at byte {}: {e}",
                        segments + 1,
                        result["archive_bytes"]
                    ),
                ))
            }
        };
        for field in [
            "blocks",
            "messages",
            "source_bytes",
            "archive_bytes",
            "literal_tail_rows",
        ] {
            result[field] = json!(result[field].as_u64().unwrap() + part[field].as_u64().unwrap());
        }
        if segments == 0 {
            result["codec"] = part["codec"].clone();
        } else if result["codec"] != part["codec"] {
            result["codec"] = json!("mixed");
        }
        segments += 1;
        result["segments"] = json!(segments);
        if r.fill_buf()?.is_empty() {
            break;
        }
    }
    if let Some(src) = original.as_mut() {
        check(src.fill_buf()?.is_empty(), "original contains extra bytes")?
    }
    #[cfg(feature = "parallel-restore")]
    if decode_all {
        result["decode_workers"] = json!(workers);
    }
    Ok(result)
}
struct Price {
    symbol: [u8; 8],
    start: u64,
    end: u64,
    totals: [u128; 3],
}
impl Price {
    fn new(ticker: &str, start: &str, end: &str) -> Result<Self> {
        check(
            ticker.is_ascii() && !ticker.is_empty() && ticker.len() <= 8,
            "expected 1-8 ASCII ticker bytes",
        )?;
        let mut symbol = [b' '; 8];
        symbol[..ticker.len()].copy_from_slice(ticker.as_bytes());
        let start = start.parse().map_err(|_| invalid("invalid start"))?;
        let end = end.parse().map_err(|_| invalid("invalid end"))?;
        check(start < end, "expected start < end")?;
        Ok(Self {
            symbol,
            start,
            end,
            totals: [0; 3],
        })
    }
}
// scan writes one complete verified group per call, including literal tails.
impl Write for Price {
    fn write(&mut self, mut b: &[u8]) -> Result<usize> {
        let len = b.len();
        while !b.is_empty() {
            check(
                b.len() >= 3 && b[0] == 0 && wire::valid(b[1], b[2]),
                "invalid query message",
            )?;
            let end = 2 + b[1] as usize;
            check(end <= b.len(), "short query message")?;
            let m = &b[2..end];
            b = &b[end..];
            if !matches!(m[0], b'A' | b'F') || m[24..32] != self.symbol {
                continue;
            }
            let t = m[5..11].iter().fold(0u64, |v, &x| v << 8 | x as u64);
            if t >= self.start && t < self.end {
                let shares = u32::from_be_bytes(m[20..24].try_into().unwrap()) as u128;
                let price = u32::from_be_bytes(m[32..36].try_into().unwrap()) as u128;
                self.totals[0] += shares * price;
                self.totals[1] += shares * 10000;
                self.totals[2] += 1;
            }
        }
        Ok(len)
    }
    fn flush(&mut self) -> Result<()> {
        Ok(())
    }
}

// Consume only on success. A later damaged segment invalidates earlier callbacks.
pub(crate) fn projected(
    path: &str,
    q: &query::Filter,
    emit: impl FnMut(RecordBatch) -> Result<()>,
) -> Result<()> {
    check(q.itch && q.start < q.end, "invalid ITCH projection")?;
    struct Sink<'a, F>(&'a query::Filter, F);
    impl<F: FnMut(RecordBatch) -> Result<()>> Write for Sink<'_, F> {
        fn write(&mut self, mut b: &[u8]) -> Result<usize> {
            let len = b.len();
            let (mut times, mut qty, mut prices, mut kinds) = (vec![], vec![], vec![], vec![]);
            while !b.is_empty() {
                check(
                    b.len() >= 3 && b[0] == 0 && wire::valid(b[1], b[2]),
                    "invalid projection message",
                )?;
                let end = 2 + b[1] as usize;
                check(end <= b.len(), "short projection message")?;
                let m = &b[2..end];
                b = &b[end..];
                if !matches!(m[0], b'A' | b'F') || m[24..32] != self.0.symbol.to_be_bytes() {
                    continue;
                }
                let t = m[5..11].iter().fold(0u64, |v, &x| v << 8 | x as u64);
                if t >= self.0.start && t < self.0.end {
                    times.push(t);
                    kinds.push(m[0]);
                    qty.push(u32::from_be_bytes(m[20..24].try_into().unwrap()));
                    prices.push(u32::from_be_bytes(m[32..36].try_into().unwrap()));
                }
            }
            if !times.is_empty() {
                let schema = input::schema(std::collections::HashMap::from([
                    ("format".to_string(), "itch".to_string()),
                    ("edges".to_string(), "[[],[]]".to_string()),
                ]));
                let view = Arc::new(schema.project(&[0, 1, 2, 3, 4]).unwrap());
                let symbols = vec![self.0.symbol; times.len()];
                let batch = RecordBatch::try_new(
                    view,
                    vec![
                        Arc::new(UInt64Array::from(times)),
                        Arc::new(UInt64Array::from(symbols)),
                        Arc::new(UInt32Array::from(qty)),
                        Arc::new(UInt32Array::from(prices)),
                        Arc::new(UInt8Array::from(kinds)),
                    ],
                )
                .map_err(io::Error::other)?;
                (self.1)(batch)?;
            }
            Ok(len)
        }
        fn flush(&mut self) -> Result<()> {
            Ok(())
        }
    }
    scan(&mut open(path)?, true, None, &mut Sink(q, emit))?;
    Ok(())
}
fn recover(r: &mut impl BufRead, w: &mut File) -> Result<serde_json::Value> {
    let info = scan_segments(r, true, None, w, true)?;
    w.set_len(info["source_bytes"].as_u64().unwrap())?;
    Ok(info)
}
struct Temp(PathBuf);
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}
fn publish(
    dst: &str,
    write: impl FnOnce(&mut File) -> Result<serde_json::Value>,
) -> Result<serde_json::Value> {
    let dst = Path::new(dst);
    if dst.try_exists()? {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "refusing to replace output",
        ));
    }
    let path = dst.with_file_name(format!(
        ".bace-{}-{}.tmp",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    ));
    let mut f = File::options()
        .mode(0o600)
        .create_new(true)
        .read(true)
        .write(true)
        .open(&path)?;
    let temp = Temp(path);
    let info = write(&mut f)?;
    f.sync_all()?;
    // Same-directory hard link is atomic and never replaces a concurrent output.
    fs::hard_link(&temp.0, dst)?;
    Ok(info)
}
fn open(path: &str) -> Result<BufReader<File>> {
    let f = File::open(path)?;
    check(f.metadata()?.is_file(), "regular files only")?;
    Ok(BufReader::with_capacity(256 * 1024, f))
}
// Leave inspection, verification, recovery and small inputs single-threaded
// by default. Restore can use the existing ordered pipeline on large archives.
#[cfg(feature = "parallel-restore")]
fn restore_workers(bytes: u64, configured: Option<std::ffi::OsString>, cores: usize) -> Result<usize> {
    if configured.is_some() {
        return wire_workers::count(configured);
    }
    Ok(if bytes >= 16 << 20 { cores.clamp(1, 4) } else { 1 })
}

#[cfg(all(test, feature = "parallel-restore"))]
#[test]
fn restore_worker_limits_and_override() {
    assert_eq!(restore_workers((16 << 20) - 1, None, 8).unwrap(), 1);
    assert_eq!(restore_workers(16 << 20, None, 8).unwrap(), 4);
    assert_eq!(restore_workers(16 << 20, None, 2).unwrap(), 2);
    assert_eq!(restore_workers(u64::MAX, Some("1".into()), 8).unwrap(), 1);
    assert_eq!(restore_workers(1, Some("3".into()), 8).unwrap(), 3);
    assert!(restore_workers(u64::MAX, Some("0".into()), 8).is_err());
}

pub(crate) fn command(args: &[String]) -> Result<serde_json::Value> {
    let mut src = open(&args[2])?;
    match args[1].as_str() {
        "convert" => publish(&args[3], |f| {
            pack(&mut src, f)?;
            src.rewind()?;
            f.rewind()?;
            scan(
                &mut BufReader::new(f),
                true,
                Some(&mut src),
                &mut io::sink(),
            )
        }),
        #[cfg(feature = "parallel-restore")]
        "restore" => {
            let workers = restore_workers(
                src.get_ref().metadata()?.len(),
                std::env::var_os("BACE_DECODE_WORKERS"),
                std::thread::available_parallelism().map_or(1, usize::from),
            )?;
            publish(&args[3], |f| scan_with_workers(&mut src, true, None, f, false, workers))
        }
        #[cfg(not(feature = "parallel-restore"))]
        "restore" => publish(&args[3], |f| scan(&mut src, true, None, f)),
        #[cfg(feature = "parallel-restore")]
        "bench" => {
            let workers = restore_workers(
                src.get_ref().metadata()?.len(),
                std::env::var_os("BACE_DECODE_WORKERS"),
                std::thread::available_parallelism().map_or(1, usize::from),
            )?;
            let t = Instant::now();
            let mut report = scan_with_workers(&mut src, true, None, &mut io::sink(), false, workers)?;
            report["decode_ns"] = json!(t.elapsed().as_nanos() as u64);
            report["peak_process_bytes"] = json!(cpu().2);
            report["output"] = json!("verified wire bytes discarded");
            Ok(report)
        }
        "verify" => {
            let mut original = args.get(3).map(|p| open(p)).transpose()?;
            scan(
                &mut src,
                true,
                original.as_mut().map(|s| s as &mut dyn BufRead),
                &mut io::sink(),
            )
        }
        "recover" => publish(&args[3], |f| recover(&mut src, f)),
        "query" => {
            let mut price = Price::new(&args[3], &args[4], &args[5])?;
            let mut info = scan(&mut src, true, None, &mut price)?;
            let [num, den, count] = price.totals;
            info["numerator"] = json!(num.to_string());
            info["denominator"] = json!(den.to_string());
            info["count"] = json!(count as u64);
            info["answer"] = json!(price.totals.map(|x| x.to_string()));
            Ok(info)
        }
        "inspect" => scan(&mut src, false, None, &mut io::sink()),
        _ => Err(invalid(HELP)),
    }
}
pub fn run(args: &[String]) {
    // The CLI handles help before dispatch. Every operand here is data,
    // including a source or destination file literally named "help".
    if !matches!(
        (args.get(1).map(String::as_str), args.len()),
        (Some("convert" | "restore" | "recover"), 4)
            | (Some("query"), 6)
            | (Some("inspect"), 3)
            | (Some("verify"), 3 | 4)
    ) {
        eprintln!("{HELP}");
        std::process::exit(2)
    }
    match command(args) {
        Ok(info) => println!("{info}"),
        Err(e) => {
            eprintln!("BACE {} failed: {e}", args[1]);
            std::process::exit(1)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn data(count: usize) -> Vec<u8> {
        let mut raw = vec![];
        for i in 0..count {
            let add = i % 2 == 0;
            raw.extend(if add { [0, 36, b'A'] } else { [0, 19, b'D'] });
            raw.extend([0, 7, 0, 0]);
            raw.extend(&(i as u64).to_be_bytes()[2..]);
            raw.extend(((i / 2 + 1) as u64).to_be_bytes());
            if add {
                raw.push(b'B');
                raw.extend(100u32.to_be_bytes());
                raw.extend(b"TEST    ");
                raw.extend(12345u32.to_be_bytes());
            }
        }
        raw
    }
    fn encode(raw: &[u8]) -> Vec<u8> {
        let mut archive = vec![];
        pack(&mut &raw[..], &mut archive).unwrap();
        archive
    }
    fn verify(x: &[u8]) -> Result<serde_json::Value> {
        scan(&mut &x[..], true, None, &mut io::sink())
    }
    #[test]
    fn synthetic_roundtrip() {
        assert_eq!(crc(b"1234", b"56789"), 0xe3069283);
        for n in [0, 1, 7, 8, 37, GROUP + 3] {
            let raw = data(n);
            let archive = encode(&raw);
            let mut restored = vec![];
            let info = scan(&mut &archive[..], true, Some(&mut &raw[..]), &mut restored).unwrap();
            assert_eq!(restored, raw);
            assert_eq!(info["messages"], n);
            assert_eq!(info["archive_bytes"], archive.len());
            assert_eq!(info["blocks"], n.div_ceil(GROUP));
            assert_eq!(info["source_compared"], true);
        }
    }

    // Immutable eight-row synthetic fixture from the initial v1 writer.
    // A new encoder must keep accepting these old bytes.
    #[test]
    fn v1_read_fixture() {
        let hex=concat!(
            "4241434549544348010000000000000008000000ec0000002502000074130fa855f1c34442434f4c303030310b082300",
            "0000010000007b226564676573223a225b5b5d2c5b5d5d222c22666f726d6174223a2269746368227d08000000000000",
            "000000000007000000000000000000000000000000202020205453455420000000de0000000400000000000000180000",
            "0019000000010000001f0000000100000001000000010000000100000001000000010000000100000019000000010000",
            "00010000000100000001000000010000000070636f21030203020401020700000010000000000000000000180088c6fa",
            "0004000000040000009e0000000400000004000000040000000400000004000000000007000000000000000000040000",
            "0001000000000000001700000070636f2103070201040107030000001000000018100d001b00000070636f2103024004",
            "010200000000100000010101a19a2aa20200001500000070636f21030702010401070300000010000000000018000000",
            "70636f2103010201040101030000001000200300000000001f00000070636f2103010201040101030000002200100000",
            "0000400e0c000000a900000000000000000000000000000000000000000000000000001400000070636f21030a020104",
            "010a0300000010002002001500000070636f2103074201040107040000001000380000000b0070636f21030203020401",
            "020700000010000800000000000000100050fa000b0b0b0b0b0b0b0070636f21030a030204010a070000002100000084",
            "000505000b0b0b0b0b010000000000000000000000000000000000000083a1868b",
        );
        let bytes: Vec<_> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect();
        let mut restored = Vec::new();
        scan(&mut bytes.as_slice(), true, None, &mut restored).unwrap();
        assert_eq!(restored, data(8));
    }
    #[test]
    fn malformed_inputs() {
        let raw = data(3);
        let archive = encode(&raw);
        for i in 0..archive.len() {
            assert!(verify(&archive[..i]).is_err());
            let mut bad = archive.clone();
            bad[i] ^= 1;
            assert!(verify(&bad).is_err());
        }
        let mut junk = archive.clone();
        junk.push(0);
        assert!(verify(&junk).is_err());
        let mut mismatch = raw.clone();
        mismatch[7] ^= 1;
        assert!(scan(
            &mut &archive[..],
            true,
            Some(&mut &mismatch[..]),
            &mut io::sink()
        )
        .is_err());
        let mut compressed = encode(&data(40));
        compressed[40] ^= 1;
        assert!(verify(&compressed).is_err());
        assert!(pack(&mut &raw[..raw.len() - 1], &mut io::sink()).is_err());
        assert!(pack(&mut &[0, 12, b'?'][..], &mut io::sink()).is_err());
    }
    #[test]
    fn no_partial_or_replaced_output() {
        let path = std::env::temp_dir().join(format!(
            "bace-test-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let dest = path.to_str().unwrap();
        assert!(publish(dest, |f| {
            f.write_all(b"partial")?;
            Err(invalid("simulated failure"))
        })
        .is_err());
        assert!(!path.exists());
        publish(dest, |f| {
            f.write_all(b"original")?;
            Ok(json!(true))
        })
        .unwrap();
        assert!(publish(dest, |_| Ok(json!(true))).is_err());
        assert_eq!(fs::read(&path).unwrap(), b"original");
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn segment_recovery_and_price() {
        let a = data(11);
        let b = data(3);
        let mut joined = encode(&a);
        let second = joined.len();
        joined.extend(encode(&b));
        let mut price = Price::new("TEST", "0", "3").unwrap();
        let report = scan(&mut &joined[..], true, None, &mut price).unwrap();
        assert_eq!(report["segments"], 2);
        assert_eq!(price.totals, [4 * 100 * 12345, 4 * 100 * 10000, 4]);
        for i in [second + 1, joined.len() - 1] {
            let mut bad = joined.clone();
            bad[i] ^= 1;
            assert!(verify(&bad).is_err());
            let mut out = vec![];
            let info = scan_segments(&mut &bad[..], true, None, &mut out, true).unwrap();
            assert_eq!(info["source_bytes"], a.len());
            assert_eq!(info["archive_bytes"], second);
            assert_eq!(info["segments"], 1);
            assert!(info["damage"].is_string());
            out.truncate(info["source_bytes"].as_u64().unwrap() as usize);
            assert_eq!(out, a);
        }
    }
}
