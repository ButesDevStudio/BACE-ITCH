// Opt-in v1 extension. Sequence, lengths, wire CRC and payload CRC are
// unchanged. A nonempty terminal record carries the validated seek directory.
// Legacy readers reject it. Sequential readers still accept legacy segments.
use super::*;
#[path = "projection.rs"]
mod projection;
#[path = "order_blocks.rs"]
pub(crate) mod order_blocks;
#[path = "placement.rs"]
mod placement;
use projection::sum_shares;
#[cfg(test)]
#[path = "projection_tests.rs"]
mod projection_tests;
use lanes::fence::Stats;
use parquet::file::reader::ChunkReader;
use std::io::SeekFrom;
pub(super) const WIDTH: usize = 144;
const RUN: usize = 32;
const MAGIC: &[u8; 8] = b"BTIME026";
fn u64le(s: &[u8]) -> u64 {
    u64::from_le_bytes(s[..8].try_into().unwrap())
}
fn put(x: &mut [u8], v: usize) {
    x[..4].copy_from_slice(&u32::try_from(v).unwrap().to_le_bytes())
}
fn directory(p: &[u8], n: usize) -> Result<usize> {
    check(
        p.len() >= 101 && &p[..10] == b"BCOL0001\x1a\x08" && word(&p[14..]) == 1,
        "not a paged ITCH group",
    )?;
    let d = 18 + word(&p[10..]);
    check(
        d <= 4114
            && d + 48 <= p.len()
            && word(&p[d..]) == n
            && d + 48 + word(&p[d + 44..]) == p.len(),
        "group bounds",
    )?;
    let meta: serde_json::Value =
        serde_json::from_slice(&p[18..d]).map_err(|_| invalid("bad ITCH schema"))?;
    check(
        meta["format"] == "itch" && meta["edges"] == "[[],[]]",
        "incomplete ITCH",
    )?;
    Ok(d)
}
pub(super) fn typed(p: Vec<u8>, n: usize) -> Result<RecordBatch> {
    #[cfg(feature = "ingest-trace")]
    let _guard_metadata = crate::ingest_trace::enter(crate::ingest_trace::Stage::Metadata);

    #[cfg(feature = "full-fast")]
    if p.get(8) == Some(&27) {
        let (cols, lanes) = placement::columns(&p, n)?;
        return std::panic::catch_unwind(|| {
            lanes::full_fast::decode_placed(placement::SCHEMA, cols, lanes, n)
        })
        .map_err(|_| invalid("fused AP1 decode failed"));
    }
    #[cfg(not(feature = "full-fast"))]
    let p = if p.get(8) == Some(&27) { placement::canonical(&p,n)? } else { p };
    directory(&p, n)?;
    #[cfg(feature = "full-fast")]
    {
        return std::panic::catch_unwind(|| lanes::full_fast::decode(&p, n))
            .map_err(|_| invalid("fused decode failed"));
    }
    #[cfg(not(feature = "full-fast"))]
    std::panic::catch_unwind(|| {
        let mut b = lanes::read(Bytes::from(p), None).0;
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].num_rows(), n);
        b.pop().unwrap()
    })
    .map_err(|_| invalid("paged decode failed"))
}
pub(super) fn entry(p: &[u8], n: usize, offset: u64) -> Result<[u8; WIDTH]> {
    if n >= 8 && p.get(8) == Some(&27) {
        return placement::index_entry(p, n, offset);
    }
    let mut e = [0u8; WIDTH];
    put(&mut e[24..], n);
    if n < 8 {
        e[8..16].copy_from_slice(&u64::MAX.to_le_bytes());
        e[16..24].copy_from_slice(&offset.to_le_bytes());
        put(&mut e[28..], p.len());
        put(&mut e[40..], crc(p, &[]) as usize);
        return Ok(e);
    }
    let d = directory(p, n)?;
    let start = d + 48;
    e[..16].copy_from_slice(&p[d + 4..d + 20]);
    e[16..24].copy_from_slice(&(offset + start as u64).to_le_bytes());
    e[28..40].copy_from_slice(&p[d + 36..d + 48]);
    let len = word(&e[28..]);
    let index = word(&e[32..]);
    let a = start + len;
    let b = a + index;
    let np = n.div_ceil(4096);
    check(b + 32 <= p.len() && index >= np * 20, "bad time map")?;
    put(&mut e[40..], crc(&p[a..b + 32], &[]) as usize);
    let mut off = b + 32;
    for (i, h) in p[b..b + 32].chunks_exact(4).enumerate() {
        let end = off + word(h);
        check(end <= p.len(), "bad lane size")?;
        put(&mut e[44 + 4 * i..], crc(&p[off..end], &[]) as usize);
        off = end;
    }
    time_checksums(&mut e, p, n, start, a)?;
    Ok(e)
}

fn time_checksums(e: &mut [u8; WIDTH], p: &[u8], n: usize, start: usize, a: usize) -> Result<()> {
    let np = n.div_ceil(4096);
    let mut off = start;
    for (i, h) in p[a..a + np * 20].chunks_exact(20).enumerate() {
        let end = start + word(&h[16..]);
        check(off <= end && end <= a, "bad page length")?;
        put(&mut e[76 + 4 * i..], crc(&p[off..end], &[]) as usize);
        off = end;
    }
    check(off == a, "incomplete timestamp pages")
}
pub(super) fn finish(dir: &[u8], offset: u64) -> Result<Vec<u8>> {
    let mut out = dir.to_vec();
    out.extend(directory_suffix(dir, offset)?);
    Ok(out)
}

// Lookup already owns the directory. Rebuild only its checksums, roots
// and trailer for comparison, without copying all of the indexed entries.
fn directory_suffix(dir: &[u8], offset: u64) -> Result<Vec<u8>> {
    let n = dir.len() / WIDTH;
    let mut out = Vec::with_capacity(n.div_ceil(RUN) * 20 + 24);
    for run in dir.chunks(WIDTH * RUN) {
        let lo = run.chunks_exact(WIDTH).map(u64le).min().unwrap();
        let hi = run
            .chunks_exact(WIDTH)
            .map(|e| u64le(&e[8..]))
            .max()
            .unwrap();
        out.extend(lo.to_le_bytes());
        out.extend(hi.to_le_bytes());
        out.extend(crc(run, &[]).to_le_bytes());
    }
    let ap = dir.chunks_exact(WIDTH).any(placement::placed);
    check(dir.chunks_exact(WIDTH).all(|e| word(&e[24..]) < 8 || placement::placed(e) == ap),
          "mixed v1 placement profiles")?;
    out.extend(if ap { placement::TAG } else { MAGIC });
    out.extend((offset + 24 + (dir.len() + out.len()) as u64 + 16).to_le_bytes());
    out.extend((n as u32).to_le_bytes());
    out.extend(crc(&out, &[]).to_le_bytes());
    check(
        dir.len() + out.len() <= MAX,
        "seal a new segment before directory fills",
    )?;
    Ok(out)
}
fn intersects(e: &[u8], q: &query::Filter) -> bool {
    u64le(e) < q.end && u64le(&e[8..]) >= q.start
}
#[cfg(feature = "bulk-ingest")]
#[path = "bulk_ingest.rs"]
mod bulk_ingest;
pub fn select<R: ChunkReader>(file: &R, q: &query::Filter) -> Result<Stats> {
    select_ranges(file, q, None, Schedule::Auto)
}

// Only the historical benchmark calls the two fixed schedules.
#[derive(Clone, Copy)]
pub enum Schedule {
    Auto,
    #[cfg(feature = "cold-advice")]
    S5Group,
    #[cfg(feature = "cold-advice")]
    S5Edge,
}
impl Schedule {
    // Cross-block queries can overlap the next block's sequential clock
    // stream with the current lookup. For a narrow interior window, wait
    // for the checked map and request only its two boundary pages. Never
    // use approximate bounds for correctness, including disordered books.
    fn pages(self, e: &[u8], q: &query::Filter) -> bool {
        match self {
            #[cfg(feature = "cold-advice")]
            Self::S5Group => false,
            #[cfg(feature = "cold-advice")]
            Self::S5Edge => true,
            Self::Auto => word(&e[28..]) > 32768 && u64le(e) <= q.start && q.end <= u64le(&e[8..]),
        }
    }
}

#[cfg(feature = "cold-advice")]
pub fn select_file<R: ChunkReader>(
    file: &R,
    q: &query::Filter,
    handle: &File,
    schedule: Schedule,
) -> Result<Stats> {
    select_ranges(file, q, Some(handle), schedule)
}

// Overlap cold metadata and payload I/O without keeping speculative bytes
// in our working set. A hint must never supply data, change a result or
// replace a length, range or CRC check. Unsupported hosts use exact reads.
#[inline]
fn advise(handle: Option<&File>, at: u64, length: usize) {
    #[cfg(all(target_os = "macos", feature = "cold-advice"))]
    if let (Some(f), Ok(offset), Ok(count)) = (handle, i64::try_from(at), i32::try_from(length)) {
        use std::os::fd::AsRawFd;
        let a = libc::radvisory {
            ra_offset: offset,
            ra_count: count,
        };
        // SAFETY: F_RDADVISE consumes a live radvisory by value via a
        // pointer for this call only. It retains no userspace buffer.
        unsafe {
            libc::fcntl(
                f.as_raw_fd(),
                libc::F_RDADVISE,
                &a as *const libc::radvisory,
            );
        }
    }
    #[cfg(not(all(target_os = "macos", feature = "cold-advice")))]
    let _ = (handle, at, length);
}

fn select_ranges<R: ChunkReader>(
    file: &R,
    q: &query::Filter,
    handle: Option<&File>,
    schedule: Schedule,
) -> Result<Stats> {
    check(q.itch && q.start < q.end, "bad v1 request")?;
    let size = file.len();
    let read = |off, len| {
        file.get_bytes(off, len)
            .map_err(|_| invalid("failed index read"))
    };
    // The trailer and its root identify the first matching index page.
    // Start the independent magic read in parallel and check it before
    // accepting any payload. A failed hint never bypasses the exact read.
    check(size >= 60, "v1 header")?;
    advise(handle, 0, HEADER.len());
    let end = read(size - 24, 24)?;
    let n = word(&end[16..]);
    check(
        (&end[..8] == MAGIC || &end[..8] == placement::TAG) && n <= MAX / WIDTH && u64le(&end[8..]) == size,
        "expected one indexed v1 segment",
    )?;
    let span = n.div_ceil(RUN) * 20;
    check(size >= 60 + (n * WIDTH + span) as u64, "footer length")?;
    let base = size - 24 - span as u64 - (n * WIDTH) as u64;
    check(n != 0 || base == 36, "empty index over nonempty segment")?;
    let root = read(size - 24 - span as u64, span)?;
    check(
        crc(&root, &end[..20]) as usize == word(&end[20..]),
        "damaged root",
    )?;
    let mut checked_header = false;
    let mut stats = Stats::default();
    for (j, r) in root.chunks_exact(20).enumerate() {
        if !intersects(r, q) {
            continue;
        }
        let page = read(
            base + (j * RUN * WIDTH) as u64,
            WIDTH * RUN.min(n - j * RUN),
        )?;
        check(
            crc(&page, &[]) as usize == word(&r[16..]),
            "damaged directory",
        )?;
        // Issue at most four bounded hints from the already checked run.
        // If a block falls fully inside this query no time pages are needed.
        if handle.is_some() {
            let bucket = (q.symbol.wrapping_mul(0x9e3779b97f4a7c15) >> 61) as usize;
            for e in page
                .chunks_exact(WIDTH)
                .filter(|e| intersects(e, q))
                .take(4)
            {
                let pos = u64le(&e[16..]);
                let ts = word(&e[28..]);
                let map = word(&e[32..]);
                let total = placement::total(e);
                if total > MAX || ts + map + 32 > total || pos > base || total as u64 > base - pos {
                    continue;
                }
                let skip =
                    if schedule.pages(e, q) || (q.start <= u64le(e) && u64le(&e[8..]) < q.end) {
                        ts
                    } else {
                        0
                    };
                let stop = total.min(ts + map + 32 + (bucket + 1) * 16384);
                advise(handle, pos + skip as u64, (stop - skip).min(320 * 1024));
            }
        }
        if !checked_header {
            check(read(0, HEADER.len())?.as_ref() == HEADER, "v1 header")?;
            checked_header = true;
        }
        for e in page.chunks_exact(WIDTH) {
            if !intersects(e, q) {
                continue;
            }
            let offset = u64le(&e[16..]);
            let rows = word(&e[24..]);
            let len = word(&e[28..]);
            let index = word(&e[32..]);
            check(
                (1..=GROUP).contains(&rows)
                    && len <= MAX
                    && index <= MAX
                    && offset <= base
                    && (len + index) as u64 <= base - offset,
                "invalid group",
            )?;
            stats.blocks += 1;
            if rows < 8 {
                let b = read(offset, len)?;
                check(crc(&b, &[]) as usize == word(&e[40..]), "literal checksum")?;
                let mut p = Price {
                    symbol: q.symbol.to_be_bytes(),
                    start: q.start,
                    end: q.end,
                    totals: stats.answer,
                };
                p.write_all(&b)?;
                stats.answer = p.totals;
                continue;
            }
            let total = placement::total(e);
            check(
                placement::placed(e) == (&end[..8] == placement::TAG)
                    && total <= MAX
                    && len + index + 32 + 57 <= total
                    && offset >= 36
                    && total as u64 + 24 <= base - offset,
                "bad lane payload bound",
            )?;
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                lanes::pages::select_placed(
                    if placement::placed(e) { 27 } else { 26 },
                    file,
                    offset,
                    rows,
                    len,
                    index,
                    q,
                    &mut stats,
                    q.start <= u64le(e) && u64le(&e[8..]) < q.end,
                    |i, data, extra| {
                        assert_eq!(
                            crc(data, extra) as usize,
                            word(&e[40 + 4 * i..]),
                            "v1 range CRC"
                        );
                        if i == 0 {
                            if handle.is_some() && schedule.pages(e, q) {
                                // Overlap only time pages that can contain a partial
                                // match with the ticker read. Fall back on actual
                                // demand if the book is very disordered.
                                let mut begin = 0usize;
                                let mut issued = 0;
                                let entries = rows.div_ceil(lanes::pages::PAGE);
                                for t in data[..index]
                                    .chunks_exact(lanes::pages::ENTRY)
                                    .take(entries)
                                {
                                    let end = word(&t[16..]);
                                    if end > len || end <= begin {
                                        break;
                                    }
                                    if intersects(t, q)
                                        && (u64le(t) < q.start || u64le(&t[8..]) >= q.end)
                                    {
                                        advise(
                                            handle,
                                            offset + begin as u64,
                                            (end - begin).min(32768),
                                        );
                                        issued += 1;
                                        if issued == 2 {
                                            break;
                                        }
                                    }
                                    begin = end;
                                }
                            }
                            let lanes = data[index..].chunks_exact(4).map(word).sum::<usize>();
                            assert!(
                                len + index + 32 + lanes + 57 <= total,
                                "lane length exceeds payload"
                            );
                        }
                    },
                    placement::locate,
                )
            }))
            .map_err(|_| invalid("damaged query range or compressed data"))?;
        }
    }
    if !checked_header {
        check(read(0, HEADER.len())?.as_ref() == HEADER, "v1 header")?;
    }
    Ok(stats)
}

fn write_group(w: &mut impl Write, seq: usize, n: usize, raw: &[u8], p: &[u8]) -> Result<()> {
    check(p.len() <= MAX, "payload limit")?;
    let mut h = [0; 24];
    for (s, v) in h
        .chunks_exact_mut(4)
        .zip([seq, n, raw.len(), p.len(), crc(raw, &[]) as usize])
    {
        put(s, v);
    }
    let c = crc(&h[..20], p);
    put(&mut h[20..], c as usize);

    #[cfg(feature = "ingest-trace")]
    let _guard_write = crate::ingest_trace::enter(crate::ingest_trace::Stage::Write);
    w.write_all(&h)?;
    w.write_all(p)
}
pub(super) fn encode(r: &mut impl BufRead, w: &mut impl Write) -> Result<(usize, u64, u64)> {
    let mut dir = vec![];
    let mut raw = vec![];
    let mut offset = 12u64;
    let mut rows = 0;
    let begin = Instant::now();
    w.write_all(HEADER)?;
    let mut prep = begin.elapsed();
    loop {
        let n = block(r, &mut raw)?;
        if n == 0 {
            break;
        }
        let batch = if n >= 8 {
            input::aligned(&raw, n, GROUP)
        } else {
            vec![]
        };
        let t = Instant::now();
        #[cfg(feature = "ingest-trace")]
        let _guard_layout = crate::ingest_trace::enter(crate::ingest_trace::Stage::Layout);
        let coded;
        let p = if n >= 8 {
            coded = codec::encode(&batch, "fusion-pco8");
            coded.as_slice()
        } else {
            &raw[..]
        };
        check(dir.len() + WIDTH <= MAX, "segment directory limit")?;
        dir.extend(entry(p, n, offset + 24)?);
        write_group(w, dir.len() / WIDTH - 1, n, &raw, p)?;
        offset += 24 + p.len() as u64;
        rows += n;
        prep += t.elapsed();
    }
    let t = Instant::now();
    let footer = finish(&dir, offset)?;
    write_group(w, dir.len() / WIDTH, 0, &[], &footer)?;
    prep += t.elapsed();
    Ok((
        rows,
        offset + 24 + footer.len() as u64,
        prep.as_nanos() as u64,
    ))
}

// One pass through every record, in file order. The benchmark decoder
// consumes every Arrow array. A separate pass rebuilds and checks every
// wire byte. Typed throughput never includes the second pass.
struct Job {
    p: Vec<u8>,
    n: usize,
    check: Option<[u8; 24]>,
}
fn check_payload(head: &[u8; 24], p: &[u8]) -> Result<()> {
    check(
        crc(&head[..20], p) as usize == word(&head[20..]),
        "block checksum mismatch",
    )
}
fn decode_job(job: Job) -> Result<RecordBatch> {
    let Job { p, n, check: h } = job;
    if let Some(head) = h {
        check_payload(&head, &p)?;
        if n < 8 {
            check(
                n > 0 && p.len() == word(&head[8..]) && crc(&p, &[]) as usize == word(&head[16..]),
                "literal",
            )?;
            // Only the standalone discovery parser needs eight valid messages.
            // Pad its discovery window, then slice those rows off.
            let mut probe = p.clone();
            for _ in 0..8 {
                probe.extend_from_slice(&p);
            }
            let mut data = input::batches(&probe, "itch", GROUP);
            check(
                data.len() == 1 && data[0].num_rows() == n * 9,
                "bad literal rows",
            )?;
            let b = data.pop().unwrap().slice(0, n);
            check(input::rebuild(&b) == p, "literal boundaries")?;
            return Ok(b);
        }
        return typed(p, n);
    }
    #[cfg(feature = "ingest-trace")]
    let _arrow = crate::ingest_trace::enter(crate::ingest_trace::Stage::Arrow);
    let mut data = if p[8] == 1 {
        codec::read(Bytes::from(p), None)
    } else {
        lanes::read(Bytes::from(p), None).0
    };
    check(
        data.len() == 1 && data[0].num_rows() == n,
        "wrong control rows",
    )?;
    Ok(data.pop().unwrap())
}
fn jobs(r: &mut impl BufRead, emit: impl FnMut(Job) -> Result<()>) -> Result<()> {
    read_jobs(r, true, emit)
}
fn read_jobs(
    r: &mut impl BufRead,
    controls: bool,
    mut emit: impl FnMut(Job) -> Result<()>,
) -> Result<()> {
    let mut h = [0; 12];
    r.read_exact(&mut h)?;
    if &h == HEADER {
        let mut offset = 12u64;
        for seq in 0..u32::MAX {
            let mut head = [0; 24];
            r.read_exact(&mut head)?;
            let n = word(&head[4..]);
            let len = word(&head[12..]);
            check(
                word(&head) == seq as usize
                    && n <= GROUP
                    && len <= MAX
                    && (14 * n..=52 * n).contains(&word(&head[8..])),
                "block limits",
            )?;
            let mut p = vec![0; len];
            {
                #[cfg(feature = "ingest-trace")]
                let _guard_copy = crate::ingest_trace::enter(crate::ingest_trace::Stage::Copy);
                r.read_exact(&mut p)?;
            }
            offset += (24 + len) as u64;
            if n == 0 {
                let k = seq as usize;
                check(
                    len == WIDTH * k + 20 * k.div_ceil(RUN) + 24
                        && crc(&head[..20], &p) as usize == word(&head[20..])
                        && u64le(&p[len - 16..]) == offset
                        && word(&p[len - 8..]) == k
                        && (&p[len - 24..len - 16] == MAGIC || &p[len - 24..len - 16] == placement::TAG)
                        && r.fill_buf()?.is_empty(),
                    "bad paged footer",
                )?;
                return Ok(());
            }
            emit(Job {
                p,
                n,
                check: Some(head),
            })?;
        }
        return Err(invalid("missing footer"));
    }
    check(controls, "expected v1 header")?;
    // Frozen raw Pcodec and original Fusion controls, never an alternate
    // writer for the v1 format.
    check(
        &h[..8] == b"BCOL0001" && matches!(h[8], 1 | 26),
        "invalid control header",
    )?;
    let mut head = vec![0u8; 18];
    head[..12].copy_from_slice(&h);
    r.read_exact(&mut head[12..])?;
    let stride = lanes::pages::stride(h[8]);
    let groups = word(&head[14..]);
    let meta = word(&head[10..]);
    check(
        groups <= MAX / stride && meta <= 4096,
        "control directory size",
    )?;
    put(&mut head[14..], 1);
    head.resize(18 + meta, 0);
    r.read_exact(&mut head[18..])?;
    let mut dir = vec![0; groups * stride];
    r.read_exact(&mut dir)?;
    for e in dir.chunks_exact(stride) {
        let n = word(e);
        let len = if stride == 48 {
            word(&e[44..])
        } else {
            e[36..].chunks_exact(4).map(word).sum()
        };
        check(
            len <= MAX && n <= if h[8] == 1 { 262144 } else { GROUP },
            "control bounds",
        )?;
        #[cfg(feature = "ingest-trace")]
        let copy = crate::ingest_trace::enter(crate::ingest_trace::Stage::Copy);
        let mut p: Vec<u8> = Vec::with_capacity(head.len() + stride + len);
        p.extend(&head);
        p.extend(e);
        let at = p.len();
        p.resize(at + len, 0);
        r.read_exact(&mut p[at..])?;
        #[cfg(feature = "ingest-trace")]
        drop(copy);
        emit(Job { p, n, check: None })?;
    }
    check(r.fill_buf()?.is_empty(), "extra bytes")
}
fn scan_typed(
    path: &str,
    workers: usize,
    mut accept: impl FnMut(RecordBatch) -> Result<()>,
) -> Result<()> {
    let r = open(path)?;
    #[cfg(not(feature = "ingest-trace"))]
    let mut r = r;
    #[cfg(feature = "ingest-trace")]
    let mut r = BufReader::with_capacity(256 * 1024, crate::ingest_trace::Reads(r.into_inner()));
    if workers == 1 {
        return jobs(&mut r, |j| accept(decode_job(j)?));
    }
    check(
        (2..=4).contains(&workers),
        "expected one to four decoder workers",
    )?;
    // Bounded ordered lanes. Include worker creation, I/O, queueing,
    // collection and teardown. No unbounded file-sized intermediate.
    std::thread::scope(|scope| {
        let mut lanes = vec![];
        for _ in 0..workers {
            let (tx, rx) = std::sync::mpsc::sync_channel::<Job>(1);
            let (send, recv) = std::sync::mpsc::sync_channel(1);
            scope.spawn(move || {
                for j in rx {
                    if send.send(decode_job(j)).is_err() {
                        break;
                    }
                }
            });
            lanes.push((tx, recv));
        }
        let mut sent = 0;
        let mut done = 0;
        let mut take = |i: usize| {
            accept(
                lanes[i % workers]
                    .1
                    .recv()
                    .map_err(|_| invalid("worker exited"))??,
            )
        };
        jobs(&mut r, |j| {
            if sent - done >= workers * 2 {
                take(done)?;
                done += 1;
            }
            lanes[sent % workers]
                .0
                .send(j)
                .map_err(|_| invalid("worker failed"))?;
            sent += 1;
            Ok(())
        })?;
        while done < sent {
            take(done)?;
            done += 1
        }
        Ok(())
    })
}
pub(crate) fn execute(a: &[String]) -> Result<serde_json::Value> {
    match a[1].as_str(){
        "v1-place" if a.len()==4=>placement::repack(&a[2],&a[3]),
        "v1-sum-ranges" if a.len()==3=>{
            let (sum,rows,coverage) = projection::range_sum(&File::open(&a[2])?)?;
            Ok(json!({"sum":sum.to_string(),"rows":rows,"coverage":coverage}))
        }
        "v1-sum-range-timed" if a.len()==3=>{
            let (result,mut m) = measure(||File::open(&a[2]).and_then(|f|projection::range_sum(&f)));
            let (sum,rows,_) = result?;
            m["sum"]=json!(sum.to_string());m["rows"]=json!(rows);Ok(m)
        }
        "v1-sum-shares" if a.len()==3=>{
            let (sum, rows) = sum_shares(&mut open(&a[2])?)?;
            Ok(json!({"sum":sum.to_string(),"rows":rows}))
        }
        "v1-sum-projected" if a.len()==3=>{
            let (result,mut m) = measure(||open(&a[2]).and_then(|mut r|sum_shares(&mut r)));
            let (sum,rows) = result?;
            m["sum"]=json!(sum.to_string());m["rows"]=json!(rows);Ok(m)
        }
        "v1-sum" if a.len()==3=>{
            // Frozen full typed scan for the 0.1.1 comparison.
            let ((qty,rows),mut m)=measure(||{
                let mut sum=0u128;
                let mut rows=0usize;
                scan_typed(&a[2],1,|b|{
                    let shares=b.column(2).as_any().downcast_ref::<UInt32Array>().unwrap();
                    sum+=shares.values().iter().map(|&x|x as u64).sum::<u64>() as u128;
                    rows+=b.num_rows();
                    Ok(())
                }).unwrap();
                (sum,rows)
            });
            m["sum"]=json!(qty.to_string());m["rows"]=json!(rows);Ok(m)
        }
        "v1-convert" | "v1-archive" if a.len()==4 || a.len()==6=>{
            let placed = a[1] == "v1-archive";
            check(!placed || cfg!(feature="bulk-ingest"), "missing bulk encoder")?;
            let src=open(&a[2])?;
            #[cfg(not(feature="ingest-trace"))]
            let mut src=src;
            #[cfg(feature="ingest-trace")]
            let mut src=BufReader::with_capacity(256*1024,crate::ingest_trace::Reads(src.into_inner()));
            let (from,to)=if a.len()==6{(a[4].parse().unwrap(),a[5].parse().unwrap())}else{(0,std::fs::metadata(&a[2])?.len())};
            check(from<to && to<=std::fs::metadata(&a[2])?.len(),"source bounds")?;
            src.seek(SeekFrom::Start(from))?;
            publish(&a[3],|file|{
                let t=Instant::now();
                #[cfg(feature="ingest-trace")] crate::ingest_trace::begin();
                #[cfg(feature="bulk-ingest")]
                let workers = match std::env::var_os("BACE_ENCODE_WORKERS") {
                    None if placed && to-from >= 16 << 20 => std::thread::available_parallelism().map_or(1,usize::from).min(4),
                    None => 1,
                    Some(v) => v.to_str().and_then(|s| s.parse::<usize>().ok()).ok_or_else(||invalid("expected BACE_ENCODE_WORKERS=1..4"))?,
                };
                #[cfg(feature="bulk-ingest")]
                let (rows,bytes,prep) = if placed {
                    bulk_ingest::write_indexed(&mut (&mut src).take(to-from),file,workers,true)?
                } else {
                    bulk_ingest::encode(&mut (&mut src).take(to-from),file,workers)?
                };
                #[cfg(not(feature="bulk-ingest"))]
                let (rows,bytes,prep)=encode(&mut (&mut src).take(to-from),file)?;
                {
#[cfg(feature="ingest-trace")] let _guard_sync=crate::ingest_trace::enter(crate::ingest_trace::Stage::Sync);
file.sync_all()?;} let wall=t.elapsed().as_nanos() as u64;
                #[cfg(feature="ingest-trace")] let profile=crate::ingest_trace::finish();
                check(bytes==file.metadata()?.len(),"size mismatch")?;
                src.seek(SeekFrom::Start(from))?;file.rewind()?;
                let mut original = (&mut src).take(to-from);
                let mut archive = BufReader::new(file);
                #[cfg(feature="parallel-restore")]
                let mut info = if placed {
                    let readers = restore_workers(bytes, std::env::var_os("BACE_DECODE_WORKERS"),
                        std::thread::available_parallelism().map_or(1, usize::from))?;
                    scan_with_workers(&mut archive,true,Some(&mut original),&mut io::sink(),false,readers)?
                } else {
                    scan(&mut archive,true,Some(&mut original),&mut io::sink())?
                };
                #[cfg(not(feature="parallel-restore"))]
                let mut info = scan(&mut archive,true,Some(&mut original),&mut io::sink())?;
                if placed && a.len()==4 {
                    check(src.fill_buf()?.is_empty(), "source grew during conversion")?;
                }
                check(info["messages"]==rows && info["source_bytes"]==to-from,"validation length")?;
                #[cfg(feature="ingest-trace")] {info["profile"]=profile;}
                #[cfg(feature="bulk-ingest")] {
                    info["workers"]=json!(workers.max(1));
                    info["direct_compare"]=json!(workers>0 && cfg!(feature="compare-wire"));
                }
                info["encode_ns"]=if prep==0 {serde_json::Value::Null} else {json!(prep)};info["ingest_ns"]=json!(wall);
                Ok(info)
            })
        }
        "v1-scan" if a.len()==4 || a.len()==7=>{
            let workers=a[3].parse().unwrap();
            let mut raw=if a.len()==7{let mut r=open(&a[4])?;r.seek(SeekFrom::Start(a[5].parse().unwrap()))?;Some(r)}else{None};
            let mut rows=0;
            let t=Instant::now();
            #[cfg(feature="ingest-trace")] crate::ingest_trace::begin();
            let mut original=Vec::new();
            scan_typed(&a[2],workers,|b|{
                rows+=b.num_rows();std::hint::black_box(&b);
                if let Some(ref mut src)=raw{
                    let wire=input::rebuild(&b);original.resize(wire.len(),0);src.read_exact(&mut original)?;
                    check(wire==original,"original wire mismatch")?;
                }
                Ok(())
            })?;
            let ns=t.elapsed().as_nanos() as u64;
            #[cfg(feature="ingest-trace")] let profile=crate::ingest_trace::finish();
            if let Some(mut src)=raw{check(src.stream_position()?==a[6].parse::<u64>().unwrap(),"wire length")?;}
            #[allow(unused_mut)] let mut v=json!({"workers":workers,"rows":rows,"wall_ns":ns,"wire_verified":a.len()==7,"peak":cpu().2});
            #[cfg(feature="ingest-trace")] {v["profile"]=profile;}
            Ok(v)
        }
        "v1-query" if a.len()==6=>{
            let p=Price::new(&a[3],&a[4],&a[5])?;
            let q=query::Filter{itch:true,symbol:u64::from_be_bytes(p.symbol),start:p.start,end:p.end};
            let file=query::Source::from_file(File::open(&a[2])?)?;
            #[cfg(feature="cold-advice")]
            let s=select_file(&file,&q,file.handle(),Schedule::Auto)?;
            #[cfg(not(feature="cold-advice"))]
            let s=select(&file,&q)?;
            Ok(json!({"blocks":s.blocks,"answer":s.answer.map(|x|x.to_string())}))
        }
        _=>Err(invalid("v1-convert INPUT DEST [FROM TO] | v1-scan FILE WORKERS [RAW FROM TO] | v1-query FILE TICKER START END"))
    }
}
pub fn command(a: &[String]) {
    match std::panic::catch_unwind(|| execute(a))
        .unwrap_or_else(|_| Err(invalid("invalid v1 data or arguments")))
    {
        Ok(v) => println!("{v}"),
        Err(err) => {
            eprintln!("BACE failed: {err}");
            std::process::exit(1)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn frames(n: usize) -> Vec<u8> {
        let mut out = vec![];
        for i in 0..n {
            let mut f = [0u8; 38];
            f[1] = 36;
            f[2] = b'A';
            f[3..5].copy_from_slice(&((i % 7) as u16).to_be_bytes());
            f[7..13].copy_from_slice(&(((i * 137) % 1001) as u64).to_be_bytes()[2..]);
            f[13..21].copy_from_slice(&(i as u64).wrapping_mul(0x9e3779b97f4a7c15).to_be_bytes());
            f[21] = b'B';
            f[22..26].copy_from_slice(&(i as u32).wrapping_mul(32154765).to_be_bytes());
            f[26..34].copy_from_slice(if i % 3 == 1 { b"MORE    " } else { b"TEST    " });
            f[34..38].copy_from_slice(&(i as u32).wrapping_mul(0xdeadbeef).to_be_bytes());
            out.extend(f);
        }
        out
    }
    fn archive(data: &[u8]) -> Vec<u8> {
        let mut a = vec![];
        encode(&mut &data[..], &mut a).unwrap();
        a
    }
    fn verify(a: &[u8], data: &[u8]) -> bool {
        scan(&mut &a[..], true, Some(&mut &data[..]), &mut io::sink()).is_ok()
    }
    fn filter() -> query::Filter {
        query::Filter {
            itch: true,
            symbol: u64::from_be_bytes(*b"TEST    "),
            start: 127,
            end: 703,
        }
    }
    #[test]
    fn schedule_uses_only_interval_and_clock_span() {
        let mut e = [0u8; WIDTH];
        e[..8].copy_from_slice(&10u64.to_le_bytes());
        e[8..16].copy_from_slice(&100u64.to_le_bytes());
        put(&mut e[28..], 90000);
        let mut q = query::Filter {
            itch: true,
            symbol: 1,
            start: 20,
            end: 30,
        };
        assert!(Schedule::Auto.pages(&e, &q));
        q.symbol = u64::MAX;
        assert!(Schedule::Auto.pages(&e, &q));
        q.end = 101;
        assert!(!Schedule::Auto.pages(&e, &q));
        q.end = 30;
        q.start = 9;
        assert!(!Schedule::Auto.pages(&e, &q));
        q.start = 20;
        put(&mut e[28..], 32768);
        assert!(!Schedule::Auto.pages(&e, &q));
    }
    #[test]
    fn checked_parity_and_skew() {
        for n in [0, 1, 7, 8, 11, 4097, GROUP + 1] {
            let data = frames(n);
            let a = archive(&data);
            assert!(verify(&a, &data));
            let mut p = Price::new("TEST", "127", "703").unwrap();
            p.write_all(&data).unwrap();
            let mut check_rows = 0;
            jobs(&mut &a[..], |j| {
                let b = decode_job(j)?;
                let raw = input::rebuild(&b);
                assert_eq!(raw, data[check_rows..check_rows + raw.len()]);
                check_rows += raw.len();
                Ok(())
            })
            .unwrap();
            assert_eq!(check_rows, data.len());
            {
                let src = Bytes::copy_from_slice(&a);
                assert_eq!(select(&src, &filter()).unwrap().answer, p.totals);
                let empty = query::Filter {
                    symbol: 999,
                    ..filter()
                };
                assert_eq!(select(&src, &empty).unwrap().answer, [0; 3]);
            }
        }
    }
    #[test]
    fn reject_directory_substitution() {
        let wire = frames(37);
        let mut data = vec![];
        pack(&mut &wire[..], &mut data).unwrap();
        data.truncate(data.len() - 24);
        let fake = finish(&[], data.len() as u64).unwrap();
        write_group(&mut data, 1, 0, &[], &fake).unwrap();
        assert!(!verify(&data, &wire));
        assert!(select(&Bytes::from(data), &filter()).is_err());
    }

    #[test]
    fn castagnoli_parity() {
        let data = frames(150);
        for n in 0..data.len() {
            assert_eq!(crc(&data[..n], &data[n..]), scalar_crc(&data, &[]))
        }
    }
    #[test]
    fn detect_damage_and_recover_only_complete_segments() {
        let data = frames(37);
        let a = archive(&data);
        let mut reordered = data.clone();
        reordered.rotate_left(38);
        assert!(!verify(&a, &reordered));
        assert!(!verify(&archive(&data[38..]), &data));
        for i in 0..a.len() {
            let mut b = a.clone();
            b[i] ^= 1 << (i % 8);
            assert!(!verify(&b, &data), "undetected byte {i}");
            assert!(!verify(&a[..i], &data));
        }
        let d = 18 + word(&a[36 + 10..]);
        let start = 36 + d + 48;
        let t = word(&a[36 + d + 36..]);
        for i in [
            0,
            36,
            start,
            start + t,
            a.len() - 1,
            a.len() - 25,
            a.len() - 45,
        ] {
            let mut b = a.clone();
            b[i] ^= 0x40;
            if i != 36 {
                assert!(
                    select(&Bytes::copy_from_slice(&b), &filter()).is_err(),
                    "query corruption at {i}"
                )
            }
            let mut composite = a.clone();
            composite.extend(b);
            let mut out = vec![];
            let info = scan_segments(&mut &composite[..], true, None, &mut out, true).unwrap();
            assert_eq!(info["segments"], 1);
            assert!(info["damage"].is_string());
            out.truncate(info["source_bytes"].as_u64().unwrap() as usize);
            assert_eq!(out, data);
        }
    }
}
