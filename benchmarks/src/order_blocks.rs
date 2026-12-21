// A/F order IDs and sides are shared across the ticker buckets. Read and
// CRC-check the entire intersecting block. Use its index to skip other blocks.
use super::*;
use std::os::unix::fs::FileExt;

#[cfg(feature = "full-fast")]
use lanes::full_fast::order_lane;

#[cfg(feature = "full-fast")]
#[path = "flow_session.rs"]
pub(crate) mod flow_session;

pub(crate) fn select(path: &str, q: &query::Filter, out: &mut Vec<u8>) -> Result<u64> {
    read_orders(&File::open(path)?, q, out, worker_count)
}

#[cfg(feature = "parallel-restore")]
fn worker_count(bytes: u64) -> Result<usize> {
    // Apply the restore policy to *matching* bytes. Narrow requests must not
    // probe CPU availability just because the archive spans a full day.
    let cores = if bytes >= 16 << 20 {
        std::thread::available_parallelism().map_or(1, usize::from)
    } else {
        1
    };
    super::super::restore_workers(bytes, std::env::var_os("BACE_DECODE_WORKERS"), cores)
}

#[cfg(not(feature = "parallel-restore"))]
fn worker_count(_: u64) -> Result<usize> {
    Ok(1)
}

#[derive(Clone, Copy, Default)]
struct Block<'a> {
    seq: usize,
    e: &'a [u8],
    begin: u64,
    len: usize,
}

fn matching_blocks<'a>(
    dir: &'a [u8], q: &query::Filter, mut push: impl FnMut(Block<'a>),
) -> u64 {
    let mut cursor = HEADER.len() as u64;
    let mut bytes = 0;
    for (seq, e) in dir.chunks_exact(WIDTH).enumerate() {
        let size = if word(&e[24..]) < 8 {
            word(&e[28..])
        } else {
            placement::total(e)
        };
        let begin = cursor;
        cursor = u64le(&e[16..]) + size as u64;
        if !intersects(e, q) {
            continue;
        }
        bytes += cursor - begin;
        let block = Block {
            seq,
            e,
            begin,
            len: (cursor - begin) as usize,
        };
        push(block);
    }
    bytes
}

fn read_orders(
    file: &File,
    q: &query::Filter,
    out: &mut Vec<u8>,
    workers: impl FnOnce(u64) -> Result<usize>,
) -> Result<u64> {
    let dir = projection::checked_directory(file)?;
    let count = dir.len() / WIDTH;
    // checked_directory reads the trailer, header and complete terminal
    // record (including the trailer a second time).
    let metadata = (12 + 24 + 24 + dir.len() + count.div_ceil(RUN) * 20 + 24) as u64;
    // One directory walk, with short selections kept on the stack. Record
    // the actual block number and offset even across disjoint time hits.
    let mut local = [Block::default(); RUN];
    let mut used = 0;
    let mut wide = Vec::new();
    let bytes = matching_blocks(&dir, q, |block| {
        if used < RUN {
            local[used] = block;
            used += 1;
        } else {
            if wide.is_empty() {
                wide.extend_from_slice(&local);
            }
            wide.push(block);
        }
    });
    let blocks = if wide.is_empty() {
        &local[..used]
    } else {
        &wide[..]
    };
    let n = if blocks.len() < 2 {
        1
    } else {
        workers(bytes)?.min(blocks.len())
    };
    check((1..=4).contains(&n), "invalid order worker count")?;
    let initial = out.len();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        if n == 1 {
            return read_blocks(file, q, blocks, out);
        }
        // Borrow one open file. Each worker uses positional reads and its own
        // decoder. Limit staged answers even during a day-long query, and
        // consume in feed order regardless of scheduling or timestamps.
        for batch in blocks.chunks(n * 32) {
            std::thread::scope(|scope| -> Result<()> {
                let mut groups = batch.chunks(batch.len().div_ceil(n));
                let first = groups.next().unwrap();
                let mut jobs = Vec::with_capacity(n - 1);
                for group in groups {
                    jobs.push(std::thread::Builder::new().spawn_scoped(scope, move || {
                        let mut answer = Vec::new();
                        read_blocks(file, q, group, &mut answer)?;
                        Ok::<_, io::Error>(answer)
                    })?);
                }
                read_blocks(file, q, first, out)?;
                for job in jobs {
                    let answer = job.join().map_err(|_| invalid("order worker failed"))??;
                    out.extend_from_slice(&answer);
                }
                Ok(())
            })?;
        }
        Ok(())
    }))
    .unwrap_or_else(|_| Err(invalid("invalid order data")));
    if let Err(e) = result {
        out.truncate(initial);
        return Err(e);
    }
    Ok(metadata + bytes)
}

impl Block<'_> {
    fn checked_payload<'a>(&self, buf: &'a [u8]) -> Result<&'a [u8]> {
        let Block { seq, e, .. } = *self;
        let n = word(&e[24..]);
        let (head, payload) = buf.split_at(24);
        check(
            word(head) == seq && word(&head[4..]) == n && word(&head[12..]) == payload.len(),
            "order block framing",
        )?;
        let h: &[u8; 24] = head.try_into().unwrap();
        check_payload(h, payload)?;
        if n < 8 {
            check(
                payload.len() == word(&h[8..])
                    && crc(payload, &[]) as usize == word(&h[16..])
                    && word(&e[40..]) == word(&h[16..]),
                "order literal checksum",
            )?;
        }
        Ok(payload)
    }
}

fn visit_literal(
    payload: &[u8], n: usize, mut visit: impl FnMut(&[u8]) -> Result<()>,
) -> Result<()> {
    let mut data = payload;
    for _ in 0..n {
        let len = data
            .get(1)
            .copied()
            .ok_or_else(|| invalid("short literal"))?;
        check(
            data.len() >= len as usize + 2
                && data[0] == 0
                && len >= 12
                && wire::valid(len, data[2]),
            "invalid literal frame",
        )?;
        let (frame, rest) = data.split_at(len as usize + 2);
        data = rest;
        if matches!(frame[2], b'A' | b'F') {
            visit(frame)?;
        }
    }
    check(data.is_empty(), "trailing literal bytes")
}

fn read_blocks(
    file: &File,
    q: &query::Filter,
    blocks: &[Block<'_>],
    out: &mut Vec<u8>,
) -> Result<()> {
    let mut buf = Vec::new();
    #[cfg(feature = "full-fast")]
    let mut work = order_lane::Work::default();
    for block in blocks {
        let e = block.e;
        let n = word(&e[24..]);
        buf.resize(block.len, 0);
        file.read_exact_at(&mut buf, block.begin)?;
        let payload = block.checked_payload(&buf)?;
        if n < 8 {
            visit_literal(payload, n, |frame| {
                if frame[26..34] == q.symbol.to_be_bytes() {
                    let t = frame[7..13]
                        .iter()
                        .fold(0u64, |v, &x| v << 8 | u64::from(x));
                    if (q.start..q.end).contains(&t) {
                        out.extend_from_slice(frame);
                    }
                }
                Ok(())
            })?;
            continue;
        }
        #[cfg(feature = "full-fast")]
        if placement::placed(e) {
            let (cols, view) = placement::columns(payload, n)?;
            check(payload[25..41] == e[..16], "order block time bounds")?;
            work.select(&cols, view, n, q, out);
            continue;
        }
        #[cfg(not(feature = "full-fast"))]
        let canonical;
        #[cfg(feature = "full-fast")]
        let p = payload;
        #[cfg(not(feature = "full-fast"))]
        let p = if placement::placed(e) {
            canonical = placement::canonical(payload, n)?;
            &canonical[..]
        } else {
            payload
        };
        let d = directory(p, n)?;
        check(p[d + 4..d + 20] == e[..16], "order block time bounds")?;
        #[cfg(feature = "full-fast")]
        work.canonical(p, n, q, out);
        #[cfg(not(feature = "full-fast"))]
        {
            // Portable checked-pages build. Retain the exact same row semantics.
            let b = typed(p.to_vec(), n)?;
            let v = |j, i| input::value(&b, j, i);
            for i in 0..n {
                if matches!(v(4, i) as u8, b'A' | b'F')
                    && v(1, i) == q.symbol
                    && (q.start..q.end).contains(&v(0, i))
                {
                    crate::orders::append(
                        out,
                        v(0, i),
                        q.symbol,
                        v(2, i) as u32,
                        v(3, i) as u32,
                        v(4, i) as u8,
                        v(5, i) as u16,
                        v(6, i) as u16,
                        v(7, i),
                        v(11, i) as u32,
                        v(15, i) as u8,
                    );
                }
            }
        }
    }
    Ok(())
}

#[test]
fn ordered_disjoint_hits_and_late_worker_damage() {
    let q = query::Filter {
        itch: true,
        symbol: u64::from_be_bytes(*b"TEST    "),
        start: 10,
        end: 20,
    };
    // Interleave excluded blocks with hits. Cross the inline plan limit
    // and a four-worker batch boundary, then end on a literal A/F order.
    let mut archive = HEADER.to_vec();
    let mut dir = Vec::new();
    let mut expected = Vec::new();
    let mut selected = 0u64;
    for seq in 0..=260 {
        let n = if seq == 260 { 1 } else { 8 };
        let mut raw = Vec::new();
        for i in 0..n {
            let t = if seq % 2 == 0 { 19 - i } else { 20 + i };
            crate::orders::append(
                &mut raw,
                t as u64,
                q.symbol,
                17,
                200,
                if i % 2 == 0 { b'A' } else { b'F' },
                1,
                0,
                (seq * 8 + i) as u64,
                0,
                b'B',
            );
        }
        let encoded;
        let payload = if n < 8 {
            &raw[..]
        } else {
            encoded = codec::encode(&input::aligned(&raw, n, GROUP), "fusion-pco8");
            &encoded[..]
        };
        if seq % 2 == 0 {
            selected += (24 + payload.len()) as u64;
            expected.extend_from_slice(&raw);
        }
        dir.extend(entry(payload, n, archive.len() as u64 + 24).unwrap());
        write_group(&mut archive, seq, n, &raw, payload).unwrap();
    }
    let late = archive.len() - 1;
    let footer = finish(&dir, archive.len() as u64).unwrap();
    write_group(&mut archive, dir.len() / WIDTH, 0, &[], &footer).unwrap();
    let path = std::env::temp_dir().join(format!(
        "bace-orders-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let mut file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)
        .unwrap();
    fs::remove_file(&path).unwrap();
    file.write_all(&archive).unwrap();
    for workers in 1..=4 {
        let mut out = Vec::new();
        let read = read_orders(&file, &q, &mut out, |bytes| {
            assert_eq!(bytes, selected);
            Ok(workers)
        })
        .unwrap();
        assert_eq!(out, expected);
        assert_eq!(read, selected + (12 + 24 + 24 + footer.len()) as u64);
    }
    file.write_all_at(&[archive[late] ^ 1], late as u64)
        .unwrap();
    for workers in 1..=4 {
        let mut out = vec![7];
        let err = read_orders(&file, &q, &mut out, |_| Ok(workers)).unwrap_err();
        assert_eq!(err.to_string(), "block checksum mismatch");
        assert_eq!(out, [7]);
    }
}
