// A/F quantities are stored as absolute values in each of eight symbol
// buckets. SUM ignores order and zeroes, so neither row IDs nor prices
// need decoding. This is a projection for reduction, not row-ordered output.
use super::*;
use pco::standalone::simple_decompress_into;

fn take<'a>(src: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    let (part, rest) = src.split_at_checked(n).ok_or_else(|| invalid("projection bounds"))?;
    *src = rest;
    Ok(part)
}

fn size(src: &mut &[u8]) -> Result<usize> {
    Ok(word(take(src, 4)?))
}

fn stream<'a>(src: &mut &'a [u8]) -> Result<&'a [u8]> {
    let n = size(src)?;
    check(n > 0, "empty lane stream")?;
    take(src, n)
}

// Validate all outer lengths even though only streams 2 and 3 are needed.
fn fields(p: &[u8], n: usize) -> Result<(&[u8], &[u8])> {
    let d = directory(p, n)?;
    let data = &p[d + 48..];
    check(data.len() >= 57, "missing length table")?;
    let (mut body, lengths) = data.split_at(data.len() - 57);
    take(&mut body, word(&p[d + 36..]))?;
    take(&mut body, word(&p[d + 40..]))?;
    let mut selected: [&[u8]; 2] = [&[]; 2];
    for (i, b) in lengths.chunks_exact(3).enumerate() {
        let len = u32::from_le_bytes([b[0], b[1], b[2], 0]) as usize;
        let col = take(&mut body, len)?;
        if i < 2 {
            selected[i] = col;
        }
    }
    check(body.is_empty(), "trailing column bytes")?;
    Ok((selected[0], selected[1]))
}

fn full_sum(batch: RecordBatch) -> Result<u64> {
    let qty = batch.column(2).as_any().downcast_ref::<UInt32Array>()
        .ok_or_else(|| invalid("expected add_shares"))?;
    Ok(qty.values().iter().map(|&v| u64::from(v)).sum())
}

pub(super) fn block_sum(job: Job, scratch: &mut [u32]) -> Result<u64> {
    if job.n < 8 {
        return full_sum(decode_job(job)?);
    }
    let head = job.check.ok_or_else(|| invalid("expected checked group"))?;
    check_payload(&head, &job.p)?;
    let payload = if job.p.get(8) == Some(&27) {
        placement::canonical(&job.p,job.n)?
    } else { job.p };
    let (lanes, mut sparse) = fields(&payload, job.n)?;
    let symbols = size(&mut sparse)?;
    take(&mut sparse, symbols)?;
    check(symbols % 10 == 0 && sparse.len() % 10 == 0, "exception layout")?;
    if !sparse.is_empty() {
        // Non-ITCH typed inputs can set a non-add qty or price. The full
        // reader checks row placement and resolves those exceptions.
        return full_sum(typed(payload, job.n)?);
    }

    let (headers, body) = lanes.split_at_checked(32).ok_or_else(|| invalid("bucket header"))?;
    bucket_sum(headers, body, job.n, scratch, None)
}

fn bucket_sum(
    headers: &[u8],
    mut lanes: &[u8],
    mut remaining: usize,
    scratch: &mut [u32],
    entry: Option<&[u8]>,
) -> Result<u64> {
    let mut sum = 0u64; // At most 65,536 u32s per group.
    for (i, len) in headers.chunks_exact(4).enumerate() {
        let mut lane = take(&mut lanes, word(len))?;
        if let Some(e) = entry {
            check(crc(lane, &[]) as usize == word(&e[44 + i * 4..]), "bucket checksum")?;
        }
        let count = size(&mut lane)?;
        if count != 0 {
            let keys = size(&mut lane)?;
            let attributed = size(&mut lane)?;
            check(count <= remaining && keys > 0 && keys <= count && attributed <= count,
                  "invalid lane counts")?;
            remaining -= count;
            take(&mut lane, 2 * attributed)?;
            for _ in 0..3 {
                stream(&mut lane)?; // positions, ticker dictionary, ticker IDs
            }
            let qty = stream(&mut lane)?;
            stream(&mut lane)?; // price residuals
            let dst = &mut scratch[..count];
            let info = simple_decompress_into(qty, &mut *dst)
                .map_err(|_| invalid("bad quantity stream"))?;
            check(info.finished && info.n_processed == count, "quantity count")?;
            sum += dst.iter().map(|&v| u64::from(v)).sum::<u64>();
        }
        check(lane.is_empty(), "trailing lane bytes")?;
    }
    check(lanes.is_empty(), "trailing bucket bytes")?;
    Ok(sum)
}

pub(super) fn sum_shares(r: &mut impl BufRead) -> Result<(u128, usize)> {
    let mut scratch = vec![0u32; GROUP];
    let (mut sum, mut rows) = (0u128, 0usize);
    read_jobs(r, false, |job| {
        rows = rows.checked_add(job.n).ok_or_else(|| invalid("row count"))?;
        sum += u128::from(block_sum(job, &mut scratch)?);
        Ok(())
    })?;
    Ok((sum, rows))
}

// One immutable indexed v1 segment. Read the entire directory once and
// check its framing before allowing any indexed offset to drive file I/O.
use std::os::unix::fs::FileExt;

pub(super) fn checked_directory(file: &File) -> Result<Vec<u8>> {
    let meta = file.metadata()?;
    let len = meta.len();
    check(meta.is_file() && len >= 60, "short v1 file")?;
    let mut header = [0; 12];
    file.read_exact_at(&mut header, 0)?;
    check(&header == HEADER, "expected indexed v1 file")?;
    let mut tail = [0; 24];
    file.read_exact_at(&mut tail, len - 24)?;
    let n = word(&tail[16..]);
    check((&tail[..8] == MAGIC || &tail[..8] == placement::TAG) && u64le(&tail[8..]) == len && n <= MAX / WIDTH, "bad trailer")?;
    let bytes = n * WIDTH + n.div_ceil(RUN) * 20 + 24;
    check(bytes <= MAX && len >= 36 + bytes as u64, "directory length")?;
    let at = len - 24 - bytes as u64;
    let mut h = [0u8; 24];
    file.read_exact_at(&mut h, at)?;
    check(word(&h) == n && h[4..12] == [0; 8] && word(&h[12..]) == bytes
          && word(&h[16..]) == 0, "bad terminal record")?;
    let mut body = vec![0; bytes];
    file.read_exact_at(&mut body, at + 24)?;
    check_payload(&h, &body)?;
    check(body[n * WIDTH..] == directory_suffix(&body[..n * WIDTH], at)?, "bad index checksums")?;
    body.truncate(n * WIDTH);
    let mut cursor = 12u64;
    for e in body.chunks_exact(WIDTH) {
        let rows = word(&e[24..]);
        let pos = u64le(&e[16..]);
        let ts = word(&e[28..]);
        let map = word(&e[32..]);
        let size = placement::total(e);
        check((1..=GROUP).contains(&rows) && pos <= at && pos >= cursor + 24, "record offset")?;
        if rows < 8 {
            check(pos == cursor + 24 && (14 * rows..=52 * rows).contains(&ts)
                  && ts as u64 <= at - pos, "literal extent")?;
            cursor = pos + ts as u64;
        } else {
            let prefix = pos - cursor - 24;
            check((66..=4162).contains(&prefix) && size as u64 <= at - pos
                  && size as u64 + prefix <= MAX as u64
                  && map >= rows.div_ceil(4096) * 20 && ts + map + 32 + 57 <= size,
                  "bad group extent")?;
            cursor = pos + size as u64;
        }
    }
    check(cursor == at, "unindexed bytes")?;
    Ok(body)
}

// This reads submitted A/F shares, not arbitrary synthetic values put in
// non-add fields. Like a stock query it checks each used range. The strict
// sum remains available for full payload CRCs, even on unrelated fields.
pub(super) fn range_sum(file: &File) -> Result<(u128, usize, &'static str)> {
    let dir = checked_directory(file)?;
    if dir.chunks_exact(WIDTH).any(placement::placed) {
        let (sum,rows) = placement::project(file, &dir)?;
        return Ok((sum, rows, "quantities"));
    }
    let mut scratch = vec![0; GROUP];
    let mut map = Vec::new();
    let mut data = Vec::new();
    let (mut sum, mut rows) = (0u128, 0usize);

    // Two bounded stages, both on this thread. First fetch just the map,
    // then use its CRC-checked lengths to request exactly the eight buckets.
    // The ring retains only the 32-byte length tables, never a payload.
    const LEAD: usize = 8;
    let mut tables = [[0u8; 32]; LEAD];
    let count = dir.len() / WIDTH;
    let entry = |i: usize| &dir[i * WIDTH..(i + 1) * WIDTH];
    for step in 0..count + 2 * LEAD {
        if step < count {
            let e = entry(step);
            if word(&e[24..]) >= 8 {
                advise(Some(file), u64le(&e[16..]) + word(&e[28..]) as u64, word(&e[32..]) + 32);
            }
        }
        let headers = tables[step % LEAD];
        if (LEAD..count + LEAD).contains(&step) {
            let e = entry(step - LEAD);
            if word(&e[24..]) >= 8 {
                let ts = word(&e[28..]);
                let index = word(&e[32..]);
                let start = u64le(&e[16..]) + ts as u64;
                map.resize(index + 32, 0);
                file.read_exact_at(&mut map, start)?;
                check(crc(&map, &[]) as usize == word(&e[40..]), "damaged bucket table")?;
                let next = &mut tables[step % LEAD];
                next.copy_from_slice(&map[index..]);
                let bytes: usize = next.chunks_exact(4).map(word).sum();
                check(bytes + ts + map.len() + 57 <= word(&e[36..]), "oversized buckets")?;
                advise(Some(file), start + map.len() as u64, bytes);
            }
        }
        if step < 2 * LEAD {
            continue;
        }
        let i = step - 2 * LEAD;
        let e = entry(i);
        let n = word(&e[24..]);
        let pos = u64le(&e[16..]);
        let ts = word(&e[28..]);
        rows = rows.checked_add(n).ok_or_else(|| invalid("row count"))?;
        if n < 8 {
            let mut head = [0; 24];
            file.read_exact_at(&mut head, pos - 24)?;
            let mut p = vec![0; ts];
            file.read_exact_at(&mut p, pos)?;
            check(word(&head) == i && word(&head[4..]) == n && word(&head[12..]) == ts
                  && crc(&p, &[]) as usize == word(&e[40..]), "bad literal group")?;
            sum += u128::from(block_sum(Job { p, n, check: Some(head) }, &mut scratch)?);
            continue;
        }
        let start = pos + (ts + word(&e[32..]) + 32) as u64;
        let bytes: usize = headers.chunks_exact(4).map(word).sum();
        if bytes > data.len() {
            data.resize(bytes, 0);
        }
        file.read_exact_at(&mut data[..bytes], start)?;
        sum += u128::from(bucket_sum(&headers, &data[..bytes], n, &mut scratch, Some(e))?);
    }
    Ok((sum, rows, "order-buckets"))
}
