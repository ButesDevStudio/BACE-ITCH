#![allow(dead_code, reason = "only the standalone binary runs the screen in these shared modules")]
// Accumulate one panel per worker, then merge only the compact integer totals.
// Nothing becomes visible to the caller if any selected block fails validation.
use super::*;
use crate::lanes::pages::flow_lane::{Panel, Selection, Work, MINUTE, MINUTES, OPEN};

fn reduce(file: &File, blocks: &[Block<'_>], selection: &Selection) -> Result<Panel> {
    let mut work = Work::default();
    let mut out = selection.empty();
    let mut buf = Vec::new();
    let mut pending = blocks;
    while let Some(first) = pending.first() {
        // Coalesce adjacent records only. A large single record remains
        // bounded by the validated directory's maximum payload size.
        let mut len = first.len;
        let mut count = 1;
        for next in &pending[1..] {
            if next.begin != first.begin + len as u64 || len + next.len > 2 << 20 {
                break;
            }
            len += next.len;
            count += 1;
        }
        buf.resize(len, 0);
        file.read_exact_at(&mut buf, first.begin)?;
        let (batch, rest) = pending.split_at(count);
        pending = rest;
        let mut src = &buf[..];
        for block in batch {
            let (record, tail) = src.split_at(block.len);
            src = tail;
            let payload = block.checked_payload(record)?;
            let e = block.e;
            let n = word(&e[24..]);
            if n < 8 {
                visit_literal(payload, n, |frame| {
                    selection.literal(frame, &mut out);
                    Ok(())
                })?;
                continue;
            }
            let (cols, buckets) = if placement::placed(e) {
                let view = placement::columns(payload, n)?;
                check(payload[25..41] == e[..16], "order block time bounds")?;
                view
            } else {
                let d = directory(payload, n)?;
                check(payload[d + 4..d + 20] == e[..16], "order block time bounds")?;
                order_lane::canonical_columns(payload, n)
            };
            work.reduce(&cols, buckets, n, selection, &mut out);
        }
    }
    Ok(out)
}

pub(crate) fn collect(file: &File, symbols: &[u64]) -> Result<Panel> {
    check(!symbols.is_empty(), "empty symbol list")?;
    let selection = Selection::new(symbols);
    let window = query::Filter {
        itch: true,
        symbol: symbols[0], // matching_blocks filters only on time.
        start: OPEN,
        end: OPEN + MINUTES as u64 * MINUTE,
    };
    let dir = projection::checked_directory(file)?;
    let mut blocks = Vec::new();
    let bytes = matching_blocks(&dir, &window, |block| blocks.push(block));
    if blocks.is_empty() {
        return Ok(selection.empty());
    }
    let workers = worker_count(bytes)?.min(blocks.len());
    let selection = &selection;
    std::panic::catch_unwind(|| {
        std::thread::scope(|scope| -> Result<Panel> {
            let mut groups = blocks.chunks(blocks.len().div_ceil(workers));
            let first = groups.next().unwrap();
            let mut jobs = Vec::new();
            for group in groups {
                jobs.push(std::thread::Builder::new().spawn_scoped(scope, move || {
                    reduce(file, group, selection)
                })?);
            }
            let mut result = reduce(file, first, selection)?;
            for job in jobs {
                let part = job.join().map_err(|_| invalid("flow worker failed"))??;
                for (dst, src) in result.iter_mut().flatten().zip(part.into_iter().flatten()) {
                    for (slot, x) in dst.iter_mut().zip(src) {
                        *slot = slot.checked_add(x).ok_or_else(|| invalid("flow overflow"))?;
                    }
                }
            }
            Ok(result)
        })
    })
    .unwrap_or_else(|_| Err(invalid("invalid flow block")))
}
