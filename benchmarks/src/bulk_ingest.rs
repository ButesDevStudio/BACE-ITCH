// Ordered encoder. Same group boundaries, footer and checksum coverage
// as checked::encode. The caller must still sync, re-read and verify against
// the complete source before publishing, regardless of the precheck mode.
use super::*;
use std::sync::mpsc::sync_channel;

fn buffer() -> Vec<u8> {
    Vec::with_capacity(52 * GROUP)
}

#[inline]
fn frame_size(h: &[u8]) -> Result<usize> {
    check(
        h[0] == 0 && wire::valid(h[1], h[2]),
        "unsupported ITCH message or invalid length",
    )?;
    Ok(2 + usize::from(h[1]))
}

// One copy per contiguous span of complete frames, no read-ahead past the
// requested group. Tiny reads are needed only when a frame crosses a span.
fn collect(r: &mut impl BufRead, raw: &mut Vec<u8>) -> Result<usize> {
    #[cfg(feature = "ingest-trace")]
    let _frame = crate::ingest_trace::enter(crate::ingest_trace::Stage::Frame);
    raw.clear();
    let mut n = 0;
    while n < GROUP {
        let span = r.fill_buf()?;
        if span.is_empty() {
            break;
        }
        let mut end = 0;
        while n < GROUP && span.len() - end >= 3 {
            let next = end + frame_size(&span[end..])?;
            if next > span.len() {
                break;
            }
            n += 1;
            end = next;
        }
        if end != 0 {
            raw.extend_from_slice(&span[..end]);
            r.consume(end);
        } else {
            let mut h = [0; 3];
            r.read_exact(&mut h)?;
            let len = frame_size(&h)?;
            let start = raw.len();
            raw.extend_from_slice(&h);
            raw.resize(start + len, 0);
            r.read_exact(&mut raw[start + 3..])?;
            n += 1;
        }
    }
    Ok(n)
}

struct Work {
    seq: usize,
    rows: usize,
    raw: Vec<u8>,
}

struct Packed {
    input: Work,
    payload: Option<Vec<u8>>,
}

// Independent inverse of the 21-column ITCH mapping. Compare every byte
// of every complete wire frame directly; inactive union slots don't exist on
// the wire. Dispatch using the reconstructed kind and fixed schema widths,
// never offsets supplied by the raw length byte or by the parser's plan.
#[cfg(feature = "compare-wire")]
fn same_wire(batch: &RecordBatch, mut raw: &[u8]) -> bool {
    #[cfg(feature = "ingest-trace")]
    let _wire = crate::ingest_trace::enter(crate::ingest_trace::Stage::Wire);
    let schema = batch.schema();
    if batch.num_columns() != 21
        || batch.columns().iter().any(|c| c.null_count() != 0)
        || schema.metadata().get("format").map(String::as_str) != Some("itch")
        || schema.metadata().get("edges").map(String::as_str) != Some("[[],[]]")
    {
        return false;
    }
    macro_rules! col {
        ($j:literal, $ty:ty) => {
            batch
                .column($j)
                .as_any()
                .downcast_ref::<$ty>()
                .unwrap()
                .values()
        };
    }
    let ts = col!(0, UInt64Array);
    let sym = col!(1, UInt64Array);
    let shares = col!(2, UInt32Array);
    let price = col!(3, UInt32Array);
    let kind = col!(4, UInt8Array);
    let locate = col!(5, UInt16Array);
    let tracking = col!(6, UInt16Array);
    let a = col!(7, UInt64Array);
    let b = col!(8, UInt64Array);
    let c = col!(9, UInt64Array);
    let x = col!(11, UInt32Array);
    let y = col!(12, UInt32Array);
    let z = col!(13, UInt32Array);
    let f = col!(15, UInt8Array);
    let g = col!(16, UInt8Array);
    let h = col!(17, UInt8Array);
    for i in 0..batch.num_rows() {
        if raw.len() < 13
            || raw[0] != 0
            || raw[2] != kind[i]
            || raw[3..5] != locate[i].to_be_bytes()
            || raw[5..7] != tracking[i].to_be_bytes()
            || ts[i] >> 48 != 0
            || raw[7..13] != ts[i].to_be_bytes()[2..]
        {
            return false;
        }
        macro_rules! frame {
            ($length:literal; $($field:ident),+ $(; $u40:ident)?) => {{
                if raw[1]!=$length || raw.len()<$length+2 {return false;}
                let (m,rest)=raw.split_at($length+2);
                let mut offset=13;
                $(
                    let bytes=$field[i].to_be_bytes();
                    if m[offset..offset+bytes.len()]!=bytes {return false;}
                    offset+=bytes.len();
                )+
                $(
                    if $u40[i]>>40!=0 || m[offset..offset+5]!=$u40[i].to_be_bytes()[3..] {return false;}
                    offset+=5;
                )?
                if offset!=m.len(){return false;}
                raw=rest;
            }};
        }
        match kind[i] {
            b'A' => frame!(36; a,f,shares,sym,price),
            b'D' | b'B' => frame!(19; a),
            b'X' => frame!(23; a,x),
            b'U' => frame!(35; a,b,x,y),
            b'L' => frame!(26; x,sym,f,g,h),
            b'E' => frame!(31; a,x,b),
            b'F' => frame!(40; a,f,shares,sym,price,x),
            b'R' => frame!(39; sym,f,g,x,h,a; b),
            b'H' => frame!(25; sym,f,g,x),
            b'Y' | b'N' => frame!(20; sym,f),
            b'S' | b'W' => frame!(12; f),
            b'P' => frame!(44; a,f,x,sym,y,b),
            b'C' => frame!(36; a,x,b,f,y),
            b'I' => frame!(50; a,b,f,sym,x,y,z,g,h),
            b'K' => frame!(28; sym,x,f,y),
            b'V' => frame!(35; a,b,c),
            b'Q' => frame!(40; a,sym,x,b,f),
            b'J' => frame!(35; sym,x,y,a),
            b'h' => frame!(21; sym,f,g),
            _ => return false,
        }
    }
    raw.is_empty()
}

fn pack(input: Work) -> (Packed, Instant) {
    let data = if input.rows < 8 {
        Vec::new()
    } else {
        #[cfg(feature = "compare-wire")]
        {
            let b = input::typed_unchecked_rebuild(&input.raw, input.rows);
            assert_eq!(b.num_rows(), input.rows);
            assert!(
                same_wire(&b, &input.raw),
                "pre-encode ITCH byte comparison failed"
            );
            vec![b]
        }
        #[cfg(not(feature = "compare-wire"))]
        {
            input::aligned(&input.raw, input.rows, GROUP)
        }
    };
    let start = Instant::now();
    #[cfg(feature = "ingest-trace")]
    let _layout = crate::ingest_trace::enter(crate::ingest_trace::Stage::Layout);
    let payload = (!data.is_empty()).then(|| codec::encode(&data, "fusion-pco8"));
    (Packed { input, payload }, start)
}

// Only the coordinator can change offsets, append checksums or touch the file.
struct Output {
    placed: bool,
    dir: Vec<u8>,
    offset: u64,
    rows: usize,
}

impl Output {
    fn append(&mut self, w: &mut impl Write, block: Packed) -> Result<Vec<u8>> {
        #[cfg(feature = "ingest-trace")]
        let _layout = crate::ingest_trace::enter(crate::ingest_trace::Stage::Layout);
        let Packed { input, payload } = block;
        let p = payload.as_deref().unwrap_or(&input.raw);
        check(
            input.seq == self.dir.len() / WIDTH,
            "out-of-order encoder result",
        )?;
        check(self.dir.len() + WIDTH <= MAX, "segment directory limit")?;
        // Only the ordered writer knows the final byte offset. Place the
        // encoded streams once here, before the directory and CRC are made.
        // Raw 1..7-row tails have no compressed lanes to place.
        let placed;
        let p = if self.placed && input.rows >= 8 {
            placed = placement::pack(p, input.rows, self.offset + 24)?;
            check(placed.len() == p.len(), "placement changed group length")?;
            placed.as_slice()
        } else {
            p
        };
        self.dir.extend(entry(p, input.rows, self.offset + 24)?);
        write_group(w, input.seq, input.rows, &input.raw, p)?;
        self.offset += 24 + p.len() as u64;
        self.rows += input.rows;
        Ok(input.raw)
    }
}

// At most two outstanding groups per encoder. A slow lane backpressures the
// coordinator instead of growing an unbounded map of out-of-order results.
// On any I/O error, dropping both channel ends unblocks all scoped workers.
fn parallel(
    r: &mut impl BufRead,
    w: &mut impl Write,
    out: &mut Output,
    workers: usize,
) -> Result<()> {
    std::thread::scope(|scope| {
        let mut lanes = Vec::with_capacity(workers);
        for _ in 0..workers {
            let (send, receive) = sync_channel::<Work>(1);
            let (done, take) = sync_channel::<Packed>(1);
            scope.spawn(move || {
                for work in receive {
                    if done.send(pack(work).0).is_err() {
                        break;
                    }
                }
            });
            lanes.push((send, take));
        }
        let mut sent = 0usize;
        let mut committed = 0usize;
        let mut commit = |index: usize| {
            let block = lanes[index % workers]
                .1
                .recv()
                .map_err(|_| invalid("encoder stopped before completing group"))?;
            out.append(w, block)
        };
        loop {
            let mut raw = if sent - committed == 2 * workers {
                let recycled = commit(committed)?;
                committed += 1;
                recycled
            } else {
                buffer()
            };
            let rows = collect(r, &mut raw)?;
            if rows == 0 {
                break;
            }
            lanes[sent % workers]
                .0
                .send(Work {
                    seq: sent,
                    rows,
                    raw,
                })
                .map_err(|_| invalid("encoder stopped while accepting group"))?;
            sent += 1;
        }
        while committed < sent {
            commit(committed)?;
            committed += 1;
        }
        Ok(())
    })
}

// 0 delegates to the original serial reader with the reference precheck.
// 1 uses bulk serial framing. 2..=4 use that many encoder threads plus
// one coordinator. No mode skips verification. Report the parallel third
// field as null: overlapping times don't measure prepared throughput.
pub(super) fn encode(
    r: &mut impl BufRead,
    w: &mut impl Write,
    workers: usize,
) -> Result<(usize, u64, u64)> {
    write_indexed(r, w, workers, false)
}

pub(super) fn write_indexed(
    r: &mut impl BufRead,
    w: &mut impl Write,
    workers: usize,
    placed: bool,
) -> Result<(usize, u64, u64)> {
    check(workers <= 4 && (!placed || workers > 0), "expected 1..=4 encoder workers")?;
    if workers == 0 {
        return super::encode(r, w);
    }
    let mut out = Output {
        placed,
        dir: Vec::new(),
        rows: 0,
        offset: HEADER.len() as u64,
    };
    let start = Instant::now();
    w.write_all(HEADER)?;
    let mut prep = start.elapsed();
    if workers == 1 {
        let mut raw = buffer();
        loop {
            let rows = collect(r, &mut raw)?;
            if rows == 0 {
                break;
            }
            let work = Work {
                seq: out.dir.len() / WIDTH,
                rows,
                raw,
            };
            let (packed, start) = pack(work);
            raw = out.append(w, packed)?;
            prep += start.elapsed();
        }
    } else {
        parallel(r, w, &mut out, workers)?;
    }
    let start = Instant::now();
    let footer = finish(&out.dir, out.offset)?;
    write_group(w, out.dir.len() / WIDTH, 0, &[], &footer)?;
    prep += start.elapsed();
    let serial_ns = if workers == 1 {
        prep.as_nanos() as u64
    } else {
        0
    };
    Ok((out.rows, out.offset + 24 + footer.len() as u64, serial_ns))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(rows: usize) -> Vec<u8> {
        let mut raw = Vec::with_capacity(30 * rows);
        for i in 0..rows {
            let add = i % 3 == 0;
            raw.extend(if add { [0, 36, b'A'] } else { [0, 19, b'D'] });
            raw.extend([0, 7, 0, 0]);
            raw.extend(&(i as u64).to_be_bytes()[2..]);
            raw.extend((i as u64 + 1).to_be_bytes());
            if add {
                raw.push(b'B');
                raw.extend(100u32.to_be_bytes());
                raw.extend(b"TEST    ");
                raw.extend((12345 + i as u32).to_be_bytes());
            }
        }
        raw
    }

    #[test]
    fn bulk_crosses_tiny_buffers_and_rejects_partial_frames() {
        let raw = sample(41);
        let mut got = Vec::new();
        for cap in [1, 2, 3, 13, 21, 38, 73, 4096] {
            let mut source = BufReader::with_capacity(cap, raw.as_slice());
            assert_eq!(collect(&mut source, &mut got).unwrap(), 41);
            assert_eq!(got, raw);
            assert_eq!(collect(&mut source, &mut got).unwrap(), 0);
        }
        for end in 1..38 {
            assert!(collect(&mut &raw[..end], &mut got).is_err());
        }
        for bad in [[1, 12, b'S'], [0, 11, b'S'], [0, 12, b'?']] {
            assert!(collect(&mut bad.as_slice(), &mut got).is_err());
        }
        assert!(encode(&mut raw.as_slice(), &mut Vec::new(), 5).is_err());
    }

    #[test]
    fn bulk_byte_parity_and_order_under_backpressure() {
        for n in [0, 7, 8, 6 * GROUP + 3] {
            let raw = sample(n);
            let mut expected = Vec::new();
            super::super::encode(&mut raw.as_slice(), &mut expected).unwrap();
            for workers in 1..=4 {
                let mut bytes = Vec::new();
                let mut r = BufReader::with_capacity(8191, raw.as_slice());
                let (rows, size, ns) = encode(&mut r, &mut bytes, workers).unwrap();
                assert_eq!(rows, n);
                assert_eq!(size, bytes.len() as u64);
                assert_eq!(bytes, expected);
                if workers > 1 {
                    assert_eq!(ns, 0);
                }
            }
            let mut restored = Vec::new();
            scan(
                &mut expected.as_slice(),
                true,
                Some(&mut raw.as_slice()),
                &mut restored,
            )
            .unwrap();
            assert_eq!(restored, raw);
        }
    }

    #[cfg(feature = "compare-wire")]
    #[test]
    fn compare_all_itch_variants_and_each_mutated_wire_byte() {
        let mut raw = Vec::new();
        let mut n = 0;
        for len in 12..=50u8 {
            for kind in 0..=u8::MAX {
                if wire::valid(len, kind) {
                    raw.extend([0, len, kind]);
                    raw.extend((1..len).map(|j| j.wrapping_mul(137).wrapping_add(kind)));
                    n += 1;
                }
            }
        }
        assert_eq!(n, 22);
        let b = input::typed_unchecked_rebuild(&raw, n);
        assert_eq!(input::rebuild(&b), raw);
        assert!(same_wire(&b, &raw));
        for i in 0..raw.len() {
            raw[i] ^= 1;
            assert!(!same_wire(&b, &raw), "undetected mismatch at byte {i}");
            raw[i] ^= 1;
        }
        assert!(!same_wire(&b, &raw[..raw.len() - 1]));
        raw.push(0);
        assert!(!same_wire(&b, &raw));
    }

    #[test]
    fn bulk_partial_input_cancels_waiting_workers() {
        let mut raw = sample(GROUP + 1);
        raw.pop();
        assert!(encode(&mut raw.as_slice(), &mut io::sink(), 2).is_err());
    }
}
