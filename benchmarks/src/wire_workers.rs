// Private opt-in scheduler. No alternate framing, directory or wire format.
use super::*;
use std::{ffi::OsString, sync::mpsc::sync_channel, thread};

pub(super) fn count(value: Option<OsString>) -> Result<usize> {
    let Some(value) = value else { return Ok(1) };
    match value.to_str() {
        Some("1") => Ok(1),
        Some("2") => Ok(2),
        Some("3") => Ok(3),
        Some("4") => Ok(4),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "BACE_DECODE_WORKERS must be 1, 2, 3 or 4",
        )),
    }
}

struct Job {
    head: [u8; 24],
    payload: Vec<u8>,
    wire: Vec<u8>,
}

pub(super) fn segment(
    r: &mut impl BufRead,
    original: &mut Option<&mut dyn BufRead>,
    w: &mut dyn Write,
    workers: usize,
) -> Result<serde_json::Value> {
    check(
        (2..=4).contains(&workers),
        "expected two to four parallel decoders",
    )?;
    let source_compared = original.is_some();
    thread::scope(|scope| {
        // On all exits these channel endpoints drop *inside* the scope,
        // before joining. Workers can never await a discarded result forever.
        let mut lanes = Vec::with_capacity(workers);
        for _ in 0..workers {
            let (submit, jobs) = sync_channel::<Job>(1);
            let (reply, results) = sync_channel::<Result<Vec<u8>>>(1);
            thread::Builder::new().spawn_scoped(scope, move || {
                for Job {
                    head,
                    payload,
                    mut wire,
                } in jobs
                {
                    let value = std::panic::catch_unwind(move || {
                        decode_wire(&head, payload, &mut wire)?;
                        Ok(wire)
                    })
                    .unwrap_or_else(|_| Err(invalid("worker decode failed")));
                    if reply.send(value).is_err() {
                        break;
                    }
                }
            })?;
            lanes.push((submit, results));
        }
        let mut cmp = Vec::new();
        let mut consume = |seq: usize| -> Result<Vec<u8>> {
            let wire = lanes[seq % workers]
                .1
                .recv()
                .map_err(|_| io::Error::other("decoder disconnected"))??;
            commit_wire(&wire, original, &mut cmp, w)?;
            Ok(wire)
        };
        // Keep two spare buffers across the entire pipeline. Result order
        // follows the sequence number even when a buffer changes lanes.
        let depth = workers + 2;
        let mut sent = 0usize;
        let mut failed_dispatch = false;
        let parsed = records(r, true, source_compared, |head, payload| {
            failed_dispatch = true;
            let wire = if sent < depth {
                Vec::new()
            } else {
                consume(sent - depth)?
            };
            lanes[sent % workers]
                .0
                .send(Job {
                    head,
                    payload,
                    wire,
                })
                .map_err(|_| io::Error::other("decoder disconnected"))?;
            sent += 1;
            failed_dispatch = false;
            Ok(())
        });
        if !failed_dispatch {
            // Even on a later framing error, honor earlier read/write errors
            // in serial order. Recovery truncates at the last complete segment.
            for seq in sent.saturating_sub(depth)..sent {
                consume(seq)?;
            }
        }
        parsed
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_setting_is_bounded() {
        assert_eq!(count(None).unwrap(), 1);
        for n in 1..=4 {
            assert_eq!(count(Some(n.to_string().into())).unwrap(), n);
        }
        for bad in ["0", "5", "-1", "invalid", ""] {
            assert!(count(Some(bad.into())).is_err());
        }
    }

    #[test]
    fn ordered_reuse_and_failure_paths() {
        // Exercise errors after the ready queue has filled. Bound the test
        // itself so an accidental channel cycle fails instead of hanging CI.
        let (tx, rx) = sync_channel(1);
        thread::spawn(move || {
            exercise();
            tx.send(()).unwrap();
        });
        rx.recv_timeout(std::time::Duration::from_secs(90))
            .expect("worker panic or ordered decoder deadlock");
    }

    fn exercise() {
        // Recycle output buffers even on the four-worker path. Each group's
        // timestamp range is distinct, and the literal tail has seven rows.
        let mut raw = Vec::new();
        for i in 0..GROUP * 9 + 7 {
            raw.extend([0, 19, b'D', 0, 3, 0, 4]);
            raw.extend_from_slice(&(i as u64).to_be_bytes()[2..]);
            raw.extend((i as u64).to_be_bytes());
        }
        let mut indexed = Vec::new();
        checked::encode(&mut &raw[..], &mut indexed).unwrap();
        for workers in [1, 2, 3, 4] {
            let mut out = Vec::new();
            let stats = scan_with_workers(
                &mut &indexed[..],
                true,
                Some(&mut &raw[..]),
                &mut out,
                false,
                workers,
            )
            .unwrap();
            assert!(out == raw);
            assert_eq!(stats["decode_workers"], workers);
            assert_eq!(stats["literal_tail_rows"], 7);
        }

        // Preserve the framing checksum but invalidate the restored CRC.
        // This failure must come back from the worker through the queue.
        let mut bad = indexed.clone();
        bad[12 + 16] ^= 1;
        let end = 36 + word(&bad[24..]);
        let sum = crc(&bad[12..32], &bad[36..end]);
        bad[32..36].copy_from_slice(&sum.to_le_bytes());
        let mut out = Vec::new();
        let err = scan_with_workers(&mut &bad[..], true, None, &mut out, false, 2).unwrap_err();
        assert!(err.to_string().contains("restored block checksum mismatch"));
        assert!(out.is_empty());

        let mut original = raw.clone();
        original[12] ^= 1;
        let err = scan_with_workers(
            &mut &indexed[..],
            true,
            Some(&mut &original[..]),
            &mut out,
            false,
            2,
        )
        .unwrap_err();
        assert!(err.to_string().contains("restored bytes differ"));
        assert!(out.is_empty());

        struct Reject;
        impl Write for Reject {
            fn write(&mut self, _: &[u8]) -> Result<usize> {
                Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "simulated output failure",
                ))
            }
            fn flush(&mut self) -> Result<()> {
                Ok(())
            }
        }
        let err =
            scan_with_workers(&mut &indexed[..], true, None, &mut Reject, false, 2).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);

        // A legacy prefix survives a damaged indexed footer. A failed
        // segment contributes no committed bytes even after workers ran.
        let mut joined = vec![];
        let prefix = &raw[..21 * 8];
        pack(&mut &prefix[..], &mut joined).unwrap();
        let first = joined.len();
        joined.extend_from_slice(&indexed[..indexed.len() - 1]);
        let info = scan_with_workers(&mut &joined[..], true, None, &mut out, true, 4).unwrap();
        assert_eq!(info["segments"], 1);
        assert_eq!(info["archive_bytes"], first);
        assert!(info["damage"].is_string());
        out.truncate(info["source_bytes"].as_u64().unwrap() as usize);
        assert_eq!(out, prefix);
    }
}
