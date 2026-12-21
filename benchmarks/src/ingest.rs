// Raw ITCH to one synced archive. The worker owns raw buffers, the caller
// owns the writer, and at most one parsed chunk waits between them.
use super::*;
use std::sync::mpsc::sync_channel;
use std::thread;

pub fn run(args: &[String]) {
    assert_eq!(args.len(), 9, "ingest SRC GROUP DIR FROM TO ROWS METHOD");
    let src = args[2].as_str();
    let group: usize = args[3].parse().unwrap();
    let dir = Path::new(&args[4]);
    let from: u64 = args[5].parse().unwrap();
    let to: u64 = args[6].parse().unwrap();
    let count: usize = args[7].parse().unwrap();
    let method = args[8].as_str();
    assert!(matches!(
        method,
        "raw-pco8" | "fence" | "combined" | "fusion" | "pq-hybrid"
    ));
    assert!(group >= 8 && count >= 8 && to > from);
    let groups = count.div_ceil(group);
    let chunk = group.checked_mul(4).unwrap();
    std::fs::create_dir_all(dir).unwrap();
    let (user0, sys0, _) = cpu();
    let begin = Instant::now();
    thread::scope(|scope| {
        // Place rx inside scope so a writer panic disconnects a blocked send
        // before scope waits for the worker.
        let (tx, rx) = sync_channel::<Vec<RecordBatch>>(1);
        let parser = scope.spawn(move || {
            let mut raw = stream(src, from);
            let mut buf = Vec::with_capacity(12 << 20);
            let mut done = 0;
            let mut total = 0u64;
            while done < count {
                let remaining = count - done;
                // Same boundaries as sprint-build, including the short tail.
                let mut take = remaining.min(chunk);
                if remaining - take < 8 {
                    take = remaining;
                }
                batch(&mut raw, take, &mut buf, &mut []);
                total = total.checked_add(buf.len() as u64).unwrap();
                assert!(total <= to - from, "input exceeded slice");
                // Includes the original byte-for-byte reconstruction check.
                let data = input::batches(&buf, "itch", group);
                assert_eq!(data[0].schema().metadata()["edges"], "[[],[]]");
                assert_eq!(data.iter().map(RecordBatch::num_rows).sum::<usize>(), take);
                if tx.send(data).is_err() {
                    return;
                }
                done += take;
            }
            assert_eq!(total, to - from);
            assert_eq!(raw.stream_position().unwrap(), to);
        });

        let mut received = 0;
        let mut batches = 0;
        if method == "pq-hybrid" {
            let mut file = BufWriter::with_capacity(1 << 20, output(dir, method));
            let mut writer = None;
            for data in rx {
                let a = writer.get_or_insert_with(|| {
                    let schema = data[0].schema();
                    let options = hybrid(&schema, group);
                    ArrowWriter::try_new(Vec::new(), schema, Some(options)).unwrap()
                });
                for b in &data {
                    a.write(b).unwrap();
                    a.flush().unwrap();
                    received += b.num_rows();
                    batches += 1;
                }
                if received == count {
                    a.finish().unwrap();
                }
                file.write_all(a.inner()).unwrap();
                a.inner_mut().clear();
            }
            parser.join().unwrap();
            assert_eq!((received, batches), (count, groups));
            file.flush().unwrap();
            file.get_ref().sync_all().unwrap();
        } else {
            let mut file = column(dir, method, groups);
            for data in rx {
                received += data.iter().map(RecordBatch::num_rows).sum::<usize>();
                batches += data.len();
                file.append(&encode(method, &data));
            }
            parser.join().unwrap();
            assert_eq!((received, batches), (count, groups));
            file.finish(); // patches directory, flushes and calls sync_all
        }
    });
    let wall_ns = u64::try_from(begin.elapsed().as_nanos()).unwrap();
    let (user1, sys1, peak) = cpu();
    let bytes = dir.join(method).metadata().unwrap().len();
    assert!(wall_ns > 0 && bytes > 0);
    println!(
        "{}",
        json!({
            "method": method, "rows": count, "group": group, "groups": groups,
            "from": from, "to": to, "source_bytes": to-from, "bytes": bytes,
            "wall_ns": wall_ns, "source_mb_s": (to-from) as f64 * 1000.0 / wall_ns as f64,
            "process_peak_bytes": peak, "peak_rss": peak, "user_s":user1-user0, "sys_s":sys1-sys0,
            "threads": 2, "channel_capacity": 1, "source_reconstruction_checked": true,
            "synced": true
        })
    );
}
