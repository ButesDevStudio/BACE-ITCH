include!("engine.rs");
#[cfg(all(test, feature = "full-fast"))]
mod flow_score;

fn main() {
    assert!(cfg!(target_endian = "little"));
    let args: Vec<_> = std::env::args().collect();
    let op = args[1].as_str();
    #[cfg(feature = "checked-pages")]
    if matches!(op, "orders" | "order-trial") {
        return orders::command(&args);
    }
    #[cfg(feature = "checked-pages")]
    if op == "v1-control" {
        return scale::sprint::mission_control(&args);
    }
    #[cfg(feature = "checked-pages")]
    if op.starts_with("v1-") {
        return container::checked::command(&args);
    }
    if op == "raw-reference" { return raw_reference::run(&args); }
    if op == "emit-itch" {
        return scale::sprint::emit(&args);
    }
    if op == "tuned" {
        return tuned::run(&args);
    }
    if op == "verify-stream" {
        return input::verify_stream(&args);
    }
    if op == "arrow" {
        return bridge::run(&args);
    }
    if matches!(
        op,
        "convert" | "restore" | "verify" | "inspect" | "recover" | "query"
    ) {
        return container::run(&args);
    }
    let ipc = &args[2];
    let group: usize = args[3].parse().unwrap();
    assert!(group > 0);
    if matches!(
        op,
        "ingest"
            | "sprint-build"
            | "sprint-check"
            | "scale-build"
            | "scale-check"
            | "race-build"
            | "race-check"
            | "fence-build"
            | "fence-check"
    ) {
        scale::run(&args);
        return;
    }
    if op == "profile" {
        let raw = std::fs::read(ipc).unwrap();
        let batches = input::batches(
            &raw,
            if ipc.ends_with(".itch") {
                "itch"
            } else {
                "quotes"
            },
            group,
        );
        for j in 0..batches[0].num_columns() {
            let (mut zero, mut changes, mut drops, mut gcd, mut edges) = (0, 0, 0, 0u64, 0);
            let mut distinct = std::collections::HashSet::new();
            for b in &batches {
                let mut prev = 0;
                for i in 0..b.num_rows() {
                    let x = input::value(b, j, i);
                    distinct.insert(x);
                    zero += (x == 0) as usize;
                    changes += (x != prev) as usize;
                    drops += (i > 0 && x < prev) as usize;
                    edges += ((x == 0) != (prev == 0)) as usize;
                    let mut v = x;
                    while v != 0 {
                        (gcd, v) = (v, gcd % v);
                    }
                    prev = x;
                }
            }
            println!(
                "{} {} {} {} {} {} {}",
                batches[0].schema().field(j).name(),
                zero,
                changes,
                drops,
                edges,
                distinct.len(),
                gcd
            );
        }
        return;
    }
    if op == "prepare" {
        let raw = std::fs::read(&args[4]).unwrap();
        let itch = args[4].ends_with(".itch");
        let data = input::batches(&raw, if itch { "itch" } else { "quotes" }, group);
        let mut w =
            arrow_ipc::writer::FileWriter::try_new(File::create(ipc).unwrap(), &data[0].schema())
                .unwrap();
        for b in &data {
            w.write(b).unwrap()
        }
        w.finish().unwrap();
        let q = query::Filter::select(&data, itch);
        let answer = q.compute(&data);
        assert!(answer[1] > 0);
        let rows: usize = data.iter().map(|b| b.num_rows()).sum();
        let bytes: usize = data
            .iter()
            .flat_map(|b| b.columns())
            .map(|a| a.len() * a.data_type().primitive_width().unwrap())
            .sum();
        println!(
            "{}",
            json!({"rows":rows,"source_bytes":raw.len(),"typed_bytes":bytes,"groups":data.len(),"itch":itch,"symbol":q.symbol,"start":q.start,"end":q.end,"reference":answer.map(|v|v.to_string()),"fields":data[0].schema().fields().iter().map(|f|format!("{} {:?}",f.name(),f.data_type())).collect::<Vec<_>>()})
        );
        return;
    }
    let name = &args[4];
    let path = &args[5];
    let parquet = name.starts_with("pq-");
    let codec_name = match name.as_str() {
        "compact" => "compact-pco8",
        "fence" => "fence-pco8",
        "indexed" => "indexed-pco8",
        "lanes" => "lanes-pco8",
        x => x,
    };
    let read = |b: Bytes| {
        if parquet {
            pq::read(b, None, group)
        } else if matches!(b[8], 8..=11) {
            lanes::read(b, None).0
        } else {
            codec::read(b, None)
        }
    };
    let m = match op {
        "encode" | "encode-save" => {
            let data = load(ipc);
            let mut stats = codec::Timings::default();
            let (buf, mut m) = measure(|| {
                if parquet {
                    pq::encode(&data, name)
                } else {
                    codec::encode_timed(&data, codec_name, &mut stats)
                }
            });
            if stats.calls > 0 {
                m["selector_ns"] = json!(stats.selector_ns);
                m["pco_ns"] = json!(stats.pco_ns);
                m["pco_calls"] = json!(stats.calls);
            }
            if op == "encode-save" {
                std::fs::write(path, &buf).unwrap();
            }
            let decoded = read(Bytes::from(buf));
            assert!(data == decoded, "encode verification failed for {name}");
            m
        }
        "build" => {
            let data = load(ipc);
            let buf = if parquet {
                pq::encode(&data, name)
            } else {
                codec::encode(&data, codec_name)
            };
            let bytes = Bytes::from(buf);
            let got = read(bytes.clone());
            assert_eq!(got.len(), data.len());
            for (x, y) in data.iter().zip(got.iter()) {
                assert_eq!(x.schema(), y.schema());
                assert_eq!(x.num_rows(), y.num_rows());
                for (j, (a, b)) in x.columns().iter().zip(y.columns()).enumerate() {
                    assert!(a == b, "column {j} mismatch");
                }
            }
            std::fs::write(path, &bytes).unwrap();
            return;
        }
        "decode" => {
            let b = Bytes::from(std::fs::read(path).unwrap());
            let (data, m) = measure(|| read(b));
            assert!(data == load(ipc), "decode verification failed for {name}");
            m
        }
        "dep-live" | "dep-ram" => {
            let spec: serde_json::Value = serde_json::from_str(&args[6]).unwrap();
            let q = query::Filter {
                itch: true,
                symbol: spec["symbol"].as_u64().unwrap(),
                start: spec["start"].as_u64().unwrap(),
                end: spec["end"].as_u64().unwrap(),
            };
            let m = dependency::measure(path, &q, op == "dep-live", &args[7]);
            assert_eq!(m["answer"], spec["reference"]);
            m
        }
        "full" | "select" | "select-grouped" | "select-inline" | "legacy" | "all-columns" => {
            trace::LEGACY.set(op == "legacy");
            let footer = args.get(8).map(|s| s.parse::<u64>().unwrap());
            let spec: serde_json::Value = serde_json::from_str(&args[6]).unwrap();
            let q = query::Filter {
                itch: spec["itch"].as_bool().unwrap(),
                symbol: spec["symbol"].as_u64().unwrap(),
                start: spec["start"].as_u64().unwrap(),
                end: spec["end"].as_u64().unwrap(),
            };
            let filter = (op != "full").then_some(&q);
            if op == "select-inline"
                || (matches!(name.as_str(), "fence" | "fence-pco8")
                    && matches!(op, "select" | "select-grouped"))
            {
                let ((s, read, phases), mut m) = measure(|| {
                    if footer.is_some() {
                        trace::start(0);
                    }
                    #[cfg(feature="ingest-trace")] crate::ingest_trace::begin();
                    let file = { #[cfg(feature="ingest-trace")] let _guard_open=crate::ingest_trace::enter(crate::ingest_trace::Stage::Open);
query::Source::open(path, args[7] == "cold") };
                    #[cfg(feature="ingest-trace")] let _guard_metadata=crate::ingest_trace::enter(crate::ingest_trace::Stage::Metadata);

                    trace::phase(trace::Phase::Index);
                    let s = match name.as_str() {
                        "raw-pco0" | "raw-pco4" | "raw-pco8" | "raw-pco12" => {
                            lanes::fence::aggregate::<1, _>(file.clone(), &q)
                        }
                        "compact" => lanes::fence::aggregate::<10, _>(file.clone(), &q),
                        "fence" | "fence-pco8" => lanes::fence::select(file.clone(), &q),
                        "pq-hybrid" => scale::pq_query(file.clone(), &q, group),
                        "pages" => lanes::fence::aggregate::<12, _>(file.clone(), &q),
                        "fast" => lanes::fence::aggregate::<13, _>(file.clone(), &q),
                        "slim" => lanes::fence::aggregate::<14, _>(file.clone(), &q),
                        "combined" => lanes::fence::aggregate::<15, _>(file.clone(), &q),
                        "ungrouped" => lanes::fence::aggregate::<16, _>(file.clone(), &q),
                        "nopredict" => lanes::fence::aggregate::<17, _>(file.clone(), &q),
                        "dense" => lanes::fence::aggregate::<18, _>(file.clone(), &q),
                        "state" => lanes::fence::aggregate::<19, _>(file.clone(), &q),
                        "fullscan" => lanes::fence::aggregate::<20, _>(file.clone(), &q),
                        "shadow" => lanes::fence::aggregate::<22, _>(file.clone(), &q),
                        "clock" => lanes::fence::aggregate::<23, _>(file.clone(), &q),
                        #[cfg(all(feature="checked-pages",not(feature="cold-advice")))]
                        "v1" => container::checked::select(&file, &q).unwrap(),
                        #[cfg(feature="cold-advice")]
                        "v1" | "v1-s5-group" | "v1-s5-edge" => {
                            use container::checked::Schedule;
                            let schedule=match name.as_str(){
                                "v1-s5-group"=>Schedule::S5Group,
                                "v1-s5-edge"=>Schedule::S5Edge,
                                _=>Schedule::Auto,
                            };
                            container::checked::select_file(&file,&q,file.handle(),schedule).unwrap()
                        },
                        #[cfg(feature="cold-advice")]
                        "v1-before" => container::checked::select(&file,&q).unwrap(),
                        "fusion" => lanes::fence::aggregate::<26, _>(file.clone(), &q),
                        "link" => lanes::fence::aggregate::<25, _>(file.clone(), &q),
                        "splitid" => lanes::fence::aggregate::<24, _>(file.clone(), &q),
                        "noprune" => lanes::fence::aggregate::<21, _>(file.clone(), &q),
                        _ => panic!("unknown aggregate control"),
                    };
                    trace::phase(trace::Phase::Drop);
                    let read = file.bytes_read();
                    drop(file);
                    (s, read, trace::finish())
                });
                #[cfg(feature="ingest-trace")] {m["profile"]=crate::ingest_trace::finish();m["reads"]=crate::ingest_trace::requests();}
                if let Some(v) = phases {
                    m["ns"] = v;
                }
                m["answer"] = json!(s.answer.map(|x| x.to_string()));
                assert_eq!(m["answer"], spec["reference"]);
                m["rows_decoded"] = json!(s.candidates);
                m["rows_scanned"] = json!(s.candidates);
                m["bytes_read"] = json!(read);
                m["time_blocks"] = json!(s.blocks);
                m["time_fallbacks"] = json!(s.fallback);
                m["timestamp_bytes"] = json!(s.timestamp_bytes);
                m["timestamp_pages"] = json!(s.timestamp_pages);
                m["timestamp_rows"] = json!(s.timestamp_rows);
                println!("{m}");
                return;
            }
            let (((answer, n, rows, scanned), profile), mut m) = measure(|| {
                if let Some(boundary) = footer {
                    trace::start(boundary)
                }
                let src = query::Source::open(path, args[7] == "cold");
                trace::phase(trace::Phase::Index);
                let mut rows = 0;
                let data = if parquet {
                    let mut projected = pq::read(src.clone(), filter, group);
                    for b in &mut projected {
                        rows += b.num_rows();
                        if let Some(q) = filter.filter(|q| q.itch) {
                            q.trim(b)
                        }
                    }
                    projected
                } else {
                    match name.as_str() {
                        "raw-pco8" | "variant-pco8" if op == "select-grouped" => {
                            cluster::original(src.clone(), &q, &mut rows)
                        }
                        "cluster" => cluster::read_counted(src.clone(), filter, &mut rows),
                        "lanes" | "indexed" | "compact" | "fence" | "lanes-pco8"
                        | "compact-pco8" | "indexed-pco8" | "fence-pco8" => {
                            let (v, n) = lanes::read(src.clone(), filter);
                            rows = n;
                            v
                        }
                        _ => {
                            codec::read_counted(src.clone(), filter, &mut rows, op != "all-columns")
                        }
                    }
                };
                trace::phase(trace::Phase::Filter);
                let result = (
                    q.compute(&data),
                    src.bytes_read(),
                    rows,
                    data.iter().map(|b| b.num_rows()).sum::<usize>(),
                );
                trace::phase(trace::Phase::Drop);
                drop(data);
                drop(src);
                (result, trace::finish())
            });
            if let Some(v) = profile {
                m["ns"] = v;
            }
            assert_eq!(json!(answer.map(|v| v.to_string())), spec["reference"]);
            m["bytes_read"] = json!(n);
            m["rows_decoded"] = json!(rows);
            m["rows_scanned"] = json!(scanned);
            m
        }
        _ => panic!("bad operation"),
    };
    println!("{m}")
}
