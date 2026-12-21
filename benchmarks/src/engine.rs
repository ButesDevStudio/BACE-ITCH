// Shared crate-root modules and measurement primitives for both entry points.
use arrow::{array::*, record_batch::RecordBatch};
use bytes::Bytes;
use serde_json::json;
use std::{fs::File, io::Write, sync::Arc, time::Instant};
mod bookcode;
mod bridge;
mod cluster;
mod codec;
mod container;
mod dependency;
#[cfg(feature = "ingest-trace")]
mod ingest_trace;
mod input;
#[cfg(feature = "checked-pages")]
mod orders;
#[cfg(feature = "checked-pages")]
mod order_parquet;
mod lanes;
#[path = "parquet.rs"]
mod pq;
mod query;
mod raw_reference;
mod scale;
#[cfg(test)]
mod skip_tests;
mod trace;
mod tuned;

fn load(path: &str) -> Vec<RecordBatch> {
    arrow_ipc::reader::FileReader::try_new(File::open(path).unwrap(), None)
        .unwrap()
        .map(|x| x.unwrap())
        .collect()
}
fn cpu() -> (f64, f64, u64) {
    let mut r = std::mem::MaybeUninit::uninit();
    assert_eq!(
        unsafe { libc::getrusage(libc::RUSAGE_SELF, r.as_mut_ptr()) },
        0
    );
    let r = unsafe { r.assume_init() };
    let seconds = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 * 1e-6;
    (
        seconds(r.ru_utime),
        seconds(r.ru_stime),
        r.ru_maxrss as u64 * if cfg!(target_os = "macos") { 1 } else { 1024 },
    )
}
fn gate(text: &str) {
    println!("{text}");
    std::io::stdout().flush().unwrap();
    let mut s = String::new();
    assert_ne!(std::io::stdin().read_line(&mut s).unwrap(), 0)
}
fn measure<T>(op: impl FnOnce() -> T) -> (T, serde_json::Value) {
    gate("ready");
    let (u, s, h) = cpu();
    let t = Instant::now();
    let result = std::hint::black_box(op());
    let dt = t.elapsed().as_secs_f64();
    let (u2, s2, h2) = cpu();
    #[cfg(feature="ingest-trace")] crate::ingest_trace::pause();
    gate("done");
    (
        result,
        json!({"wall_s":dt,"user_s":u2-u,"sys_s":s2-s,"hwm_before":h,"hwm_after":h2}),
    )
}
