// Optional disjoint wall-clock phases for the single-threaded query worker.
// Phase boundaries are collected only on the dedicated diagnostic pass.
use std::{
    cell::{Cell, RefCell},
    time::Instant,
};
#[derive(Clone, Copy)]
pub enum Phase {
    Open,
    Index,
    Read,
    Allocate,
    Pcodec,
    Restore,
    Materialize,
    Filter,
    Drop,
}
use Phase::*;
struct Trace {
    start: Instant,
    phase: Phase,
    totals: [u64; 9],
    footer: u64,
}
thread_local! {
    static TRACE:RefCell<Option<Trace>>=const {RefCell::new(None)};
    pub static LEGACY:Cell<bool>=const {Cell::new(false)};
}
pub fn start(footer: u64) {
    TRACE.with_borrow_mut(|p| {
        *p = Some(Trace {
            start: Instant::now(),
            phase: Open,
            totals: [0; 9],
            footer,
        })
    })
}
fn switch(t: &mut Trace, next: Phase) {
    let now = Instant::now();
    t.totals[t.phase as usize] += now.duration_since(t.start).as_nanos() as u64;
    t.phase = next;
    t.start = now;
}
pub fn phase(next: Phase) {
    TRACE.with_borrow_mut(|p| {
        if let Some(t) = p {
            switch(t, next)
        }
    })
}
pub fn payload(offset: u64) -> bool {
    TRACE.with_borrow_mut(|p| {
        if let Some(t) = p {
            if offset < t.footer && !(t.footer == u64::MAX && matches!(t.phase, Index)) {
                switch(t, Read);
                return true;
            }
        }
        false
    })
}
pub fn finish() -> Option<serde_json::Value> {
    TRACE.with_borrow_mut(|p| {
        p.take().map(|mut t| {
            switch(&mut t, Drop);
            let names = [
                "open",
                "index",
                "read",
                "allocate",
                "pcodec",
                "restore",
                "materialize",
                "filter",
                "drop",
            ];
            serde_json::Value::Object(
                names
                    .into_iter()
                    .zip(t.totals)
                    .map(|(k, v)| (k.into(), v.into()))
                    .collect(),
            )
        })
    })
}
