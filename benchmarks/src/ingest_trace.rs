// Opt-in single-thread diagnostic. Attribute nested scopes exclusively.
// No instrumentation in timing binaries. Darwin's monotonic clock and
// const-initialized thread-local cells are allocation-free on this path.
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    time::Instant,
};
const N: usize = 21;
const LABELS: [&str; N] = [
    "overhead",
    "read",
    "framing",
    "parse",
    "arrow",
    "wire_recheck",
    "layout",
    "pcodec",
    "crc32c",
    "write",
    "sync",
    "allocator",
    "timestamp_decode",
    "scatter_price",
    "kind_locate",
    "order_id",
    "metadata",
    "other_columns",
    "filter",
    "open",
    "copies",
];
#[derive(Clone, Copy)]
pub enum Stage {
    Read = 1,
    Frame,
    Parse,
    Arrow,
    Wire,
    Layout,
    Pco,
    Crc,
    Write,
    Sync,
    Time = 12,
    Scatter,
    Kind,
    Id,
    Metadata,
    Other,
    Filter,
    Open,
    Copy,
}
struct Counter {
    active: Cell<bool>,
    now: Cell<Option<Instant>>,
    slot: Cell<usize>,
    ns: [Cell<u64>; N],
    ops: Cell<u64>,
    requested: Cell<u64>,
    allocator_by_parent: [Cell<u64>; N],
    pco_by_parent: [Cell<u64>; N],
    pco_parent: Cell<usize>,
}
thread_local!(static CLOCK:Counter=const{Counter{active:Cell::new(false),now:Cell::new(None),
 slot:Cell::new(0),ns:[const{Cell::new(0)};N],ops:Cell::new(0),requested:Cell::new(0),
 allocator_by_parent:[const{Cell::new(0)};N],
 pco_by_parent:[const{Cell::new(0)};N],pco_parent:Cell::new(0)}});
fn switch(c: &Counter, next: usize) -> usize {
    let when = Instant::now();
    let prev = c.slot.replace(next);
    if let Some(t) = c.now.replace(Some(when)) {
        let delta = when.duration_since(t).as_nanos() as u64;
        c.ns[prev].set(c.ns[prev].get() + delta);
        // Allocation scopes pause the active codec. Resume under the
        // original stage without double-charging allocator time.
        if prev == Stage::Pco as usize {
            let a = &c.pco_by_parent[c.pco_parent.get()];
            a.set(a.get() + delta);
        } else if next == Stage::Pco as usize && prev != 11 {
            c.pco_parent.set(prev);
        }
        if prev == 11 {
            let a = &c.allocator_by_parent[next];
            a.set(a.get() + delta);
        }
    }
    prev
}
pub fn begin() {
    CLOCK.with(|c| {
        c.now.set(Some(Instant::now()));
        c.active.set(true)
    })
}
pub fn finish() -> serde_json::Value {
    CLOCK.with(|c|{
        c.active.set(false);switch(c,0);
        let mut children=serde_json::json!({});let mut phases=serde_json::json!({});let mut parents=serde_json::json!({});
        for (i,k) in LABELS.iter().enumerate(){
            children[k]=c.pco_by_parent[i].get().into();
            phases[k]=c.ns[i].get().into();
            parents[k]=c.allocator_by_parent[i].get().into();
        }
        serde_json::json!({"ns":phases,"pco_ns_by_parent":children,"alloc_ns_by_parent":parents,"allocator_ops":c.ops.get(),"requested_bytes_incl_realloc":c.requested.get()})
    })
}
pub struct Scope(Option<usize>);
pub fn enter(s: Stage) -> Scope {
    Scope(CLOCK.with(|c| c.active.get().then(|| switch(c, s as usize))))
}
impl Drop for Scope {
    fn drop(&mut self) {
        if let Some(prev) = self.0 {
            CLOCK.with(|c| {
                switch(c, prev);
            })
        }
    }
}
fn alloc_scope(bytes: usize) -> Scope {
    Scope(
        CLOCK
            .try_with(|c| {
                c.active.get().then(|| {
                    c.ops.set(c.ops.get() + 1);
                    c.requested.set(c.requested.get() + bytes as u64);
                    switch(c, 11)
                })
            })
            .unwrap_or(None),
    )
}
struct Timed;
#[global_allocator]
static ALLOC: Timed = Timed;
// SAFETY: Forward each allocation, release and resize unchanged to System.
// No pointer or layout is modified. Only counts/times are retained.
unsafe impl GlobalAlloc for Timed {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let _s = alloc_scope(l.size());
        unsafe { System.alloc(l) }
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        let _s = alloc_scope(l.size());
        unsafe { System.alloc_zeroed(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        let _s = alloc_scope(0);
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        let _s = alloc_scope(n);
        unsafe { System.realloc(p, l, n) }
    }
}
pub struct Reads(pub std::fs::File);
impl std::io::Read for Reads {
    fn read(&mut self, b: &mut [u8]) -> std::io::Result<usize> {
        let _s = enter(Stage::Read);
        self.0.read(b)
    }
}
impl std::io::Seek for Reads {
    fn seek(&mut self, p: std::io::SeekFrom) -> std::io::Result<u64> {
        self.0.seek(p)
    }
}

// Freeze query counters before the parent RSS sampler resumes. Serialization
// runs after the end gate so neither the sampler nor JSON changes the phases.
pub fn pause() {
    CLOCK.with(|c| {
        if c.active.replace(false) {
            switch(c, 0);
            c.now.set(None);
        }
    })
}
thread_local! {
    static REQUESTS: std::cell::RefCell<Vec<(u64,usize,u64)>>=const {std::cell::RefCell::new(Vec::new())};
}
pub fn read_event(offset: u64, len: usize, ns: u64) {
    REQUESTS.with_borrow_mut(|log| log.push((offset, len, ns)));
}
pub fn requests() -> serde_json::Value {
    REQUESTS.with_borrow(|log| serde_json::json!(&*log))
}
