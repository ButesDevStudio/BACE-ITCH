use super::*;
use input::value;
use parquet::errors::Result as PResult;
use parquet::file::reader::{ChunkReader, Length};
use std::{
    io::{self, Read},
    os::{fd::AsRawFd, unix::fs::FileExt},
    sync::atomic::{AtomicU64, Ordering::Relaxed},
};

pub struct Filter {
    pub itch: bool,
    pub symbol: u64,
    pub start: u64,
    pub end: u64,
}
impl Filter {
    // Reverse scan handles out-of-order timestamps and duplicate boundaries.
    // Keep the leading history because the price and symbol carry state.
    pub fn prefix(&self, col: &ArrayRef) -> usize {
        let t = col.as_any().downcast_ref::<UInt64Array>().unwrap();
        t.values()
            .iter()
            .rposition(|&v| v >= self.start && v < self.end)
            .map_or(0, |i| i + 1)
    }
    pub fn trim(&self, b: &mut RecordBatch) {
        let n = self.prefix(b.column(0));
        if n < b.num_rows() {
            *b = b.slice(0, n)
        }
    }
    pub fn projection(&self) -> usize {
        if self.itch {
            5
        } else {
            4
        }
    }
    pub fn overlap(&self, a: u64, b: u64, c: u64, d: u64) -> bool {
        a < self.end
            && b >= self.start
            && ((self.itch && self.symbol == u64::MAX) || (c <= self.symbol && self.symbol <= d))
    }
    fn eligible(itch: bool, b: &RecordBatch, i: usize) -> bool {
        if itch {
            matches!(value(b, 4, i) as u8, b'A' | b'F')
        } else {
            value(b, 2, i) != u64::MAX && value(b, 3, i) != u64::MAX
        }
    }
    pub fn select(data: &[RecordBatch], itch: bool) -> Self {
        let b = &data[data.len() / 2];
        let (b, i) = std::iter::once(b)
            .chain(data.iter())
            .find_map(|b| {
                (0..b.num_rows())
                    .find(|&i| Self::eligible(itch, b, i))
                    .map(|i| (b, i))
            })
            .expect("no eligible rows");
        let start = value(b, 0, i);
        let symbol = value(b, 1, i);
        let duration = if itch { 1_000_000_000 } else { 60_000_000 };
        Self {
            itch,
            symbol,
            start,
            end: start.checked_add(duration).unwrap(),
        }
    }
    // Exact rational result avoids floating point differences and rounding.
    pub fn compute(&self, data: &[RecordBatch]) -> [u128; 3] {
        let (mut num, mut den, mut count) = (0u128, 0u128, 0u128);
        for b in data {
            for i in 0..b.num_rows() {
                let t = value(b, 0, i);
                if t < self.start
                    || t >= self.end
                    || (!(self.itch && self.symbol == u64::MAX) && value(b, 1, i) != self.symbol)
                    || !Self::eligible(self.itch, b, i)
                {
                    continue;
                }
                let a = value(b, 2, i) as u128;
                let p = value(b, 3, i) as u128;
                if self.itch {
                    num += a * p;
                    den += a * 10000
                } else {
                    num += a + p;
                    den += 200000000
                }
                count += 1;
            }
        }
        [num, den, count]
    }
}
#[derive(Clone)]
pub struct Source {
    file: Arc<File>,
    size: u64,
    bytes: Arc<AtomicU64>,
    offset: u64,
}
impl Source {
    pub fn open(path: &str, cold: bool) -> Self {
        let f = File::open(path).unwrap();
        if cold {
            #[cfg(target_os = "macos")]
            assert_eq!(unsafe { libc::fcntl(f.as_raw_fd(), libc::F_NOCACHE, 1) }, 0);
            #[cfg(target_os = "linux")]
            assert_eq!(
                unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) },
                0
            );
            #[cfg(not(any(target_os = "macos", target_os = "linux")))]
            panic!("no cache hint support");
        }
        Self::from_file(f).unwrap()
    }
    pub(crate) fn from_file(f: File) -> io::Result<Self> {
        Ok(Self {
            size: f.metadata()?.len(),
            file: Arc::new(f),
            bytes: Arc::new(AtomicU64::new(0)),
            offset: 0,
        })
    }
    #[cfg(feature="cold-advice")]
    pub fn handle(&self) -> &File { &self.file }
    pub fn bytes_read(&self) -> u64 {
        self.bytes.load(Relaxed)
    }
}
impl Length for Source {
    fn len(&self) -> u64 {
        self.size
    }
}
impl Read for Source {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        let payload = trace::payload(self.offset);
        #[cfg(feature="ingest-trace")] let clock=std::time::Instant::now();
        let n = { #[cfg(feature="ingest-trace")] let _guard_read=crate::ingest_trace::enter(crate::ingest_trace::Stage::Read);
 self.file.read_at(b, self.offset)? };
        #[cfg(feature="ingest-trace")] crate::ingest_trace::read_event(self.offset,n,clock.elapsed().as_nanos() as u64);
        self.bytes.fetch_add(n as u64, Relaxed);
        self.offset += n as u64;
        if payload {
            trace::phase(trace::Phase::Materialize)
        }
        Ok(n)
    }
}
impl ChunkReader for Source {
    type T = Self;
    fn get_read(&self, start: u64) -> PResult<Self> {
        Ok(Self {
            offset: start,
            ..self.clone()
        })
    }
    fn get_bytes(&self, start: u64, len: usize) -> PResult<Bytes> {
        let payload = trace::payload(start);
        let mut b = vec![0; len];
        #[cfg(feature="ingest-trace")]
        self.get_read(start)?.read_exact(&mut b)?;
        #[cfg(not(feature="ingest-trace"))]
        {
            self.file.read_exact_at(&mut b, start)?;
            self.bytes.fetch_add(len as u64, Relaxed);
        }
        if payload { trace::phase(trace::Phase::Materialize); }
        Ok(b.into())
    }
}

#[test]
fn exact_inclusive_start_exclusive_end() {
    let q = Filter {
        itch: true,
        symbol: 0,
        start: 10,
        end: 20,
    };
    for (ticks, n) in [
        (vec![9, 10, 20, 20], 2),
        (vec![20, 9], 0),
        (vec![21, 11, 23, 10], 4),
        (vec![], 0),
    ] {
        let arr: ArrayRef = Arc::new(UInt64Array::from(ticks));
        assert_eq!(q.prefix(&arr), n);
    }
}
