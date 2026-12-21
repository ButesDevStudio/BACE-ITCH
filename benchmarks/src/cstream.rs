// Optional cdylib root. The bace-bench executable does not load this library.
// Trusted local BCOL0001 stages 11, 15 and 26 only.
#![cfg(feature = "cstream")]
#![allow(dead_code)]
use arrow::{
    array::*,
    datatypes::Schema,
    error::ArrowError,
    ffi_stream::FFI_ArrowArrayStream,
    record_batch::{RecordBatch, RecordBatchReader},
};
use bytes::Bytes;
use parquet::{
    errors::Result as PResult,
    file::reader::{ChunkReader, Length},
};
use std::{
    cell::Cell,
    ffi::{c_char, CStr},
    fs::File,
    io::{self, Cursor, Read, Write},
    os::unix::fs::FileExt,
    panic::{catch_unwind, AssertUnwindSafe},
    sync::Arc,
};
mod bookcode;
#[cfg(feature = "ingest-trace")]
mod ingest_trace;
mod input;
mod lanes;
mod query;
mod trace;

fn bad(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}
fn word(raw: &[u8]) -> usize {
    u32::from_le_bytes(raw[..4].try_into().unwrap()) as usize
}

// Virtual one-group file. Directory reads use a sequential file cursor while
// payload reads use pread, which leaves the directory cursor undisturbed.
struct Group<'a> {
    file: &'a File,
    head: Bytes,
    start: u64,
    size: u64,
}
impl Length for Group<'_> {
    fn len(&self) -> u64 {
        self.head.len() as u64 + self.size
    }
}
impl ChunkReader for Group<'_> {
    type T = Cursor<Bytes>;
    fn get_read(&self, offset: u64) -> PResult<Self::T> {
        if offset != 0 {
            return Err(bad("expected directory read").into());
        }
        Ok(Cursor::new(self.head.clone()))
    }
    fn get_bytes(&self, offset: u64, len: usize) -> PResult<Bytes> {
        if offset < self.head.len() as u64
            || offset > self.len()
            || len as u64 > self.len() - offset
        {
            return Err(bad("invalid group range").into());
        }
        let mut data = vec![0; len];
        self.file
            .read_exact_at(&mut data, self.start + (offset - self.head.len() as u64))?;
        Ok(data.into())
    }
}

struct Reader {
    file: io::BufReader<File>,
    prefix: Vec<u8>,
    remaining: usize,
    pos: u64,
    len: u64,
    filter: query::Filter,
    columns: Vec<usize>,
    schema: Arc<Schema>,
    done: bool,
}
impl Reader {
    fn open(path: &str, symbol: u64, start: u64, end: u64, names: &str) -> io::Result<Self> {
        if start >= end {
            return Err(bad("empty time window"));
        }
        let mut file = io::BufReader::new(File::open(path)?);
        let len = file.get_ref().metadata()?.len();
        let mut h = [0; 18];
        file.read_exact(&mut h)?;
        if &h[..8] != b"BCOL0001" || !matches!(h[8], 11 | 15 | 26) || h[9] != 8 {
            return Err(bad("expected stage 11/15/26 BCOL file"));
        }
        let meta = word(&h[10..]);
        let remaining = word(&h[14..]);
        let stride = lanes::pages::stride(h[8]);
        let pos = 18 + meta as u64 + stride as u64 * remaining as u64;
        if pos > len || meta > 16 * 1024 * 1024 {
            return Err(bad("bad BCOL header"));
        }
        h[14..].copy_from_slice(&1u32.to_le_bytes());
        let mut prefix = h.to_vec();
        prefix.resize(18 + meta + stride, 0);
        file.read_exact(&mut prefix[18..18 + meta])?;
        let schema = input::schema(
            serde_json::from_slice(&prefix[18..18 + meta]).map_err(io::Error::other)?,
        );
        if schema.fields().len() != 21 {
            return Err(bad("expected ITCH schema"));
        }
        let filter = query::Filter {
            itch: true,
            symbol,
            start,
            end,
        };
        let mut columns = Vec::new();
        for name in names.split(',') {
            let j = schema.index_of(name).map_err(io::Error::other)?;
            if j >= filter.projection() || columns.contains(&j) {
                return Err(bad("invalid projection"));
            }
            columns.push(j)
        }
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|&j| schema.field(j).clone())
                .collect::<Vec<_>>(),
        ));
        Ok(Self {
            file,
            prefix,
            remaining,
            pos,
            len,
            filter,
            columns,
            schema,
            done: false,
        })
    }

    fn advance(&mut self) -> io::Result<Option<RecordBatch>> {
        while self.remaining > 0 {
            self.remaining -= 1;
            let stage = self.prefix[8];
            let split = self.prefix.len() - lanes::pages::stride(stage);
            let e = &mut self.prefix[split..];
            self.file.read_exact(e)?;
            let size = if stage == 11 {
                e[36..].chunks_exact(4).map(|x| word(x) as u64).sum::<u64>()
            } else {
                word(&e[44..]) as u64
            };
            let start = self.pos;
            if size > self.len - start || !(1..=65536).contains(&word(e)) {
                return Err(bad("bad group length"));
            }
            self.pos += size;
            let val = |i: usize| u64::from_le_bytes(e[i..i + 8].try_into().unwrap());
            let q = &self.filter;
            if !q.overlap(val(4), val(12), val(20), val(28)) {
                continue;
            }
            let group = Group {
                file: self.file.get_ref(),
                head: Bytes::copy_from_slice(&self.prefix),
                start,
                size,
            };
            if stage != 11 {
                if let Some(batch) = lanes::pages::project(
                    &group,
                    group.head.len() as u64,
                    &group.head[split..],
                    q,
                    &self.columns,
                    self.schema.clone(),
                ) {
                    return Ok(Some(batch));
                }
                continue;
            }
            let (mut batches, _) = lanes::read(group, Some(q));
            let Some(b) = batches.pop() else { continue };
            let mask = BooleanArray::from(
                (0..b.num_rows())
                    .map(|i| {
                        let t = input::value(&b, 0, i);
                        t >= q.start
                            && t < q.end
                            && input::value(&b, 1, i) == q.symbol
                            && matches!(input::value(&b, 4, i) as u8, b'A' | b'F')
                    })
                    .collect::<Vec<bool>>(),
            );
            if mask.true_count() == 0 {
                continue;
            }
            let cols = self.columns.iter().map(|&j| b.column(j).clone()).collect();
            let selected =
                RecordBatch::try_new(self.schema.clone(), cols).map_err(io::Error::other)?;
            if mask.true_count() == b.num_rows() {
                return Ok(Some(selected));
            }
            return arrow::compute::filter_record_batch(&selected, &mask)
                .map(Some)
                .map_err(io::Error::other);
        }
        if self.pos != self.len {
            return Err(bad("trailing bytes"));
        }
        Ok(None)
    }
}

thread_local! {
    // Optional diagnostic for an immediate same-thread comparison after next().
    // Addresses are never dereferenced here or retained as ownership handles.
    static LAST: Cell<[usize;5]> = const {Cell::new([0;5])};
}
impl Iterator for Reader {
    type Item = Result<RecordBatch, ArrowError>;
    fn next(&mut self) -> Option<Self::Item> {
        LAST.set([0; 5]);
        if self.done {
            return None;
        }
        // Do not let errors in trusted experimental decoders unwind across C.
        let result = catch_unwind(AssertUnwindSafe(|| self.advance()))
            .unwrap_or_else(|_| Err(bad("invalid BCOL group")));
        match result {
            Ok(Some(batch)) => {
                let mut pointers = [0; 5];
                for (i, col) in batch.columns().iter().enumerate() {
                    pointers[i] = col.to_data().buffers()[0].as_ptr() as usize
                }
                LAST.set(pointers);
                Some(Ok(batch))
            }
            Ok(None) => {
                self.done = true;
                None
            }
            Err(e) => {
                self.done = true;
                Some(Err(ArrowError::ExternalError(Box::new(e))))
            }
        }
    }
}
impl RecordBatchReader for Reader {
    fn schema(&self) -> Arc<Schema> {
        self.schema.clone()
    }
}

/// # Safety
/// path and fields must point to valid NUL-terminated UTF-8 for the duration of
/// this call. out must be aligned, writable, unowned ArrowArrayStream storage.
/// On success the caller must transfer or release the output exactly once.
#[no_mangle]
pub unsafe extern "C" fn bace_arrow_open(
    path: *const c_char,
    symbol: u64,
    start: u64,
    end: u64,
    fields: *const c_char,
    out: *mut FFI_ArrowArrayStream,
) -> i32 {
    if path.is_null() || fields.is_null() || out.is_null() {
        return 1;
    }
    match catch_unwind(|| {
        let path = unsafe { CStr::from_ptr(path) }
            .to_str()
            .map_err(io::Error::other)?;
        let fields = unsafe { CStr::from_ptr(fields) }
            .to_str()
            .map_err(io::Error::other)?;
        let reader = Reader::open(path, symbol, start, end, fields)?;
        Ok::<_, io::Error>(FFI_ArrowArrayStream::new(Box::new(reader)))
    }) {
        Ok(Ok(stream)) => {
            unsafe { out.write(stream) };
            0
        }
        Ok(Err(e)) => {
            eprintln!("BACE stream open failed. {e}");
            2
        }
        Err(_) => 3,
    }
}

/// # Safety
/// out must point to initialized ArrowArrayStream storage from bace_arrow_open.
/// After successful PyArrow import release is null, so dropping is a no-op.
#[no_mangle]
pub unsafe extern "C" fn bace_arrow_drop(out: *mut FFI_ArrowArrayStream) {
    if !out.is_null() {
        unsafe { drop(FFI_ArrowArrayStream::from_raw(out)) }
    }
}

#[no_mangle]
pub extern "C" fn bace_last_buffer(index: usize) -> usize {
    LAST.get().get(index).copied().unwrap_or(0)
}
