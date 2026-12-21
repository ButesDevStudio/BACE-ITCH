// Trusted local stage-11 ITCH inputs only. Never put logs on IPC stdout.
use super::*;
use arrow::datatypes::Schema;
use arrow_ipc::writer::StreamWriter;
use parquet::{
    errors::Result as ParquetResult,
    file::reader::{ChunkReader, Length},
};
use std::io::{self, Cursor, Read, Write};

fn bad(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}
fn word(x: &[u8]) -> usize {
    u32::from_le_bytes(x[..4].try_into().unwrap()) as usize
}

// Present a virtual one-group BCOL file to the existing selective decoder.
// Only timestamps, the bucket directory and the selected ticker lane are fetched.
struct Group<'a, R> {
    file: &'a R,
    head: Bytes,
    start: u64,
    bytes: u64,
}
impl<R> Length for Group<'_, R> {
    fn len(&self) -> u64 {
        self.head.len() as u64 + self.bytes
    }
}
impl<R: ChunkReader> ChunkReader for Group<'_, R> {
    type T = Cursor<Bytes>;
    fn get_read(&self, start: u64) -> ParquetResult<Self::T> {
        assert_eq!(start, 0);
        Ok(Cursor::new(self.head.clone()))
    }
    fn get_bytes(&self, start: u64, len: usize) -> ParquetResult<Bytes> {
        assert!(
            start >= self.head.len() as u64
                && start <= self.len()
                && len as u64 <= self.len() - start
        );
        self.file
            .get_bytes(self.start + (start - self.head.len() as u64), len)
    }
}

fn projected<R: ChunkReader>(
    file: &R,
    q: &query::Filter,
    mut emit: impl FnMut(RecordBatch) -> io::Result<()>,
) -> io::Result<()> {
    let mut r = file.get_read(0).map_err(io::Error::other)?;
    let mut header = [0; 18];
    r.read_exact(&mut header)?;
    if &header[..10] != b"BCOL0001\x0b\x08" {
        return Err(bad("expected a stage 11 BCOL file"));
    }
    let meta = word(&header[10..]);
    let count = word(&header[14..]);
    let mut offset = 18 + meta as u64 + count as u64 * 120;
    if offset > file.len() || meta > 16 * 1024 * 1024 {
        return Err(bad("invalid BCOL directory"));
    }
    header[14..].copy_from_slice(&1u32.to_le_bytes());
    let mut prefix = header.to_vec();
    prefix.resize(18 + meta + 120, 0);
    r.read_exact(&mut prefix[18..18 + meta])?;
    let mut dir = io::BufReader::new(r);
    for _ in 0..count {
        let entry = &mut prefix[18 + meta..];
        dir.read_exact(entry)?;
        let val = |i: usize| u64::from_le_bytes(entry[i..i + 8].try_into().unwrap());
        let size = entry[36..]
            .chunks_exact(4)
            .map(|s| word(s) as u64)
            .sum::<u64>();
        if !(1..=65536).contains(&word(entry)) || size > file.len() - offset {
            return Err(bad("invalid block"));
        }
        if q.overlap(val(4), val(12), val(20), val(28)) {
            let group = Group {
                file,
                head: Bytes::copy_from_slice(&prefix),
                start: offset,
                bytes: size,
            };
            for b in lanes::read(group, Some(q)).0 {
                emit(b)?
            }
        }
        offset += size;
    }
    if offset != file.len() {
        return Err(bad("trailing bytes"));
    }
    Ok(())
}

fn stream<W: Write>(
    out: W,
    q: &query::Filter,
    fields: &str,
    source: impl FnOnce(&mut dyn FnMut(RecordBatch) -> io::Result<()>) -> io::Result<()>,
) -> io::Result<()> {
    let schema = input::schema([("format".to_owned(), "itch".to_owned())].into());
    let mut indices = Vec::new();
    for name in fields.split(',') {
        let j = schema.index_of(name).map_err(io::Error::other)?;
        if j >= q.projection() || indices.contains(&j) {
            return Err(bad("invalid or duplicate projection"));
        }
        indices.push(j)
    }
    let view = Arc::new(Schema::new(
        indices
            .iter()
            .map(|&j| schema.field(j).clone())
            .collect::<Vec<_>>(),
    ));
    let mut writer = StreamWriter::try_new(out, &view).map_err(io::Error::other)?;
    source(&mut |b| {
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
            return Ok(());
        }
        let cols = indices.iter().map(|&j| b.column(j).clone()).collect();
        let projected = RecordBatch::try_new(view.clone(), cols).map_err(io::Error::other)?;
        let selected =
            arrow::compute::filter_record_batch(&projected, &mask).map_err(io::Error::other)?;
        writer.write(&selected).map_err(io::Error::other)
    })?;
    writer.finish().map_err(io::Error::other)
}

fn command(args: &[String]) -> io::Result<()> {
    if !(6..=7).contains(&args.len()) {
        return Err(bad("arrow INPUT SYMBOL START_NS END_NS [columns]"));
    }
    let symbol = args[3].as_bytes();
    if symbol.is_empty()
        || symbol.len() > 8
        || !symbol.iter().all(|x| x.is_ascii_graphic() || *x == b' ')
    {
        return Err(bad("expected 1–8 printable ASCII symbol bytes"));
    }
    let mut ticker = [b' '; 8];
    ticker[..symbol.len()].copy_from_slice(symbol);
    let q = query::Filter {
        itch: true,
        symbol: u64::from_be_bytes(ticker),
        start: args[4].parse().map_err(io::Error::other)?,
        end: args[5].parse().map_err(io::Error::other)?,
    };
    if q.start >= q.end {
        return Err(bad("expected start < end"));
    }
    let fields = args
        .get(6)
        .map(String::as_str)
        .unwrap_or("ns_since_midnight,symbol,add_shares,add_price_1e4,kind");
    let file = File::open(&args[2])?;
    let mut magic = [0; 8];
    (&file).read_exact(&mut magic)?;
    let out = io::stdout().lock();
    match &magic {
        b"BCOL0001" => stream(out, &q, fields, |emit| {
            projected(&query::Source::open(&args[2], false), &q, emit)
        }),
        b"BACEITCH" => stream(out, &q, fields, |emit| {
            container::projected(&args[2], &q, emit)
        }),
        _ => Err(bad("unrecognized archive")),
    }
}

pub fn run(args: &[String]) {
    if let Err(e) = command(args) {
        eprintln!("Arrow export failed. {e}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_ipc::reader::StreamReader;
    #[test]
    fn selective_ipc() {
        let mut wire = vec![];
        for i in 0..24u64 {
            wire.extend([0, 36, b'A', 0, 1, 0, 0]);
            wire.extend(&i.to_be_bytes()[2..]);
            wire.extend(i.to_be_bytes());
            wire.push(b'B');
            wire.extend(100u32.to_be_bytes());
            wire.extend(if i % 2 == 0 { b"IBM     " } else { b"XYZ     " });
            wire.extend((1000 + i as u32).to_be_bytes());
        }
        let data = input::batches(&wire, "itch", 8);
        let bytes = Bytes::from(codec::encode(&data, "fence-pco8"));
        let q = query::Filter {
            itch: true,
            symbol: u64::from_be_bytes(*b"IBM     "),
            start: 6,
            end: 14,
        };
        let mut output = Vec::new();
        stream(&mut output, &q, "add_price_1e4,ns_since_midnight", |emit| {
            projected(&bytes, &q, emit)
        })
        .unwrap();
        let batches = StreamReader::try_new(Cursor::new(output), None)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(batches.len(), 2);
        let mut rows = Vec::new();
        for b in batches {
            assert_eq!(b.num_columns(), 2);
            for i in 0..b.num_rows() {
                rows.push((input::value(&b, 0, i), input::value(&b, 1, i)))
            }
        }
        assert_eq!(rows, vec![(1006, 6), (1008, 8), (1010, 10), (1012, 12)]);
    }
}
