// Experimental stage 7 is restricted to fixed variant ITCH. Directory entries
// retain logical order. The payload moves side immediately after locate.
use super::*;
use parquet::{
    errors::Result as PResult,
    file::reader::{ChunkReader, Length},
};
use std::{
    io::{Cursor, Read},
    sync::Mutex,
};

const STRIDE: usize = 36 + 4 * 21;
fn word(s: &[u8]) -> usize {
    u32::from_le_bytes(s.try_into().unwrap()) as usize
}
fn bounds(header: &[u8]) -> (usize, usize) {
    assert_eq!(&header[..8], b"BCOL0001");
    assert_eq!(header[9], 8);
    let dir = 18 + word(&header[10..14]);
    (dir, dir + STRIDE * word(&header[14..18]))
}
struct Block {
    start: usize,
    locate_end: usize,
    side: usize,
    side_end: usize,
    end: usize,
}
impl Block {
    fn parse(start: usize, e: &[u8]) -> Self {
        let sum = |a, b| {
            e[36 + 4 * a..36 + 4 * b]
                .chunks_exact(4)
                .map(word)
                .sum::<usize>()
        };
        let locate_end = start + sum(0usize, 6usize);
        let side = locate_end + sum(6, 15);
        let side_end = side + sum(15, 16);
        let end = side_end + sum(16, 21);
        Self {
            start,
            locate_end,
            side,
            side_end,
            end,
        }
    }
    fn side_len(&self) -> usize {
        self.side_end - self.side
    }
    fn prefix_len(&self) -> usize {
        self.locate_end - self.start + self.side_len()
    }
}
pub fn encode(data: &[RecordBatch]) -> Vec<u8> {
    assert_eq!(data[0].num_columns(), 21);
    let mut out = codec::encode(data, "variant-pco8");
    assert_eq!(out[8], 6);
    let (dir, mut pos) = bounds(&out);
    out[8] = 7;
    let (header, payload) = out.split_at_mut(pos);
    let base = pos;
    for e in header[dir..].chunks_exact(STRIDE) {
        let b = Block::parse(pos, e);
        payload[b.locate_end - base..b.side_end - base].rotate_right(b.side_len());
        pos = b.end;
    }
    assert_eq!(pos, out.len());
    out
}

// The shared decoder calls get_read(0) for metadata, then get_bytes once per
// required stream in increasing logical order. Retain just one block's prefix.
struct Cluster<R> {
    src: R,
    index: Bytes,
    blocks: Vec<Block>,
    prefix: Mutex<Option<(usize, Bytes)>>,
}
impl<R: ChunkReader> Length for Cluster<R> {
    fn len(&self) -> u64 {
        self.src.len()
    }
}
impl<R: ChunkReader> ChunkReader for Cluster<R> {
    type T = Cursor<Bytes>;
    fn get_read(&self, start: u64) -> PResult<Self::T> {
        assert_eq!(start, 0);
        Ok(Cursor::new(self.index.clone()))
    }
    fn get_bytes(&self, start: u64, len: usize) -> PResult<Bytes> {
        let at = usize::try_from(start).unwrap();
        let i = self.blocks.partition_point(|b| b.end <= at);
        let b = &self.blocks[i];
        assert!(at >= b.start && at + len <= b.end);
        if at < b.locate_end || at == b.side {
            let relative = if at == b.side {
                assert_eq!(len, b.side_len());
                b.locate_end - b.start
            } else {
                assert!(at + len <= b.locate_end);
                at - b.start
            };
            let mut cached = self.prefix.lock().unwrap();
            if cached.as_ref().map(|(j, _)| *j) != Some(i) {
                *cached = Some((i, self.src.get_bytes(b.start as u64, b.prefix_len())?));
            }
            let result = cached.as_ref().unwrap().1.slice(relative..relative + len);
            if at == b.side {
                *cached = None;
            }
            return Ok(result);
        }
        let physical = if at < b.side {
            assert!(at + len <= b.side);
            at + b.side_len()
        } else {
            assert!(at >= b.side_end);
            at
        };
        self.src.get_bytes(physical as u64, len)
    }
}

pub fn read<R: ChunkReader>(src: R, filter: Option<&query::Filter>) -> Vec<RecordBatch> {
    read_counted(src, filter, &mut 0)
}
pub fn read_counted<R: ChunkReader>(
    src: R,
    filter: Option<&query::Filter>,
    rows: &mut usize,
) -> Vec<RecordBatch> {
    read_prefix(src, filter, rows, true)
}

// A matched control for stage 7. Issue one contiguous request for the
// original first five (Direct) or six (fixed variant) streams. Side, if
// required, stays at its original location and gets a separate read.
pub fn original<R: ChunkReader>(src: R, q: &query::Filter, rows: &mut usize) -> Vec<RecordBatch> {
    read_prefix(src, Some(q), rows, false)
}
fn read_prefix<R: ChunkReader>(
    src: R,
    filter: Option<&query::Filter>,
    rows: &mut usize,
    reordered: bool,
) -> Vec<RecordBatch> {
    assert!(filter.is_none_or(|q| q.itch));
    let mut f = src.get_read(0).unwrap();
    let mut header = [0; 18];
    f.read_exact(&mut header).unwrap();
    let stage = header[8];
    if reordered {
        assert_eq!(stage, 7);
        header[8] = 6;
    } else {
        assert!(matches!(stage, 1 | 6) && filter.is_some());
    }
    let (dir, base) = bounds(&header);
    assert!(base as u64 <= src.len());
    let mut index = Vec::with_capacity(base);
    index.extend_from_slice(&header);
    index.resize(base, 0);
    f.read_exact(&mut index[18..]).unwrap();
    drop(f);
    let mut pos = base;
    let mut blocks = Vec::new();
    for e in index[dir..].chunks_exact(STRIDE) {
        let v = |j: usize| u64::from_le_bytes(e[j..j + 8].try_into().unwrap());
        if filter.is_some_and(|q| !q.overlap(v(4), v(12), v(20), v(28))) {
            pos += e[36..].chunks_exact(4).map(word).sum::<usize>();
        } else {
            let mut b = Block::parse(pos, e);
            if !reordered {
                if stage == 1 {
                    b.locate_end -= word(&e[56..60]);
                }
                // No rotated data. Leave all bytes after the prefix in place.
                b.side = b.end;
                b.side_end = b.end;
            }
            pos = b.end;
            blocks.push(b);
        }
    }
    assert_eq!(pos as u64, src.len());
    codec::read_counted(
        Cluster {
            src,
            index: index.into(),
            blocks,
            prefix: Mutex::new(None),
        },
        filter,
        rows,
        true,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    struct Counted(Bytes, Arc<Mutex<Vec<(u64, usize)>>>);
    impl Length for Counted {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }
    }
    impl ChunkReader for Counted {
        type T = Cursor<Bytes>;
        fn get_read(&self, start: u64) -> PResult<Self::T> {
            assert_eq!(start, 0);
            Ok(Cursor::new(self.0.clone()))
        }
        fn get_bytes(&self, start: u64, len: usize) -> PResult<Bytes> {
            self.1.lock().unwrap().push((start, len));
            Ok(self.0.slice(start as usize..start as usize + len))
        }
    }
    #[test]
    fn clustered_variant_single_payload_read() {
        let mut raw: Vec<u8> = vec![];
        for i in 0..96u64 {
            raw.extend([0, 36, b'A', 0, 7, 0, 0]);
            raw.extend(&i.to_be_bytes()[2..]);
            raw.extend((i + 1).to_be_bytes());
            raw.push(if i % 2 == 0 { b'B' } else { b'S' });
            raw.extend(100u32.to_be_bytes());
            raw.extend(b"TEST    ");
            raw.extend((12345 + i as u32).to_be_bytes());
        }
        let data = input::batches(&raw, "itch", 32);
        let logical = Bytes::from(codec::encode(&data, "variant-pco8"));
        let physical = Bytes::from(encode(&data));
        assert_eq!(physical.len(), logical.len());
        assert_eq!(
            &physical[9..bounds(&physical).1],
            &logical[9..bounds(&logical).1]
        );
        assert_eq!(read(physical.clone(), None), data);
        let q = query::Filter {
            itch: true,
            symbol: u64::from_be_bytes(*b"TEST    "),
            start: 37,
            end: 50,
        };
        let requests = Arc::new(Mutex::new(vec![]));
        let projected = read(Counted(physical.clone(), requests.clone()), Some(&q));
        assert_eq!(projected, codec::read(logical, Some(&q)));
        assert_eq!(q.compute(&projected), q.compute(&data));
        let (dir, base) = bounds(&physical);
        let first = &physical[dir + 36..dir + STRIDE];
        let second = &physical[dir + STRIDE + 36..dir + 2 * STRIDE];
        let start = base + first.chunks_exact(4).map(word).sum::<usize>();
        let len = second
            .chunks_exact(4)
            .enumerate()
            .filter(|(i, _)| *i < 6 || *i == 15)
            .map(|(_, b)| word(b))
            .sum::<usize>();
        assert_eq!(*requests.lock().unwrap(), vec![(start as u64, len)]);
    }
}
