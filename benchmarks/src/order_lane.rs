// Complete A/F records from one validated stage-26 or AP1 block.
use super::*;

#[derive(Default)]
pub(crate) struct Buckets<'a> {
    pub(crate) lanes: [&'a [u8]; K],
    pub(crate) qty: [Option<&'a [u8]>; K],
}

// Live for one query. Shared fields are only touched on a confirmed hit.
#[derive(Default)]
pub(crate) struct Work {
    clock: Vec<u64>,
    hits: Vec<(usize, u64)>,
    loc: Vec<u16>,
    tracking: Vec<u16>,
    side: Vec<u8>,
    mpid: Vec<u32>,
    attributed: Vec<u16>,
    positions: Vec<u16>,
    rank: Vec<usize>,
    refs: Vec<u64>,
}

fn prefix<T: pco::data_types::Number + Copy + Default>(
    stream: &[u8],
    end: usize,
    n: usize,
    dst: &mut Vec<T>,
) {
    assert!((1..=n).contains(&end));
    dst.resize(end, T::default());
    let r = simple_decompress_into(stream, dst.as_mut_slice()).unwrap();
    assert_eq!(r.n_processed, end);
    assert_eq!(r.finished, end == n);
}

// An empty destination denotes the all-zero encoding. No zero-filled
// Arrow column is needed to fetch a handful of individual order fields.
pub(crate) fn field<T: pco::data_types::Number + Copy + Default>(
    x: &[u8],
    end: usize,
    n: usize,
    dst: &mut Vec<T>,
) {
    match x[0] {
        0 => prefix(&x[1..], end, n, dst),
        11 => {
            assert_eq!(x.len(), 1);
            dst.clear();
        }
        _ => panic!("unknown order field encoding"),
    }
}

fn value<T: Default + Copy>(values: &[T], i: usize) -> T {
    if values.is_empty() {
        T::default()
    } else {
        values[i]
    }
}

impl Work {
    pub(crate) fn canonical(&mut self, p: &[u8], n: usize, q: &query::Filter, out: &mut Vec<u8>) {
        let (cols, buckets) = canonical_columns(p, n);
        self.select(&cols, buckets, n, q, out);
    }

    pub(crate) fn select(
        &mut self,
        cols: &[&[u8]; 21],
        buckets: Buckets<'_>,
        n: usize,
        q: &query::Filter,
        out: &mut Vec<u8>,
    ) {
        let target = lane(q.symbol);
        let lanes = buckets.lanes;
        let (mut adds, mut keys, mut key_start) = (0, 0, 0);
        for (j, b) in lanes.iter().enumerate() {
            let count = word(b);
            if j == target {
                key_start = keys;
            }
            if count > 0 {
                let k = word(&b[4..]);
                assert!((1..=count).contains(&k) && count <= n - adds);
                adds += count;
                keys += k;
            }
        }
        let a = pages::order_matches(
            lanes[target],
            buckets.qty[target],
            n,
            q,
            cols[0],
            cols[1],
            &mut self.clock,
            &mut self.hits,
        );
        let Some(&(last, _)) = self.hits.last() else {
            return;
        };
        let end = a.rows[last] as usize + 1;
        let mut loc = cols[5];
        refill(&mut loc, n - adds + keys, &mut self.loc);
        assert!(loc.is_empty());
        field(cols[6], end, n, &mut self.tracking);
        field(cols[15], end, n, &mut self.side);
        let nf = word(&lanes[target][8..]);
        let f = &lanes[target][12..12 + nf * 2];
        self.attributed.clear();
        self.attributed
            .extend(f.chunks_exact(2).map(|b| u16::from_le_bytes([b[0], b[1]])));
        let attributed = |i: usize| self.attributed.binary_search(&(i as u16)).is_ok();
        self.mpid.clear();
        if nf != 0 && self.hits.iter().any(|&(i, _)| attributed(i)) {
            field(cols[11], end, n, &mut self.mpid);
        }

        // A split add reference uses its rank across all eight buckets.
        // Only one other position vector is resident at a time.
        let split_refs = cols[7][0] == 26;
        if split_refs {
            self.rank.clear();
            self.rank.extend(self.hits.iter().map(|&(i, _)| i));
            for (j, stream) in lanes.iter().enumerate() {
                let count = word(stream);
                if j == target || count == 0 {
                    continue;
                }
                let nf = word(&stream[8..]);
                assert!(nf <= count);
                refill(&mut &stream[12 + 2 * nf..], count, &mut self.positions);
                for (r, &(i, _)) in self.rank.iter_mut().zip(&self.hits) {
                    *r += self.positions.partition_point(|&pos| pos < a.rows[i]);
                }
            }
            let len = word(&cols[7][1..]);
            prefix(
                &cols[7][5..5 + len],
                self.rank.last().unwrap() + 1,
                adds,
                &mut self.refs,
            );
        } else {
            field(cols[7], end, n, &mut self.refs);
        }
        for (j, &(i, t)) in self.hits.iter().enumerate() {
            let row = a.rows[i] as usize;
            let idx = if split_refs { self.rank[j] } else { row };
            let kind = if attributed(i) { b'F' } else { b'A' };
            let locate = self.loc[n - adds + key_start + a.ids[i] as usize];
            crate::orders::append(
                out,
                t,
                q.symbol,
                a.qty[i],
                a.price[i],
                kind,
                locate,
                value(&self.tracking, row),
                value(&self.refs, idx),
                value(&self.mpid, row),
                value(&self.side, row),
            );
        }
    }
}

pub(crate) fn canonical_columns(p: &[u8], n: usize) -> ([&[u8]; 21], Buckets<'_>) {
    let (_, cols) = WORK.with(|w| split(p, n, &mut w.borrow_mut()));
    let (sizes, mut data) = cols[2].split_at(INDEX);
    let mut buckets = Buckets::default();
    for (src, size) in buckets.lanes.iter_mut().zip(sizes.chunks_exact(4)) {
        (*src, data) = data.split_at(word(size));
    }
    assert!(data.is_empty());
    (cols, buckets)
}
