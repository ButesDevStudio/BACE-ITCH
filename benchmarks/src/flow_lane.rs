#![allow(dead_code, reason = "only the standalone binary runs the screen in these shared modules")]
// Project A/F counts and submitted shares without materializing order records.
// All input slices belong to a block whose framing and CRC were checked.
use super::*;
use crate::lanes::full_fast::order_lane::{field, Buckets};

pub(crate) const MINUTE: u64 = 60_000_000_000;
pub(crate) const OPEN: u64 = 570 * MINUTE;
pub(crate) const MINUTES: usize = 90;
pub(crate) type Panel = Vec<Vec<[u64; 4]>>;

pub(crate) struct Selection {
    symbols: usize,
    buckets: [Vec<(u64, usize)>; K],
}

impl Selection {
    pub(crate) fn new(symbols: &[u64]) -> Self {
        let mut buckets: [_; K] = std::array::from_fn(|_| Vec::new());
        for (i, &key) in symbols.iter().enumerate() {
            buckets[lane(key)].push((key, i));
        }
        for group in &mut buckets {
            group.sort_unstable();
        }
        Self { symbols: symbols.len(), buckets }
    }

    pub(crate) fn empty(&self) -> Panel {
        vec![vec![[0; 4]; MINUTES]; self.symbols]
    }

    fn find(&self, key: u64) -> Option<usize> {
        let group = &self.buckets[lane(key)];
        group.binary_search_by_key(&key, |x| x.0).ok().map(|i| group[i].1)
    }

    pub(crate) fn literal(&self, frame: &[u8], out: &mut Panel) {
        let key = u64::from_be_bytes(frame[26..34].try_into().unwrap());
        if let Some(slot) = self.find(key) {
            let t = frame[7..13].iter().fold(0u64, |v, &x| v << 8 | u64::from(x));
            let shares = u32::from_be_bytes(frame[22..26].try_into().unwrap());
            record(&mut out[slot], t / MINUTE, frame[21], shares);
        }
    }
}

fn record(bins: &mut [[u64; 4]], minute: u64, side: u8, qty: u32) {
    let Some(bin) = bins.get_mut(minute.wrapping_sub(OPEN / MINUTE) as usize) else {
        return;
    };
    let j = match side {
        b'B' => 0,
        b'S' => 1,
        _ => panic!("invalid A/F order side"),
    };
    bin[j] = bin[j].checked_add(1).expect("order count overflow");
    bin[j + 2] = bin[j + 2].checked_add(u64::from(qty)).expect("share total overflow");
}

#[derive(Default)]
pub(crate) struct Work {
    rows: Vec<u16>,
    keys: Vec<u64>,
    slots: Vec<Option<usize>>,
    ids: Vec<u16>,
    qty: Vec<u32>,
    sides: Vec<u8>,
    clock: Vec<u64>,
}

impl Work {
    pub(crate) fn reduce(
        &mut self, cols: &[&[u8]; 21], buckets: Buckets<'_>, n: usize,
        selection: &Selection, out: &mut Panel,
    ) {
        // If a page falls entirely within a minute, its min and max give
        // the answer for every row. Decode crossing pages once per block,
        // even if several symbols share them. Never assume sorted timestamps.
        let (table, meta) = cols[1].split_at(n.div_ceil(PAGE) * ENTRY);
        let mut minutes = [None; 65536 / PAGE];
        let mut start = 0;
        let mut state = None;
        for (i, e) in table.chunks_exact(ENTRY).enumerate() {
            let lo = u64::from_le_bytes(e[..8].try_into().unwrap());
            let hi = u64::from_le_bytes(e[8..16].try_into().unwrap());
            let end = word(&e[16..]);
            assert!(lo <= hi && start < end && end <= cols[0].len());
            if lo / MINUTE == hi / MINUTE {
                minutes[i] = Some(lo / MINUTE);
            } else {
                self.clock.resize(n, 0);
                let dst = &mut self.clock[i * PAGE..n.min((i + 1) * PAGE)];
                page(state.get_or_insert_with(|| decoder(meta)), &cols[0][start..end], dst);
                assert_eq!(extrema(dst), (lo, hi));
            }
            start = end;
        }
        assert_eq!(start, cols[0].len());
        let mut decoded_side = false;
        for (j, requested) in selection.buckets.iter().enumerate() {
            if requested.is_empty() {
                continue;
            }
            let lane = buckets.lanes[j];
            let count = word(lane);
            if count == 0 {
                assert!(lane.len() == 4 && buckets.qty[j].unwrap_or_default().is_empty());
                continue;
            }
            let k = word(&lane[4..]);
            let nf = word(&lane[8..]);
            assert!(count <= n && (1..=count).contains(&k) && nf <= count);
            let mut src = &lane[12 + 2 * nf..];
            let positions = stream(&mut src);
            refill(&mut src, k, &mut self.keys);
            self.slots.clear();
            // A symbol may have several dictionary IDs with distinct locates.
            self.slots.extend(self.keys.iter().map(|&key| selection.find(key)));
            if self.slots.iter().all(Option::is_none) {
                continue;
            }
            refill(&mut src, count, &mut self.ids);
            let qty = match buckets.qty[j] {
                Some(part) => {
                    assert_eq!(word(part), count);
                    &part[4..]
                }
                None => stream(&mut src),
            };
            let _prices = stream(&mut src);
            assert!(src.is_empty());
            self.rows.resize(count, 0);
            self.qty.resize(count, 0);
            let r = simple_decompress_into(positions, &mut self.rows).unwrap();
            assert!(r.finished && r.n_processed == count);
            let r = simple_decompress_into(qty, &mut self.qty).unwrap();
            assert!(r.finished && r.n_processed == count);
            if !decoded_side {
                field(cols[15], n, n, &mut self.sides);
                assert_eq!(self.sides.len(), n);
                decoded_side = true;
            }
            for ((&id, &row), &qty) in self.ids.iter().zip(&self.rows).zip(&self.qty) {
                if let Some(slot) = self.slots[id as usize] {
                    let row = row as usize;
                    let minute = minutes[row / PAGE].unwrap_or_else(|| self.clock[row] / MINUTE);
                    record(&mut out[slot], minute, self.sides[row], qty);
                }
            }
        }
    }
}
