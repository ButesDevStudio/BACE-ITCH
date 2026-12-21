// Experimental word0 stream. Scalar state resets at every group.
// A/F references usually advance globally. C/D/E/U/X point back to prior
// orders. Predict those from the last add for the same stock when available.
// No lookup can discard information: residuals carry the complete correction.
use super::*;
use pco::{
    standalone::{simple_compress_into, simple_decompress_into},
    ChunkConfig,
};
const REFS: u8 = 25;
#[derive(Default)]
struct Predictor {
    latest: u64,
    by_stock: Vec<u64>,
}
impl Predictor {
    fn new() -> Self {
        Self {
            latest: 0,
            by_stock: vec![0; 65536],
        }
    }
    fn apply<const RESTORE: bool>(&mut self, x: u64, k: u8, loc: u16) -> u64 {
        let previous = self.by_stock[loc as usize];
        let add = matches!(k, b'A' | b'F');
        let base = if add {
            self.latest
        } else if matches!(k, b'C' | b'D' | b'E' | b'U' | b'X') {
            if previous == 0 {
                self.latest
            } else {
                previous
            }
        } else {
            return x;
        };
        let (value, result) = if RESTORE {
            let v = base.wrapping_add((x >> 1) ^ 0u64.wrapping_sub(x & 1));
            (v, v)
        } else {
            let d = x.wrapping_sub(base);
            (x, (d << 1) ^ 0u64.wrapping_sub(d >> 63))
        };
        if add {
            self.latest = value;
            self.by_stock[loc as usize] = value;
        }
        result
    }
}
fn fields(cols: &[ArrayRef]) -> (&[u8], &[u16]) {
    (
        cols[4]
            .as_any()
            .downcast_ref::<UInt8Array>()
            .unwrap()
            .values(),
        cols[5]
            .as_any()
            .downcast_ref::<UInt16Array>()
            .unwrap()
            .values(),
    )
}
pub fn encode(b: &RecordBatch, j: usize, out: &mut Vec<u8>) {
    assert_eq!(j, 7);
    let x = b
        .column(j)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap()
        .values();
    if x.iter().all(|&v| v == 0) {
        out.push(11);
        return;
    }
    let (kind, loc) = fields(b.columns());
    let mut state = Predictor::new();
    let mut errors = Vec::with_capacity(x.len());
    let n = x.len().min(2048);
    let (mut plain, mut cost) = (0u32, 0u32);
    for i in 0..n {
        let r = state.apply::<false>(x[i], kind[i], loc[i]);
        plain += 64 - x[i].leading_zeros();
        cost += 64 - r.leading_zeros();
        errors.push(r);
    }
    let cfg = ChunkConfig::default()
        .with_compression_level(8)
        .with_enable_8_bit(true);
    if n >= 32 && cost * 4 < plain * 3 {
        out.push(REFS);
        errors.extend((n..x.len()).map(|i| state.apply::<false>(x[i], kind[i], loc[i])));
        simple_compress_into(&errors, &cfg, out).unwrap();
    } else {
        out.push(0);
        simple_compress_into(x.as_ref(), &cfg, out).unwrap();
    }
}
pub fn decode(x: &[u8], n: usize, previous: &[ArrayRef]) -> Vec<u64> {
    assert!(n <= 65536);
    let mut v = vec![0u64; n];
    if x == [11] {
        return v;
    }
    assert!(matches!(x[0], 0 | REFS));
    let r = simple_decompress_into(&x[1..], &mut v).unwrap();
    assert!(r.finished && r.n_processed == n);
    if x[0] == REFS {
        let (kind, loc) = fields(previous);
        let mut state = Predictor::new();
        for (i, a) in v.iter_mut().enumerate() {
            *a = state.apply::<true>(*a, kind[i], loc[i]);
        }
    }
    v
}
#[test]
fn wraps_and_preserves_other_fields() {
    let mut e = Predictor::new();
    let mut d = Predictor::new();
    for (i, k) in b"XAAEFCDUQAX".iter().enumerate() {
        let v = [0, u64::MAX, 1 << 63, 1, 2][i % 5];
        let key = if i % 2 == 0 { 0 } else { 65535 };
        let r = e.apply::<false>(v, *k, key);
        assert_eq!(d.apply::<true>(r, *k, key), v);
    }
}
