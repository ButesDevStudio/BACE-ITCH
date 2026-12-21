// Independent linear clock segments. The parent archive stage identifies
// this layout. No shared Pcodec model or metadata follows the page index.
use super::{put, unpack, word};
use pco::{standalone::simple_compress_into, ChunkConfig};

pub const PAGE: usize = 4096;
pub const ENTRY: usize = 20;
const RAW64: u8 = 0;
const LINE32: u8 = 1;
const BIAS: u64 = 1 << 31;

// Average signed step along the shorter modular path from first to last.
// This is only a predictor. Neither monotonicity nor small gaps are required.
fn fit(rows: &[u64]) -> u64 {
    let distance = rows[rows.len() - 1].wrapping_sub(rows[0]) as i64;
    let intervals = (rows.len() - 1).max(1) as i64;
    (distance / intervals) as u64
}

pub fn write(t: &[u64], out: &mut Vec<u8>, index: &mut Vec<u8>) {
    let config = ChunkConfig::default().with_compression_level(8);
    let start = out.len();
    let mut errors = Vec::<u32>::with_capacity(PAGE.min(t.len()));
    for rows in t.chunks(PAGE) {
        let base = rows[0];
        let step = fit(rows);
        errors.clear();
        // A fixed bias preserves signed error order and adjacent differences.
        // The modular sum fits u32 exactly iff the signed error fits i32.
        let mut predicted = base;
        for &x in rows {
            let biased = x.wrapping_sub(predicted).wrapping_add(BIAS);
            let Ok(code) = u32::try_from(biased) else {
                break;
            };
            errors.push(code);
            predicted = predicted.wrapping_add(step);
        }
        if errors.len() == rows.len() {
            out.push(LINE32);
            out.extend(base.to_le_bytes());
            out.extend(step.to_le_bytes());
            simple_compress_into(&errors, &config, &mut *out).unwrap();
        } else {
            // Select before compression. Each page makes exactly one Pco call.
            out.push(RAW64);
            simple_compress_into(rows, &config, &mut *out).unwrap();
        }
        index.extend(rows.iter().min().unwrap().to_le_bytes());
        index.extend(rows.iter().max().unwrap().to_le_bytes());
        put(out.len() - start, index);
    }
}

pub fn decode_page(payload: &[u8], n: usize) -> Vec<u64> {
    assert!((1..=PAGE).contains(&n));
    match payload[0] {
        RAW64 => unpack(&payload[1..], n),
        LINE32 => {
            let base = u64::from_le_bytes(payload[1..9].try_into().unwrap());
            let step = u64::from_le_bytes(payload[9..17].try_into().unwrap());
            let errors = unpack::<u32>(&payload[17..], n);
            let start = base.wrapping_sub(BIAS);
            // Independent lanes. No cumulative jitter or float rounding.
            errors
                .into_iter()
                .enumerate()
                .map(|(i, e)| {
                    start
                        .wrapping_add(step.wrapping_mul(i as u64))
                        .wrapping_add(e as u64)
                })
                .collect()
        }
        _ => panic!("unknown clock segment mode"),
    }
}

pub fn restore(body: &[u8], index: &[u8], n: usize) -> Vec<u64> {
    assert_eq!(index.len(), n.div_ceil(PAGE) * ENTRY);
    let mut out = Vec::with_capacity(n);
    let mut begin = 0;
    for entry in index.chunks_exact(ENTRY) {
        let end = word(&entry[16..]);
        assert!(begin < end && end <= body.len());
        let page = decode_page(&body[begin..end], PAGE.min(n - out.len()));
        assert_eq!(page.iter().min().unwrap().to_le_bytes(), entry[..8]);
        assert_eq!(page.iter().max().unwrap().to_le_bytes(), entry[8..16]);
        out.extend(page);
        begin = end;
    }
    assert_eq!(begin, body.len());
    assert_eq!(out.len(), n);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(rows: &[u64], expected: &[u8]) {
        let mut body = vec![9; 11];
        let mut index = vec![7; 13];
        write(rows, &mut body, &mut index);
        let (body, index) = (&body[11..], &index[13..]);
        assert_eq!(restore(body, index, rows.len()), rows);
        assert_eq!(expected.len(), rows.len().div_ceil(PAGE));
        // Read backwards to exercise restart independence.
        for (i, page) in rows.chunks(PAGE).enumerate().rev() {
            let at = i * ENTRY;
            let begin = if i == 0 { 0 } else { word(&index[at - 4..]) };
            let end = word(&index[at + 16..]);
            assert_eq!(body[begin], expected[i]);
            assert_eq!(decode_page(&body[begin..end], page.len()), page);
        }
    }

    #[test]
    fn tiny_wrapping_and_extremes() {
        check(&[], &[]);
        check(&[u64::MAX], &[LINE32]);
        check(&[u64::MAX - 2, u64::MAX, 1, 3], &[LINE32]);
        check(&[1, 0, u64::MAX, u64::MAX - 1], &[LINE32]);
        check(&[0, 1u64 << 63], &[LINE32]);
        check(&[0, BIAS - 1, 0], &[LINE32]);
        check(&[0, 0u64.wrapping_sub(BIAS), 0], &[LINE32]);
        check(&[0, BIAS, 0], &[RAW64]);
        check(&[0, 0u64.wrapping_sub(BIAS + 1), 0], &[RAW64]);
    }

    #[test]
    fn mixed_independent_pages() {
        let mut times: Vec<u64> = (0..PAGE as u64)
            .map(|i| 34_200_000_000_000 + 17 * i + (i % 11) * 29)
            .collect();
        times.extend(std::iter::repeat_n(5, PAGE));
        times[PAGE + 1] = 1u64 << 63;
        times.extend([1, 1, 0, 5, 4, 3, 8]);
        check(&times, &[LINE32, RAW64, LINE32]);
    }
}
