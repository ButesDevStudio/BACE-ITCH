// Complete frame groups only. No edge discovery or assumptions about the
// presence of a particular event type. Caller checks rebuilt bytes separately.
use super::*;

struct Plan {
    bytes: usize,
    // (Arrow field, wire offset including length prefix, width)
    fields: Vec<(usize, usize, usize)>,
}

fn plans() -> &'static [Option<Plan>; 256] {
    static TABLE: std::sync::OnceLock<[Option<Plan>; 256]> = std::sync::OnceLock::new();
    TABLE.get_or_init(|| {
        std::array::from_fn(|i| {
            let kind = i as u8;
            let mut plan = None;
            for length in 12..=50u8 {
                let Some((id, widths)) = layout(u16::from_be_bytes([length, kind])) else {
                    continue;
                };
                assert!(plan.is_none(), "ambiguous ITCH length");
                let mut bytes = 13;
                let mut fields = Vec::with_capacity(widths.len());
                for (j, &w) in mapping(kind, id, widths).into_iter().zip(widths) {
                    assert!(matches!(
                        (j, w),
                        (1 | 7..=10, 8) | (7..=10, 5) | (2 | 3 | 11..=14, 4) | (15..=20, 1)
                    ));
                    fields.push((j, bytes, w));
                    bytes += w;
                }
                assert_eq!(bytes, length as usize + 2);
                // Guard the common fast paths if the source schema changes.
                let expected: &[(usize, usize, usize)] = match kind {
                    b'A' => &[(7, 13, 8), (15, 21, 1), (2, 22, 4), (1, 26, 8), (3, 34, 4)],
                    b'F' => &[
                        (7, 13, 8),
                        (15, 21, 1),
                        (2, 22, 4),
                        (1, 26, 8),
                        (3, 34, 4),
                        (11, 38, 4),
                    ],
                    b'D' => &[(7, 13, 8)],
                    b'X' => &[(7, 13, 8), (11, 21, 4)],
                    _ => &fields,
                };
                assert_eq!(fields.as_slice(), expected);
                plan = Some(Plan { bytes, fields });
            }
            plan
        })
    })
}

#[inline]
fn read64(m: &[u8], p: usize) -> u64 {
    u64::from_be_bytes(m[p..p + 8].try_into().unwrap())
}

#[inline]
fn read32(m: &[u8], p: usize) -> u32 {
    u32::from_be_bytes(m[p..p + 4].try_into().unwrap())
}

pub(super) fn parse(mut raw: &[u8], n: usize) -> RecordBatch {
    assert!(
        n > 0 && n <= raw.len() / 14 && raw.len() <= n.saturating_mul(52),
        "ITCH size"
    );
    #[cfg(feature = "ingest-trace")]
    let _parse = crate::ingest_trace::enter(crate::ingest_trace::Stage::Parse);
    let table = plans();
    let mut clock = Vec::with_capacity(n);
    let mut symbol = vec![0u64; n];
    let mut shares = vec![0u32; n];
    let mut price = vec![0u32; n];
    let mut kinds = Vec::with_capacity(n);
    let mut locate = Vec::with_capacity(n);
    let mut tracking = Vec::with_capacity(n);
    // Zero the inactive slots once. Populate only the fields on the wire.
    let mut words: [Vec<u64>; 4] = std::array::from_fn(|_| vec![0; n]);
    let mut ints: [Vec<u32>; 4] = std::array::from_fn(|_| vec![0; n]);
    let mut bytes: [Vec<u8>; 6] = std::array::from_fn(|_| vec![0; n]);
    for i in 0..n {
        assert!(raw.len() >= 3 && raw[0] == 0, "invalid ITCH prefix");
        let kind = raw[2];
        let plan = table[kind as usize]
            .as_ref()
            .expect("unsupported ITCH type");
        assert_eq!(raw[1] as usize + 2, plan.bytes, "wrong ITCH frame size");
        assert!(raw.len() >= plan.bytes, "truncated ITCH frame");
        let m = &raw[..plan.bytes];
        raw = &raw[plan.bytes..];
        kinds.push(kind);
        locate.push(u16::from_be_bytes([m[3], m[4]]));
        tracking.push(u16::from_be_bytes([m[5], m[6]]));
        clock.push(read64(m, 5) & 0xffff_ffff_ffff);
        match kind {
            b'A' | b'F' => {
                words[0][i] = read64(m, 13);
                bytes[0][i] = m[21];
                shares[i] = read32(m, 22);
                symbol[i] = read64(m, 26);
                price[i] = read32(m, 34);
                if kind == b'F' {
                    ints[0][i] = read32(m, 38);
                }
            }
            b'D' | b'X' => {
                words[0][i] = read64(m, 13);
                if kind == b'X' {
                    ints[0][i] = read32(m, 21);
                }
            }
            _ => {
                for &(field, p, w) in &plan.fields {
                    match field {
                        1 => symbol[i] = read64(m, p),
                        2 => shares[i] = read32(m, p),
                        3 => price[i] = read32(m, p),
                        7..=10 => {
                            words[field - 7][i] = if w == 8 {
                                read64(m, p)
                            } else {
                                be(&m[p..p + 5])
                            }
                        }
                        11..=14 => ints[field - 11][i] = read32(m, p),
                        15..=20 => bytes[field - 15][i] = m[p],
                        _ => unreachable!(),
                    }
                }
            }
        }
    }
    assert!(raw.is_empty(), "extra ITCH bytes");
    #[cfg(feature = "ingest-trace")]
    let _arrow = crate::ingest_trace::enter(crate::ingest_trace::Stage::Arrow);
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(ITCH.len());
    arrays.push(Arc::new(UInt64Array::from(clock)));
    arrays.push(Arc::new(UInt64Array::from(symbol)));
    arrays.push(Arc::new(UInt32Array::from(shares)));
    arrays.push(Arc::new(UInt32Array::from(price)));
    arrays.push(Arc::new(UInt8Array::from(kinds)));
    arrays.push(Arc::new(UInt16Array::from(locate)));
    arrays.push(Arc::new(UInt16Array::from(tracking)));
    for c in words {
        arrays.push(Arc::new(UInt64Array::from(c)));
    }
    for c in ints {
        arrays.push(Arc::new(UInt32Array::from(c)));
    }
    for c in bytes {
        arrays.push(Arc::new(UInt8Array::from(c)));
    }
    let schema = schema(HashMap::from([
        ("format".into(), "itch".into()),
        ("edges".into(), "[[],[]]".into()),
    ]));
    RecordBatch::try_new(schema, arrays).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_itch_all_kinds_and_boundaries() {
        let mut frames = Vec::new();
        for code in 0..=u16::MAX {
            if layout(code).is_none() {
                continue;
            }
            let [length, kind] = code.to_be_bytes();
            for fill in [0, 255, 77] {
                let mut m = vec![0, length, kind];
                m.extend((1..length).map(|v| {
                    if fill == 77 {
                        v.wrapping_mul(159)
                    } else {
                        fill
                    }
                }));
                frames.push(m);
            }
        }
        assert_eq!(frames.len(), 22 * 3);
        let all = frames.concat();
        let expected = batches(&all, "itch", frames.len());
        let actual = parse(&all, frames.len());
        assert_eq!(actual, expected[0]);
        assert_eq!(rebuild(&actual), all);
        for (i, m) in frames.iter().enumerate() {
            assert_eq!(parse(m, 1), expected[0].slice(i, 1));
        }
        for n in [7, 8, 65535, 65536] {
            let data = frames
                .iter()
                .cycle()
                .take(n)
                .flatten()
                .copied()
                .collect::<Vec<_>>();
            let batch = parse(&data, n);
            assert_eq!(rebuild(&batch), data);
            if n >= 8 {
                assert_eq!(batch, batches(&data, "itch", n)[0]);
            }
        }
    }

    #[test]
    fn typed_itch_exact_framing_required() {
        let mut m = vec![0, 19, b'D'];
        m.resize(21, 0);
        let mut bad = m.clone();
        for (i, x) in [(0, 1), (1, 20), (2, 0)] {
            bad[i] = x;
            assert!(std::panic::catch_unwind(|| parse(&bad, 1)).is_err());
            bad[i] = m[i];
        }
        for (raw, n) in [
            (&m[..20], 1),
            (&m[..], 2),
            (&m[..], 0),
            (&m.repeat(2)[..], 1),
        ] {
            assert!(std::panic::catch_unwind(|| parse(raw, n)).is_err());
        }
    }
}
