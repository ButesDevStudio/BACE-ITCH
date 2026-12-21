// ITCH inverse only. The original scalar input::rebuild stays independent,
// as do the encoder's typed parser and pre-write wire comparison.
use super::*;

#[derive(Clone, Copy)]
enum Body {
    Reference,
    Cancel,
    Replace,
    Execute,
    Add,
    Attributed,
    Other,
}

struct Plan {
    len: u8,
    body: Body,
    // Original schema slot and exact on-wire width, including 5-byte words.
    fields: Vec<(usize, usize)>,
}

fn plans() -> &'static [Option<Plan>; 256] {
    static TABLE: std::sync::OnceLock<[Option<Plan>; 256]> = std::sync::OnceLock::new();
    TABLE.get_or_init(|| {
        std::array::from_fn(|i| {
            let kind = i as u8;
            (1..=65u8).find_map(|len| {
                let (id, widths) = layout(u16::from_be_bytes([len, kind]))?;
                let slots = mapping(kind, id, widths);
                let fields = slots
                    .into_iter()
                    .zip(widths.iter().copied())
                    .collect::<Vec<_>>();
                if 11 + widths.iter().sum::<usize>() != len as usize {
                    return None;
                }
                // Specialize by verified field sequence, not a second kind table.
                let body = match fields.as_slice() {
                    [(7, 8)] => Body::Reference,
                    [(7, 8), (11, 4)] => Body::Cancel,
                    [(7, 8), (8, 8), (11, 4), (12, 4)] => Body::Replace,
                    [(7, 8), (11, 4), (8, 8)] => Body::Execute,
                    [(7, 8), (15, 1), (2, 4), (1, 8), (3, 4)] => Body::Add,
                    [(7, 8), (15, 1), (2, 4), (1, 8), (3, 4), (11, 4)] => Body::Attributed,
                    _ => Body::Other,
                };
                Some(Plan { len, body, fields })
            })
        })
    })
}

/// Reuse the allocation across batches. Never leave partial bytes on error.
/// The enclosing reader still verifies output length, CRC and source equality.
pub(crate) fn rebuild_into(b: &RecordBatch, out: &mut Vec<u8>, expected: usize) -> bool {
    #[cfg(feature = "ingest-trace")]
    let _wire = crate::ingest_trace::enter(crate::ingest_trace::Stage::Wire);
    if serialize(b, out, expected).is_none() {
        out.clear();
        return false;
    }
    true
}

fn serialize(b: &RecordBatch, out: &mut Vec<u8>, expected: usize) -> Option<()> {
    let schema = b.schema();
    let meta = schema.metadata();
    if meta.get("format")? != "itch" || b.num_columns() != ITCH.len() {
        return None;
    }
    for (j, &(name, _)) in ITCH.iter().enumerate() {
        let array = b.column(j);
        if schema.field(j).name() != name || array.len() != b.num_rows() || array.null_count() != 0
        {
            return None;
        }
    }
    let (head, tail): (Vec<u8>, Vec<u8>) = match meta.get("edges")?.as_str() {
        "[[],[]]" => (Vec::new(), Vec::new()),
        s => serde_json::from_str(s).ok()?,
    };
    // Arrow primitive values() already accounts for nonzero batch offsets.
    macro_rules! col {
        ($j:literal,$ty:ty) => {
            b.column($j)
                .as_any()
                .downcast_ref::<$ty>()?
                .values()
                .as_ref()
        };
    }
    let time: &[u64] = col!(0, UInt64Array);
    let symbol: &[u64] = col!(1, UInt64Array);
    let shares: &[u32] = col!(2, UInt32Array);
    let price: &[u32] = col!(3, UInt32Array);
    let kinds: &[u8] = col!(4, UInt8Array);
    let locate: &[u16] = col!(5, UInt16Array);
    let tracking: &[u16] = col!(6, UInt16Array);
    let words: [&[u64]; 4] = [
        col!(7, UInt64Array),
        col!(8, UInt64Array),
        col!(9, UInt64Array),
        col!(10, UInt64Array),
    ];
    let ints: [&[u32]; 4] = [
        col!(11, UInt32Array),
        col!(12, UInt32Array),
        col!(13, UInt32Array),
        col!(14, UInt32Array),
    ];
    let flags: [&[u8]; 6] = [
        col!(15, UInt8Array),
        col!(16, UInt8Array),
        col!(17, UInt8Array),
        col!(18, UInt8Array),
        col!(19, UInt8Array),
        col!(20, UInt8Array),
    ];
    let table = plans();
    // records() bounds the original length by the validated row count.
    // Write into the recycled buffer directly. Every frame must fit, and
    // the final cursor must coincide with the end of the declared block.
    out.try_reserve_exact(expected.saturating_sub(out.len()))
        .ok()?;
    out.resize(expected, 0);
    let (prefix, mut dst) = out.split_at_mut_checked(head.len())?;
    prefix.copy_from_slice(&head);
    for (i, &k) in kinds.iter().enumerate() {
        let plan = table[k as usize].as_ref()?;
        if time[i] >> 48 != 0 {
            return None;
        }
        let (frame, rest) = dst.split_at_mut_checked(plan.len as usize + 2)?;
        dst = rest;
        let (header, mut fields) = frame.split_at_mut_checked(13)?;
        header[..3].copy_from_slice(&[0, plan.len, k]);
        header[3..5].copy_from_slice(&locate[i].to_be_bytes());
        header[5..7].copy_from_slice(&tracking[i].to_be_bytes());
        header[7..].copy_from_slice(&time[i].to_be_bytes()[2..]);

        macro_rules! put {
            ($bytes:expr) => {{
                let bytes = $bytes;
                let (field, rest) = fields.split_at_mut_checked(bytes.len())?;
                field.copy_from_slice(bytes);
                fields = rest;
            }};
        }
        macro_rules! write_fields {
            ($($v:expr),+) => {{ $(put!(&$v.to_be_bytes());)+ }};
        }
        match plan.body {
            Body::Reference => write_fields!(words[0][i]),
            Body::Cancel => write_fields!(words[0][i], ints[0][i]),
            Body::Replace => write_fields!(words[0][i], words[1][i], ints[0][i], ints[1][i]),
            Body::Execute => write_fields!(words[0][i], ints[0][i], words[1][i]),
            Body::Add | Body::Attributed => {
                write_fields!(words[0][i], flags[0][i], shares[i], symbol[i], price[i]);
                if matches!(plan.body, Body::Attributed) {
                    write_fields!(ints[0][i]);
                }
            }
            Body::Other => {
                for &(j, width) in &plan.fields {
                    match (j, width) {
                        (1, 8) => write_fields!(symbol[i]),
                        (2, 4) => write_fields!(shares[i]),
                        (3, 4) => write_fields!(price[i]),
                        (7..=10, 8) => write_fields!(words[j - 7][i]),
                        (7..=10, 5) => {
                            let v = words[j - 7][i];
                            if v >> 40 != 0 {
                                return None;
                            }
                            put!(&v.to_be_bytes()[3..]);
                        }
                        (11..=14, 4) => write_fields!(ints[j - 11][i]),
                        (15..=20, 1) => write_fields!(flags[j - 15][i]),
                        _ => return None,
                    }
                }
            }
        }
        if !fields.is_empty() {
            return None;
        }
    }
    if dst.len() != tail.len() {
        return None;
    }
    dst.copy_from_slice(&tail);
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(edges: bool) -> (Vec<u8>, RecordBatch) {
        let mut raw = Vec::new();
        if edges {
            raw.extend([0xbe, 0xef]);
        }
        for code in 0..=u16::MAX {
            if layout(code).is_none() {
                continue;
            }
            let [n, k] = code.to_be_bytes();
            raw.extend([0, n, k]);
            raw.extend((1..n).map(|j| j.wrapping_mul(139).wrapping_add(k)));
        }
        if edges {
            raw.extend([0, 36, b'A', 0]);
        }
        let mut data = batches(&raw, "itch", 65536);
        assert_eq!(data.len(), 1);
        let b = data.pop().unwrap();
        assert_eq!(b.num_rows(), 22);
        (raw, b)
    }

    #[test]
    fn wire_out_all_kinds_edges_slices_and_reuse() {
        for edges in [true, false] {
            let (raw, b) = fixture(edges);
            let mut out = vec![0xcc; raw.len() + 50];
            let capacity = out.capacity();
            assert!(rebuild_into(&b, &mut out, raw.len()));
            assert_eq!(out, raw);
            assert_eq!(out, rebuild(&b));
            for start in 0..=b.num_rows() {
                let len = b.num_rows() - start;
                for n in [0, len.min(1), len.min(7), len] {
                    let view = b.slice(start, n);
                    assert!(rebuild_into(&view, &mut out, rebuild(&view).len()));
                    assert_eq!(out, rebuild(&view));
                    assert_eq!(capacity, out.capacity());
                }
            }
        }
    }

    #[test]
    fn wrong_original_length_never_exposes_stale_or_partial_bytes() {
        for edges in [true, false] {
            let (raw, b) = fixture(edges);
            let mut out = vec![0xaa; raw.len() + 37];
            for size in [0, 1, 12, 13, raw.len() - 1, raw.len() + 1, usize::MAX] {
                assert!(!rebuild_into(&b, &mut out, size));
                assert!(out.is_empty());
                assert!(rebuild_into(&b, &mut out, raw.len()));
                assert_eq!(out, raw);
            }
        }
    }

    #[test]
    fn wire_out_rejects_bad_types_metadata_kind_and_overflow() {
        let (raw, b) = fixture(false);
        let n = b.num_rows();
        let mut out = vec![1; 17];
        let mut reject = |bad: RecordBatch| {
            assert!(!rebuild_into(&bad, &mut out, raw.len()));
            assert!(out.is_empty());
        };
        reject(b.project(&[0, 1, 2]).unwrap());
        for (fmt, edges) in [
            ("quotes", "[[],[]]"),
            ("itch", "bad"),
            ("itch", "[[256],[]]"),
        ] {
            let meta = HashMap::from([
                ("format".into(), fmt.to_owned()),
                ("edges".into(), edges.to_owned()),
            ]);
            let s = Schema::new_with_metadata(b.schema().fields().clone(), meta);
            reject(RecordBatch::try_new(Arc::new(s), b.columns().to_vec()).unwrap());
        }
        let mut kinds = b
            .column(4)
            .as_any()
            .downcast_ref::<UInt8Array>()
            .unwrap()
            .values()
            .to_vec();
        let r = kinds.iter().position(|&k| k == b'R').unwrap();
        kinds[n - 1] = b'?';
        let mut u40 = vec![0u64; n];
        u40[r] = 1u64 << 40;
        let mut ts = vec![0u64; n];
        ts[n - 1] = 1u64 << 48;
        let edits: [(usize, ArrayRef); 3] = [
            (4, Arc::new(UInt8Array::from(kinds))),
            (0, Arc::new(UInt64Array::from(ts))),
            (8, Arc::new(UInt64Array::from(u40))),
        ];
        for (j, c) in edits {
            let mut cols = b.columns().to_vec();
            cols[j] = c;
            reject(RecordBatch::try_new(b.schema(), cols).unwrap());
        }
    }
}
