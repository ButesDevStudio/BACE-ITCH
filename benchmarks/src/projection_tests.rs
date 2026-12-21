use super::*;

// P/X carry real quantities, but neither uses the add_shares column.
fn wire(kinds: &[u8], n: usize) -> (Vec<u8>, u128) {
    let mut raw = Vec::new();
    let mut sum = 0;
    for i in 0..n {
        let mut f = [0u8; 46];
        f[2] = kinds[i % kinds.len()];
        f[1] = match f[2] {
            b'A' => 36,
            b'F' => 40,
            b'P' => 44,
            b'X' => 23,
            _ => unreachable!(),
        };
        f[3..5].copy_from_slice(&1u16.to_be_bytes());
        let time = ((i * 37) % 101) as u64; // Repeats and runs backwards.
        f[7..13].copy_from_slice(&time.to_be_bytes()[2..]);
        f[13..21].copy_from_slice(&(i as u64 + 1).to_be_bytes());
        if f[2] == b'X' {
            f[21..25].copy_from_slice(&u32::MAX.to_be_bytes());
        } else {
            let qty = [u32::MAX, 1, 23, 0, 0, u32::MAX][i % 6];
            if matches!(f[2], b'A' | b'F') {
                sum += u128::from(qty);
            }
            f[21] = b'B';
            f[22..26].copy_from_slice(&qty.to_be_bytes());
            f[26..34].copy_from_slice(b"TEST    ");
            f[34..38].copy_from_slice(&12345u32.to_be_bytes());
        }
        raw.extend_from_slice(&f[..2 + usize::from(f[1])]);
    }
    (raw, sum)
}

fn archive(raw: &[u8]) -> Vec<u8> {
    let mut out = vec![];
    encode(&mut &raw[..], &mut out).unwrap();
    out
}

fn parity(a: &[u8], expected: (u128, usize)) {
    let mut full = (0u128, 0usize);
    jobs(&mut &a[..], |job| {
        let b = decode_job(job)?;
        let q = b.column(2).as_any().downcast_ref::<UInt32Array>().unwrap();
        full.0 += q.values().iter().map(|&x| u128::from(x)).sum::<u128>();
        full.1 += b.num_rows();
        Ok(())
    })
    .unwrap();
    assert_eq!(full, expected);
    assert_eq!(sum_shares(&mut &a[..]).unwrap(), expected);
}

#[test]
fn literal_paged_and_empty_shares() {
    for n in [0, 1, 7, 8, 4097, GROUP + 1] {
        let (raw, sum) = wire(b"AFPX", n);
        parity(&archive(&raw), (sum, n));
    }
    parity(&archive(&wire(b"PX", 33).0), (0, 33));
}

#[test]
fn typed_non_add_exception() {
    // Only a synthetic typed input can populate this spare slot on an X.
    let (raw, _) = wire(b"X", 16);
    let b = input::aligned(&raw, 16, GROUP).pop().unwrap();
    let mut cols = b.columns().to_vec();
    let mut qty = vec![0u32; 16];
    qty[15] = u32::MAX;
    cols[2] = Arc::new(UInt32Array::from(qty));
    let b = RecordBatch::try_new(b.schema(), cols).unwrap();
    assert_eq!(input::rebuild(&b), raw);
    let p = codec::encode(&[b], "fusion-pco8");
    let mut a = HEADER.to_vec();
    let dir = entry(&p, 16, (a.len() + 24) as u64).unwrap();
    write_group(&mut a, 0, 16, &raw, &p).unwrap();
    let footer = finish(&dir, a.len() as u64).unwrap();
    write_group(&mut a, 1, 0, &[], &footer).unwrap();
    parity(&a, (u128::from(u32::MAX), 16));
}

#[test]
fn reject_truncation_and_corruption_even_in_skipped_streams() {
    let a = archive(&wire(b"AFPX", 256).0);
    let start = HEADER.len() + 24;
    let end = start + word(&a[HEADER.len() + 12..]);
    let timestamps = start + directory(&a[start..end], 256).unwrap() + 48;
    for cut in [0, start - 1, timestamps, end - 1, end, a.len() - 1] {
        assert!(sum_shares(&mut &a[..cut]).is_err(), "accepted {cut} bytes");
    }
    for at in [0, timestamps, end - 1, a.len() - 1] {
        let mut bad = a.clone();
        bad[at] ^= 1;
        assert!(sum_shares(&mut &bad[..]).is_err(), "accepted flip at {at}");
    }
}

#[test]
fn populated_buckets_and_all_zero_quantities() {
    let (mut raw, expected) = wire(b"A", 512);
    for (i, frame) in raw.chunks_exact_mut(38).enumerate() {
        frame[26..34].copy_from_slice(format!("{i:08}").as_bytes());
    }
    let a = archive(&raw);
    let start = HEADER.len() + 24;
    let p = &a[start..start + word(&a[HEADER.len() + 12..])];
    let d = directory(p, 512).unwrap();
    let off = d + 48 + word(&p[d + 36..]) + word(&p[d + 40..]);
    assert!(p[off..off + 32].chunks_exact(4).all(|len| word(len) > 4));
    parity(&a, (expected, 512));
    for frame in raw.chunks_exact_mut(38) {
        frame[22..26].fill(0);
    }
    parity(&archive(&raw), (0, 512));
}

#[test]
fn reject_bad_length_even_with_recomputed_record_checksum() {
    let mut a = archive(&wire(b"A", 128).0);
    let (head, payload) = a[HEADER.len()..].split_at_mut(24);
    let p = &mut payload[..word(&head[12..])];
    let d = directory(p, 128).unwrap();
    let first = d + 48 + word(&p[d + 36..]) + word(&p[d + 40..]);
    p[first..first + 4].copy_from_slice(&u32::MAX.to_le_bytes());
    let checksum = crc(&head[..20], p);
    head[20..].copy_from_slice(&checksum.to_le_bytes());
    assert!(sum_shares(&mut &a[..]).is_err());
}

#[test]
fn range_windows_include_partial_price_history_and_disordered_pages() {
    let (mut raw, _) = wire(b"A", 23_401);
    let n = raw.len() / 38;
    for (i, frame) in raw.chunks_exact_mut(38).enumerate() {
        frame[3..5].copy_from_slice(&((i % 17) as u16).to_be_bytes());
        let t = (i / 4096 * 4096 + 4095 - (i % 4096)) as u64;
        frame[7..13].copy_from_slice(&t.to_be_bytes()[2..]);
        if i % 19 == 0 {
            frame[26..34].copy_from_slice(b"RARE    ");
        }
        frame[34..38].copy_from_slice(&(i as u32).wrapping_mul(0xdeadbeef).to_be_bytes());
    }
    let data = Bytes::from(archive(&raw));
    for symbol in ["TEST", "RARE", "NONE"] {
        for (lo, hi) in [(0,1), (1350,1570), (4095,4097), (8951,12288), (n, n + 4096)] {
            let mut price = Price::new(symbol, &lo.to_string(), &hi.to_string()).unwrap();
            let q = query::Filter {
                symbol: u64::from_be_bytes(price.symbol),
                start: lo as u64,
                end: hi as u64,
                itch: true,
            };
            price.write_all(&raw).unwrap();
            assert_eq!(select(&data, &q).unwrap().answer, price.totals);
        }
    }
}
