// Return complete displayed add orders. Wire bytes are both the lossless
// interchange representation and the boundary of the two-reader benchmark.
use crate::{container::checked::order_blocks, order_parquet, query::Filter};
use serde_json::json;
use std::io::{self, Write};

#[allow(clippy::too_many_arguments)]
pub(crate) fn append(
    out: &mut Vec<u8>,
    ts: u64,
    symbol: u64,
    shares: u32,
    price: u32,
    kind: u8,
    locate: u16,
    tracking: u16,
    order_id: u64,
    mpid: u32,
    side: u8,
) {
    assert!(matches!(kind, b'A' | b'F') && ts < 1 << 48);
    let len = if kind == b'F' { 40 } else { 36 };
    out.reserve(len + 2);
    out.extend_from_slice(&[0, len as u8, kind]);
    out.extend_from_slice(&locate.to_be_bytes());
    out.extend_from_slice(&tracking.to_be_bytes());
    out.extend_from_slice(&ts.to_be_bytes()[2..]);
    out.extend_from_slice(&order_id.to_be_bytes());
    out.push(side);
    out.extend_from_slice(&shares.to_be_bytes());
    out.extend_from_slice(&symbol.to_be_bytes());
    out.extend_from_slice(&price.to_be_bytes());
    if kind == b'F' {
        out.extend_from_slice(&mpid.to_be_bytes());
    }
}

fn clock(s: &str) -> Option<u64> {
    if !s.contains(':') {
        return s.parse().ok();
    }
    let (time, frac) = s.split_once('.').unwrap_or((s, ""));
    if frac.len() > 9 || s.ends_with('.') || !frac.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut parts = time.split(':');
    let mut pair = || {
        let v = parts.next()?;
        (v.len() == 2 && v.bytes().all(|b| b.is_ascii_digit())).then(|| v.parse::<u64>().ok())?
    };
    let (h, m, sec) = (pair()?, pair()?, pair()?);
    if parts.next().is_some() || h > 24 || m >= 60 || sec >= 60 {
        return None;
    }
    let ns = frac.bytes().fold(0u64, |a, v| a * 10 + u64::from(v - b'0'))
        * 10u64.pow(9 - frac.len() as u32);
    let t = (h * 3600 + m * 60 + sec) * 1_000_000_000 + ns;
    (t <= 86_400_000_000_000).then_some(t)
}

pub(crate) fn filter(ticker: &str, start: &str, end: &str) -> Result<Filter, String> {
    if ticker.trim().is_empty()
        || ticker.len() > 8
        || !ticker.bytes().all(|b| b.is_ascii_graphic() || b == b' ')
    {
        return Err("expected 1-8 printable ASCII ticker bytes".into());
    }
    let mut sym = [b' '; 8];
    sym[..ticker.len()].copy_from_slice(ticker.as_bytes());
    let start = clock(start).ok_or("invalid start time")?;
    let end = clock(end).ok_or("invalid end time")?;
    if start >= end || end > 1 << 48 {
        return Err("expected start < end in ITCH timestamp range".into());
    }
    Ok(Filter {
        itch: true,
        symbol: u64::from_be_bytes(sym),
        start,
        end,
    })
}

fn json_lines(mut data: &[u8], out: &mut impl Write) -> io::Result<()> {
    while !data.is_empty() {
        let (f, rest) = data.split_at(data[1] as usize + 2);
        data = rest;
        let be = |s: &[u8]| s.iter().fold(0u64, |n, b| n << 8 | u64::from(*b));
        let symbol = std::str::from_utf8(&f[26..34]).expect("matched ASCII ticker");
        let mpid = if f[2] == b'F' {
            Some(std::str::from_utf8(&f[38..42]).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid MPID text, use --itch for original bytes",
                )
            })?)
        } else {
            None
        };
        serde_json::to_writer(
            &mut *out,
            &json!({
                "type":char::from(f[2]),"timestamp_ns":be(&f[7..13]),"symbol":symbol.trim_end_matches(' '),
                "locate":be(&f[3..5]),"tracking":be(&f[5..7]),"order_id":be(&f[13..21]).to_string(),
                "side":char::from(f[21]),"shares":be(&f[22..26]),"price_1e4":be(&f[34..38]),"mpid":mpid
            }),
        )?;
        out.write_all(b"\n")?;
    }
    Ok(())
}

pub(crate) fn execute(a: &[String]) -> Result<(), String> {
    if a[1] == "order-trial" && a.len() == 8 {
        let q = filter(&a[4], &a[5], &a[6])?;
        let (result, mut timing) = crate::measure(|| {
            let mut out = Vec::new();
            let requested = match a[2].as_str() {
                "bace" => order_blocks::select(&a[3], &q, &mut out).map_err(|e| e.to_string()),
                "parquet" => order_parquet::select(&a[3], &q, &mut out),
                _ => Err("unknown reader".to_string()),
            }?;
            Ok::<_, String>((out, requested))
        });
        let (out, requested) = result?;
        // Independent raw reference file is read only AFTER the end gate.
        if std::fs::read(&a[7]).map_err(|e| e.to_string())? != out {
            return Err("selected order bytes differ from source".into());
        }
        timing["requested_B"] = json!(requested);
        timing["output_B"] = json!(out.len());
        timing["exact"] = json!(true);
        println!("{timing}");
        return Ok(());
    }
    if a[1] != "orders" || !(a.len() == 6 || (a.len() == 7 && a[6] == "--itch")) {
        return Err("orders FILE TICKER START END [--itch]".into());
    }
    let q = filter(&a[3], &a[4], &a[5])?;
    let mut data = Vec::new();
    order_blocks::select(&a[2], &q, &mut data).map_err(|e| e.to_string())?;
    let mut stdout = io::BufWriter::new(io::stdout().lock());
    let result = if a.len() == 7 {
        stdout.write_all(&data)
    } else {
        json_lines(&data, &mut stdout)
    };
    result
        .and_then(|_| stdout.flush())
        .map_err(|e| e.to_string())
}

pub(crate) fn command(a: &[String]) {
    if let Err(e) =
        std::panic::catch_unwind(|| execute(a)).unwrap_or_else(|_| Err("invalid order data".into()))
    {
        eprintln!("BACE orders failed: {e}");
        std::process::exit(1);
    }
}

#[test]
fn clock_boundaries() {
    assert_eq!(clock("09:30:00.000000001"), Some(34200000000001));
    assert_eq!(clock("09:30:00.5"), Some(34200500000000));
    assert_eq!(clock("24:00:00"), Some(86400000000000));
    for bad in [
        "02:70:00",
        "24:00:01",
        "01:01:01.1234567890",
        "04:12:32.",
        "00:00:00:00",
        "-1",
    ] {
        assert_eq!(clock(bad), None);
    }
}
