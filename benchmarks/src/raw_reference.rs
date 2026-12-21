// The named workload has disjoint time windows. Build answer triplets from
// source frames, outside the measured code and independent of both readers.
use super::*;
use std::io::{BufReader, Read, Seek, SeekFrom};

pub fn run(args: &[String]) {
    let lo: u64 = args[3].parse().unwrap();
    let hi: u64 = args[4].parse().unwrap();
    let specs: Vec<serde_json::Value> = serde_json::from_str(&args[5]).unwrap();
    let mut windows = specs
        .iter()
        .map(|q| {
            (
                q["start"].as_u64().unwrap(),
                q["end"].as_u64().unwrap(),
                q["symbol"].as_u64().unwrap(),
                [0u128; 3],
            )
        })
        .collect::<Vec<_>>();
    assert!(
        windows.iter().all(|w| w.0 < w.1) && windows.windows(2).all(|pair| pair[0].1 <= pair[1].0)
    );
    let mut f = File::open(&args[2]).unwrap();
    assert!(lo < hi && hi <= f.metadata().unwrap().len());
    f.seek(SeekFrom::Start(lo)).unwrap();
    let mut r = BufReader::with_capacity(1024 * 1024, f.take(hi - lo));
    let mut pos = lo;
    let mut rows = 0u64;
    let mut msg = [0u8; 255];
    while pos < hi {
        let mut h = [0u8; 2];
        r.read_exact(&mut h).unwrap();
        assert_eq!(h[0], 0);
        let n = h[1] as usize;
        r.read_exact(&mut msg[..n]).unwrap();
        assert!(n >= 12 && container::wire::valid(h[1], msg[0]));
        rows += 1;
        pos += 2 + n as u64;
        if !matches!(msg[0], b'A' | b'F') {
            continue;
        }
        let ts = u64::from_be_bytes([0, 0, msg[5], msg[6], msg[7], msg[8], msg[9], msg[10]]);
        let j = windows.partition_point(|w| w.1 <= ts);
        if let Some((start, _, symbol, total)) = windows.get_mut(j) {
            if ts >= *start && msg[24..32] == symbol.to_be_bytes() {
                let qty = u32::from_be_bytes(msg[20..24].try_into().unwrap()) as u128;
                let price = u32::from_be_bytes(msg[32..36].try_into().unwrap()) as u128;
                total[0] += qty * price;
                total[1] += qty * 10_000;
                total[2] += 1;
            }
        }
    }
    assert_eq!(hi, pos);
    let answers = windows
        .into_iter()
        .map(|w| w.3.map(|x| x.to_string()))
        .collect::<Vec<_>>();
    println!("{}", json!({"rows":rows,"answers":answers}));
}
