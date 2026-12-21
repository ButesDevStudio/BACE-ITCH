// Verify actual file offsets requested by the codec, not only aggregate counters.
// This does not make any claim about the filesystem's physical read-ahead.
use super::*;
use parquet::{
    errors::Result as PResult,
    file::reader::{ChunkReader, Length},
};
use std::{
    io::{self, Read, Write},
    os::unix::fs::FileExt,
    sync::Mutex,
};

#[derive(Clone)]
struct Recorder {
    file: Arc<File>,
    offset: u64,
    reads: Arc<Mutex<Vec<(u64, usize)>>>,
}
impl Recorder {
    fn new(bytes: &[u8]) -> Self {
        use std::os::unix::fs::OpenOptionsExt;
        let path = std::env::temp_dir().join(format!(
            "bace-skip-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let mut file = File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .unwrap();
        std::fs::remove_file(path).unwrap();
        file.write_all(bytes).unwrap();
        Self {
            file: Arc::new(file),
            offset: 0,
            reads: Default::default(),
        }
    }
}
impl Length for Recorder {
    fn len(&self) -> u64 {
        self.file.metadata().unwrap().len()
    }
}
impl Read for Recorder {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.file.read_at(buf, self.offset)?;
        if n != 0 {
            self.reads.lock().unwrap().push((self.offset, n));
        }
        self.offset += n as u64;
        Ok(n)
    }
}
impl ChunkReader for Recorder {
    type T = Self;
    fn get_read(&self, start: u64) -> PResult<Self> {
        Ok(Self {
            offset: start,
            ..self.clone()
        })
    }
    fn get_bytes(&self, start: u64, len: usize) -> PResult<Bytes> {
        let mut v = vec![0; len];
        self.get_read(start)?.read_exact(&mut v)?;
        Ok(v.into())
    }
}

const N: usize = 96;
const NAME: &[u8; 8] = b"AAAA    ";
fn stamp(g: usize, i: usize) -> u64 {
    // Duplicated exclusive end, then a late in-window tick.
    let t = match i {
        49 | 50 => 50,
        51 => 48,
        _ => i,
    };
    (1000 * g + t) as u64
}
fn itch_data() -> Vec<RecordBatch> {
    let mut wire = vec![];
    for g in 0..4 {
        for i in 0..N {
            // Groups force both predictors, symbol only, price only, neither.
            // Locate 1 and 32769 collide in the wrapped 16-bit price state.
            let locate: u16 = match g {
                0 if (32..64).contains(&i) => 32769,
                3 => i as u16 + 1,
                _ => 1,
            };
            let side = if i % 2 == 0 { b'B' } else { b'S' };
            let price: u32 = if g == 1 {
                if i % 4 < 2 {
                    1
                } else {
                    1_000_000
                }
            } else if locate == 32769 {
                2_000_000
            } else {
                1_000_000 + i as u32 % 2
            };
            // Deliberately adversarial symbol changes with a fixed locate.
            let ticker = if g == 2 && i % 2 != 0 {
                b"ZZZZ    "
            } else {
                NAME
            };
            let attributed = i % 3 == 0;
            wire.extend(if attributed {
                [0, 40, b'F']
            } else {
                [0, 36, b'A']
            });
            wire.extend(locate.to_be_bytes());
            wire.extend([0, 0]);
            wire.extend(&stamp(g, i).to_be_bytes()[2..]);
            wire.extend(((g * N + i) as u64).to_be_bytes());
            wire.push(side);
            wire.extend(100u32.to_be_bytes());
            wire.extend(ticker);
            wire.extend(price.to_be_bytes());
            if attributed {
                wire.extend(b"ABCD");
            }
        }
    }
    input::batches(&wire, "itch", N)
}
fn quotes() -> Vec<RecordBatch> {
    let mut csv = String::from(
        "exchange,symbol,timestamp,local_timestamp,ask_amount,ask_price,bid_price,bid_amount\n",
    );
    for g in 0..4 {
        for i in 0..N {
            let t = stamp(g, i);
            csv.push_str(&format!("v,BTCUSD,{t},{},2,101,100,3\n", t + 10));
        }
    }
    input::batches(csv.as_bytes(), "quotes", N)
}

fn check(input: &[RecordBatch], itch: bool) {
    let width = if itch { 21 } else { 8 };
    let projected = if itch { 5 } else { 4 };
    let symbol = u64::from_be_bytes(if itch { *NAME } else { *b"BTCUSD\0\0" });
    assert_eq!(input.len(), 4);
    for name in ["raw-pco8", "narrow-pco8"] {
        let narrow = name == "narrow-pco8";
        let bytes = codec::encode(input, name);
        let full = codec::read(Bytes::copy_from_slice(&bytes), None);
        assert_eq!(full.as_slice(), input);
        let u32_at = |i: usize| u32::from_le_bytes(bytes[i..i + 4].try_into().unwrap()) as usize;
        assert_eq!(&bytes[..8], b"BCOL0001");
        assert_eq!(bytes[8], if narrow { 6 } else { 1 });
        let meta = u32_at(10);
        assert_eq!(u32_at(14), 4);
        let stride = 36 + 4 * width;
        let dir = 18 + meta;
        let mut at = dir + 4 * stride;
        let mut ranges = vec![];
        for g in 0..4 {
            let mut group = vec![];
            for j in 0..width {
                let len = u32_at(dir + g * stride + 36 + j * 4);
                if itch && narrow && (j == 1 || j == 3) {
                    let tag = match (g, j) {
                        (0 | 1, 1) => 23,
                        (0 | 2, 3) => 24,
                        _ => 0,
                    };
                    assert_eq!(bytes[at], tag, "block {g}, field {j}");
                }
                group.push((at as u64, len));
                at += len;
            }
            ranges.push(group);
        }
        assert_eq!(at, bytes.len());
        for (start, end, key, groups) in [
            (10, 50, symbol, vec![0]),
            (1010, 1050, symbol, vec![1]),
            (2010, 2050, symbol, vec![2]),
            (3010, 3050, symbol, vec![3]),
            (1090, 2050, symbol, vec![1, 2]),
            (100, 900, symbol, vec![]),
            (0, 4000, 0, vec![]),
        ] {
            let filter = query::Filter {
                itch,
                symbol: key,
                start,
                end,
            };
            let reader = Recorder::new(&bytes);
            let got = codec::read(reader.clone(), Some(&filter));
            let mut expected = vec![(0, 18), (18, meta), (dir as u64, 4 * stride)];
            let mut view = vec![];
            for g in groups {
                expected.extend_from_slice(&ranges[g][..projected]);
                if narrow && itch && g != 3 {
                    expected.push(ranges[g][5]);
                }
                if narrow && itch && matches!(g, 0 | 2) {
                    expected.push(ranges[g][15]);
                }
                let b = full[g]
                    .project(&(0..projected).collect::<Vec<_>>())
                    .unwrap();
                // Retain prefix before start for state. The last hit before
                // exclusive end 50 is at index 51, after two excluded ticks.
                let len = if itch && end == 1000 * g as u64 + 50 {
                    52
                } else {
                    N
                };
                view.push(b.slice(0, len));
            }
            let mut actual = reader.reads.lock().unwrap().clone();
            actual.sort_unstable();
            expected.sort_unstable();
            assert_eq!(actual, expected, "{name} [{start},{end})");
            assert_eq!(got, view);
            assert_eq!(filter.compute(&got), filter.compute(&full));
        }
    }
}
#[test]
fn quote_projection_ranges() {
    check(&quotes(), false)
}
#[test]
fn itch_projection_ranges() {
    check(&itch_data(), true)
}

#[test]
fn grouped_and_indexed_itch_reads() {
    let data = itch_data();
    let mut lane_size = None;
    for name in [
        "raw-pco8",
        "variant-pco8",
        "lanes-pco8",
        "indexed-pco8",
        "compact-pco8",
    ] {
        let bytes = codec::encode(&data, name);
        let bucketed = matches!(bytes[8], 8..=10);
        if bucketed {
            assert_eq!(lanes::read(Bytes::copy_from_slice(&bytes), None).0, data);
            if bytes[8] == 8 {
                lane_size = Some(bytes.len())
            } else if bytes[8] == 9 {
                assert_eq!(Some(bytes.len() - 32 * data.len()), lane_size);
            }
        }
        for (start, end, ticker, matched) in [
            (10, 50, *NAME, 1),
            (1090, 2050, *NAME, 2),
            (2010, 2050, *b"ZZZZ    ", 1),
            (2010, 2050, *b"NONE    ", 1),
            (100, 900, *NAME, 0),
        ] {
            let q = query::Filter {
                itch: true,
                symbol: u64::from_be_bytes(ticker),
                start,
                end,
            };
            let f = Recorder::new(&bytes);
            let selected = if bucketed {
                lanes::read(f.clone(), Some(&q)).0
            } else {
                cluster::original(f.clone(), &q, &mut 0)
            };
            assert_eq!(q.compute(&selected), q.compute(&data), "{name} at {start}");
            let calls = f.reads.lock().unwrap();
            let meta = 18
                + u32::from_le_bytes(bytes[10..14].try_into().unwrap()) as usize
                + 120 * data.len();
            let n = calls.iter().filter(|(off, _)| *off >= meta as u64).count();
            let per_group = if matches!(bytes[8], 6 | 9 | 10) { 2 } else { 1 };
            assert_eq!(n, matched * per_group, "{name} at {start}");
        }
    }
}

#[test]
fn exact_time_fences() {
    let data = itch_data();
    let b = Bytes::from(codec::encode(&data, "fence-pco8"));
    assert_eq!(lanes::read(b.clone(), None).0, data);
    for symbol in [*NAME, *b"ZZZZ    ", *b"NONE    "] {
        for (start, end) in [
            (0, 4000),
            (10, 50),
            (48, 49),
            (50, 51),
            (50, 50),
            (500, 700),
            (1090, 2050),
            (2010, 2050),
        ] {
            let q = query::Filter {
                itch: true,
                symbol: u64::from_be_bytes(symbol),
                start,
                end,
            };
            let result = lanes::fence::select(b.clone(), &q);
            assert_eq!(result.answer, q.compute(&data));
            if start == 0 {
                assert_eq!(result.fallback, 0);
            }
            if symbol == *NAME && start == 10 {
                assert_eq!(result.fallback, 1);
            }
        }
    }
}

#[test]
fn fused_baseline_and_compact_match_filter() {
    let data = itch_data();
    let direct = Bytes::from(codec::encode(&data, "raw-pco8"));
    let compact = Bytes::from(codec::encode(&data, "compact-pco8"));
    for &(start, end) in &[
        (0, 5000),
        (48, 49),
        (10, 50),
        (1010, 2050),
        (2020, 2060),
        (999, 999),
    ] {
        for ticker in [*NAME, *b"ZZZZ    ", *b"EMPTY   "] {
            let q = query::Filter {
                itch: true,
                symbol: u64::from_be_bytes(ticker),
                start,
                end,
            };
            assert_eq!(
                lanes::fence::aggregate::<1, _>(direct.clone(), &q).answer,
                q.compute(&data)
            );
            assert_eq!(
                lanes::fence::aggregate::<10, _>(compact.clone(), &q).answer,
                q.compute(&data)
            );
        }
    }
}
#[test]
fn stage_isolation() {
    let data = itch_data();
    for (name, stage) in [
        ("pages", 12),
        ("fast", 13),
        ("slim", 14),
        ("combined", 15),
        ("ungrouped", 16),
        ("nopredict", 17),
        ("dense", 18),
        ("state", 19),
        ("shadow", 22),
        ("clock", 23),
        ("splitid", 24),
        ("link", 25),
        ("fusion", 26),
    ] {
        let b = Bytes::from(codec::encode(&data, &format!("{name}-pco8")));
        assert_eq!(lanes::read(b.clone(), None).0, data, "{name}");
        for (start, end) in [(0, 4000), (48, 49), (50, 51), (1010, 2050), (2000, 2096)] {
            for symbol in [u64::from_be_bytes(*NAME), u64::MAX] {
                let q = query::Filter {
                    itch: true,
                    start,
                    end,
                    symbol,
                };
                macro_rules! run {
                    ($n:literal) => {
                        lanes::fence::aggregate::<$n, _>(b.clone(), &q)
                    };
                }
                let got = match stage {
                    12 => run!(12),
                    13 => run!(13),
                    14 => run!(14),
                    15 => run!(15),
                    16 => run!(16),
                    17 => run!(17),
                    18 => run!(18),
                    19 => run!(19),
                    22 => run!(22),
                    23 => run!(23),
                    24 => run!(24),
                    25 => run!(25),
                    26 => run!(26),
                    _ => unreachable!(),
                };
                assert_eq!(got.answer, q.compute(&data), "{name}");
            }
        }
    }
}
#[test]
fn pages_extremes_and_short_tail() {
    for n in [1, 127, 128, 4096, 4097, 65536] {
        let t = (0..n)
            .map(|i| [1, u64::MAX, 0, i as u64][i % 4])
            .collect::<Vec<_>>();
        let (mut out, mut idx) = (vec![], vec![]);
        lanes::pages::write(&t, &mut out, &mut idx);
        assert_eq!(t, lanes::pages::restore(&out, &idx, n));
    }
}
