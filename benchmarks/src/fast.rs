// Fixed ITCH variant layout for the non-query fields. No secondary archive,
// transformed buffer or alternate candidate is constructed here.
use super::*;
use pco::{DeltaSpec, ModeSpec};

fn stream<T>(x: &[T], j: usize, out: &mut Vec<u8>)
where
    T: pco::data_types::Number + bytemuck::Pod,
{
    // Bytewise OR is exact for the four unsigned types used here. Chunked
    // reductions allow vectorization on empty slots and early exit on live ones.
    let bytes: &[u8] = bytemuck::cast_slice(x);
    if bytes
        .chunks(256)
        .all(|chunk| chunk.iter().fold(0u8, |acc, &v| acc | v) == 0)
    {
        out.push(11);
        return;
    }
    let cfg = ChunkConfig::default()
        .with_enable_8_bit(true)
        .with_compression_level(8)
        .with_mode_spec(ModeSpec::Classic)
        .with_delta_spec(if j == 7 {
            // word0 mixes fresh order IDs with references to earlier orders.
            // Lookback can refer beyond the immediately preceding event.
            DeltaSpec::TryLookback
        } else {
            // Tracking, optional variant slots and side codes have long zero
            // runs or tiny alphabets. Differencing creates extra transitions.
            DeltaSpec::NoOp
        });
    out.push(0);

    #[cfg(feature = "ingest-trace")]
    let _guard_pco = crate::ingest_trace::enter(crate::ingest_trace::Stage::Pco);
    simple_compress_into(x, &cfg, out).unwrap();
}

pub fn write(b: &RecordBatch, j: usize, out: &mut Vec<u8>) {
    let col = b.column(j);
    assert_eq!(col.null_count(), 0);
    macro_rules! emit {
        ($ty:ty) => {
            stream(
                col.as_any()
                    .downcast_ref::<$ty>()
                    .unwrap()
                    .values()
                    .as_ref(),
                j,
                out,
            )
        };
    }
    match j {
        6 => emit!(UInt16Array),
        7..=10 => emit!(UInt64Array),
        11..=14 => emit!(UInt32Array),
        15..=20 => emit!(UInt8Array),
        _ => panic!("expected ITCH non-query column"),
    }
}
