// Shared by the numeric store and the columnar benchmark. The caller
// supplies the maximum bit width and handles its own framing.
#[inline]
pub(crate) fn append<T: Copy + Into<u64>>(values: &[T], width: u32, out: &mut Vec<u8>) {
    let mut bits = 0u128;
    let mut count = 0;
    for &d in values {
        bits |= (d.into() as u128) << count;
        count += width;
        if count >= 64 {
            out.extend_from_slice(&(bits as u64).to_le_bytes());
            bits >>= 64;
            count -= 64;
        }
    }
    out.extend_from_slice(&bits.to_le_bytes()[..count.div_ceil(8) as usize]);
}
