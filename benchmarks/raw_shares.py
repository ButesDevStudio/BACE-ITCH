"""Independent ITCH 5.0 reference for the add_shares aggregate."""

from pathlib import Path
from struct import Struct

# Payload lengths exclude the two-byte big-endian length prefix.
_LENGTHS = {
    'S': 12, 'R': 39, 'H': 25, 'Y': 20, 'L': 26, 'V': 35, 'W': 12,
    'K': 28, 'J': 35, 'h': 21, 'A': 36, 'F': 40, 'E': 31, 'C': 36,
    'X': 23, 'D': 19, 'U': 35, 'P': 44, 'Q': 40, 'B': 19, 'I': 50, 'N': 20,
}
_BY_KIND = bytes(_LENGTHS.get(chr(code), 0) for code in range(256))
_CHUNK = 4 << 20


def raw_shares(source: Path, lo: int, hi: int) -> tuple[int, int]:
    """Return (total shares in A/F orders, all messages) for exact bytes [lo, hi)."""
    total = rows = 0
    unpack_shares = Struct('>I').unpack_from
    lengths = _BY_KIND
    with source.open('rb') as f:
        if not 0 <= lo < hi <= f.seek(0, 2):
            raise ValueError('Expected a nonempty ITCH byte range within the source')
        f.seek(lo)
        cursor, tail = lo, b''
        while cursor < hi:
            chunk = f.read(min(_CHUNK, hi - cursor))
            if not chunk:
                raise ValueError(f'Unexpected EOF at byte {cursor}')
            base = cursor - len(tail)
            cursor += len(chunk)
            data = tail + chunk
            pos, end = 0, len(data)
            while pos + 3 <= end:
                kind = data[pos + 2]
                size = lengths[kind]
                if not size or data[pos] or data[pos + 1] != size:
                    raise ValueError(f'Invalid ITCH type or length at byte {base + pos}')
                after = pos + 2 + size
                if after > end:
                    break
                if kind == 65 or kind == 70:  # A or F, shares at payload offset 20
                    total += unpack_shares(data, pos + 22)[0]
                rows += 1
                pos = after
            tail = data[pos:]  # At most one incomplete frame, up to 51 bytes.
        if tail:
            raise ValueError(f'Incomplete ITCH frame at byte {hi - len(tail)}')
    return total, rows
