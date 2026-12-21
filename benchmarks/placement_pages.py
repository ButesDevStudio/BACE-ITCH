"""Count 16 KiB file pages independently of the Rust planner. Use verified AP1 files."""
import argparse
import json
from pathlib import Path
import struct

from summarize_latency import check

PAGE = 16_384


def pages(at, length):
    return set(range(at // PAGE, (at + length + PAGE - 1) // PAGE)) if length else set()


def footprint(path, *, reference=None, budgets=None):
    """Compare the chosen layout with one that always puts quantities first."""
    size = path.stat().st_size
    with path.open('rb') as file:
        def read(at, fmt):
            file.seek(at)
            return struct.unpack(fmt, file.read(struct.calcsize(fmt)))

        magic, length, n, _ = read(size-24, '<8sQII')
        check(magic == b'BTIME027' and length == size, 'expected checked AP1 segment')
        start = size - 48 - ((n+31)//32)*20 - n*144
        check(start > 12, 'bad index length')
        planned = pages(0, 12) | pages(start, size-start)
        first = planned.copy()
        original = planned.copy()
        modes = [0, 0, 0]
        map_crossings = 0
        total_qty = 0
        more = fewer = lookup_total = 0
        for i in range(n):
            pos, rows, ts, index, extent = read(start + 24 + 144*i + 16, '<QIIII')
            if rows < 8:
                for bucket in (planned, first, original):
                    bucket.update(pages(pos - 24, ts + 24))
                continue
            check(extent >> 31 and index >= 32, 'missing placement data')
            base = pos + ts + index + 32
            codes = read(base-64, '<8I')
            sizes = read(base-32, '<8I')
            check(ts + index + 32 + sum(sizes) + 57 <= (extent & 0x7fffffff), 'bad extent')
            shared = pages(pos+ts, index+32)
            planned.update(shared)
            first.update(shared)
            original.update(pages(pos+ts+32, index+sum(sizes)))
            map_crossings += int(shared != pages(pos+ts+32, index))
            moved = sum(c & 0x3fffffff for c in codes if c >> 30 == 2)
            regular, early, cursor = base, base, base + moved
            costs = []
            ends = []
            for lane, (code, width) in enumerate(zip(codes, sizes, strict=True)):
                mode, length = code >> 30, code & 0x3fffffff
                check(mode < 3 and width >= length, 'invalid placement')
                pos_q = (cursor, cursor+width-length, early)[mode]
                rest = cursor + length if mode == 0 else cursor
                actual = pages(rest, width-length) | pages(pos_q, length)
                costs.append(len(shared | actual))
                ends.append(max(actual | shared))
                if reference is None:
                    check(actual <= shared | pages(regular, width), 'extra ticker bucket page')
                else:
                    info = reference[base]
                    check(info['widths'] == sizes and info['lengths'][lane] == length,
                          'bucket widths changed')
                    delta = costs[-1] - info['cost'][lane]
                    more += int(delta > 0)
                    fewer += int(delta < 0)
                    hint_stop = (base + (lane + 1)*PAGE - 1)//PAGE
                    check(delta <= 1 and ends[-1] <= max(hint_stop, info['ends'][lane]),
                          'per-bucket placement cost exceeded')
                if length:
                    check(length > 4, 'short quantity')
                    modes[mode] += 1
                    total_qty += length - 4
                    first.update(pages(regular, length))
                    planned.update(pages(pos_q, length))
                if mode == 2:
                    check(pages(early, length) <= shared, 'moved stream exceeds map page')
                    early += length
                regular += width
                cursor += width - (length if mode == 2 else 0)
            if budgets is not None:
                budgets[base] = dict(widths=sizes, lengths=[c & 0x3fffffff for c in codes],
                                     cost=costs, ends=ends)
            if reference is not None:
                check(sum(costs) <= sum(reference[base]['cost']), 'block page budget exceeded')
            lookup_total += sum(costs)
            check(cursor == regular and early == base + moved, 'bad placement extent')
    result = dict(archive_bytes=size, blocks=n, page_size=PAGE, quantity_payload_bytes=total_qty,
                left=modes[0], right=modes[1], map_page=modes[2],
                map_page_crossings=map_crossings, original_pages=len(original),
                always_left_pages=len(first), placed_pages=len(planned))
    if reference is not None:
        result.update(more=more, fewer=fewer, lookup_pages=lookup_total,
                      prior_lookup_pages=sum(sum(b['cost']) for b in reference.values()))
    return result


def paired_footprint(prior, new):
    budgets = {}
    old = footprint(prior, budgets=budgets)
    candidate = footprint(new, reference=budgets)
    check(old['quantity_payload_bytes'] == candidate['quantity_payload_bytes'] and
          old['blocks'] == candidate['blocks'] and old['archive_bytes'] == candidate['archive_bytes'],
          'size drift')
    return dict(current=old, candidate=candidate)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('work', type=Path)
    parser.add_argument('--paired', action='store_true')
    args = parser.parse_args()
    root = args.work
    result = {y: (paired_footprint(root/y/'prior.bace', root/y/'placed.bace') if args.paired
                  else footprint(root/y/'placed.bace')) for y in ('2019', '2021')}
    with (root/'footprint.json').open('x') as f:
        print(json.dumps(result, indent=2), file=f)
