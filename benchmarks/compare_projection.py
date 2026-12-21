"""Single-worker 0.1.1 / 0.2.0 / Parquet 262K comparison on macOS."""
import argparse
import itertools
import json
import os
from pathlib import Path
import random
import subprocess
import time

from preflight import dataset, fingerprint, gate, invoke, prepare, require, save, timed_query
from raw_shares import raw_shares

READERS = ('v011', 'v020', 'pq262')
ORDERS = tuple(itertools.permutations(READERS))
MODES = ('cold', 'warm')


def parity(old, new, source, year, work, paths):
    """Require deterministic writer equivalence and decoding of the frozen file."""
    proof = json.loads((work/'verified.json').read_text())
    info, _ = dataset(source, year)
    lo, hi, n = info['start_byte'], info['end_byte'], info['rows']
    require(proof['source_sha256'] == info['sha256'] and proof['rows'] == n and
            proof['executable'] == fingerprint(old), 'wrong input or reference')
    for k, path in paths.items():
        require(fingerprint(path) == proof['readers'][k]['sha256'], 'archive changed')
    target = work/'projected-writer.bace'
    v = invoke(new, 'v1-convert', source, target, lo, hi, workers=4)
    require(v['source_compared'] and v['messages'] == n and v['source_bytes'] == hi-lo,
            'new writer lost source bytes')
    subprocess.run(['cmp', '-s', target, paths['original']], check=True)
    r = invoke(new, 'v1-scan', paths['original'], 4, source, lo, hi)
    require(r['wire_verified'] and r['rows'] == n, 'new reader lost source bytes')
    save(work/'parity.json', dict(rows=n, wire_checked=hi-lo, writer_identical=True,
         executable=fingerprint(new), archive_sha256=fingerprint(target)))
    target.unlink()  # Only the byte-identical temporary file we just created.


def place_and_verify(new, source, year, work, paths):
    """Rearrange an existing archive, then compare all event bytes to the ITCH source."""
    info, _ = dataset(source, year)
    lo, hi, n = info['start_byte'], info['end_byte'], info['rows']
    dst = work/'placed.bace'
    r = invoke(new, 'v1-place', paths['original'], dst)
    require(dst.stat().st_size == paths['original'].stat().st_size, 'archive size changed')
    sha = fingerprint(dst)
    save(work/'place.json', dict(bytes=dst.stat().st_size, seconds=r['placement_ns']/1e9,
                                sha256=sha, writer=fingerprint(new)))
    scan = invoke(new, 'v1-scan', dst, 4, source, lo, hi)
    require(scan['wire_verified'] and scan['rows'] == n, 'placed source mismatch')
    save(work/'parity.json', dict(rows=n, wire_checked=hi-lo, writer_identical=False,
                                 same_size=True, executable=fingerprint(new), archive_sha256=sha))
    return dst


def trials(year, mode, sets):
    rng = random.Random(int(year)*10 + (mode == 'warm'))
    runs = []
    for group, windows in sets.items():
        for idx in range(len(windows)):
            offset = rng.randrange(6)
            for rep in range(12):
                runs.append((group, idx, rep, ORDERS[(rep + offset) % 6]))
    rng.shuffle(runs)
    return runs


def benchmark(old, new, year, work, paths, sets, total, rows, *, ranges=False, placed=None):
    proof = json.loads((work/'verified.json').read_text())
    match = json.loads((work/'parity.json').read_text())
    require(rows == proof['rows'] == match['rows'] and
            match['wire_checked'] == proof['source_bytes'] and
            match['executable'] == fingerprint(new) and proof['executable'] == fingerprint(old),
            'verification mismatch')
    if placed is None:
        require(match['writer_identical'] and match['archive_sha256'] ==
                proof['readers']['original']['sha256'], 'writer mismatch')
    else:
        placement = json.loads((work/'place.json').read_text())
        require(not ranges and match['same_size'] and not match['writer_identical'] and
                placement['sha256'] == match['archive_sha256'] == fingerprint(placed) and
                placement['writer'] == match['executable'] and
                placed.stat().st_size == placement['bytes'] == proof['readers']['original']['bytes'],
                'placement mismatch')
    require(len(sets['frozen']) == 24 and len(sets['AAPL']) == 16, 'window count')
    bins = {'v011': old, 'v020': new, 'pq262': old}
    keys = {'v011': 'original', 'v020': 'original', 'pq262': 'pq262'}
    commands = {'v011': ['v1-sum'], 'v020': ['v1-sum-projected'], 'pq262': ['tuned', 'sum']}
    labels = dict(zip(READERS, ('current', 'ranges', 'pq262') if ranges else READERS))
    if ranges:
        commands.update(v011=['v1-sum-projected'], v020=['v1-sum-range-timed'])
    inputs = dict.fromkeys(READERS, paths)
    if placed is not None:
        inputs['v020'] = dict(original=placed)
        labels.update(v011='current', v020='placed')
        commands.update(v011=['v1-sum-range-timed'], v020=['v1-sum-range-timed'])
    with (work/'trials.jsonl').open('x') as out:
        def log(**data):
            data["reader"] = labels[data["reader"]]
            print(json.dumps(dict(year=year, **data), allow_nan=False), file=out, flush=True)
        for mode in MODES:
            for rep in range(6):
                for pos, reader in enumerate(ORDERS[(rep+int(year)) % 6]):
                    path = inputs[reader][keys[reader]]
                    r, state = gate(bins[reader], [*commands[reader], path], path, mode)
                    require((r['sum'], r['rows']) == (str(total), rows), 'raw sum mismatch')
                    log(cache=mode, group='sum', idx=0, reader=reader, rep=rep, pos=pos,
                        ns=round(r['wall_s']*1e9), rss_B=r['hwm_after'], rows=rows,
                        user_s=r['user_s'], sys_s=r['sys_s'], exact=True, **state)
            print(time.ctime(), year, mode, '18 scans verified', flush=True)
        for mode in MODES:
            for group, idx, rep, order in trials(year, mode, sets):
                bace = {}
                for pos, reader in enumerate(order):
                    r = timed_query(bins[reader], inputs[reader], keys[reader], sets[group][idx], mode)
                    if keys[reader] == 'original':
                        bace[reader] = (r['requested_B'], r['blocks'])
                    log(cache=mode, group=group, idx=idx, reader=reader, rep=rep, pos=pos, **r)
                before, blocks = bace['v011']
                # The AP1 map carries 32 extra bytes per time block on these sessions.
                overhead = 32 * blocks if placed is not None else 0
                require(bace['v020'] == (before + overhead, blocks), 'lookup read set changed')
            print(time.ctime(), year, mode, '1440 lookups verified', flush=True)
    if placed is not None:
        require(match['archive_sha256'] == fingerprint(placed), 'placement changed')
    for k, path in paths.items():
        require(proof['readers'][k]['sha256'] == fingerprint(path), 'archive changed')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    profile = p.add_mutually_exclusive_group()
    profile.add_argument('--placed', action='store_true',
                         help='compare 0ed1760 and AP1 on separate lossless archives')
    profile.add_argument('--ranges', action='store_true',
                   help='compare strict 0.2.0 at c5d0409 with the indexed order-bucket reader')
    p.add_argument('old', type=Path, help='0.1.1, c5d0409 with --ranges, or 0ed1760 with --placed')
    p.add_argument('new', type=Path, help='0.2.0 binary')
    p.add_argument('work', type=Path, help='new, private scratch directory')
    p.add_argument('itch2019', type=Path)
    p.add_argument('itch2021', type=Path)
    args = p.parse_args()
    os.umask(0o077)
    args.work.mkdir()
    old, new = args.old.resolve(), args.new.resolve()
    for year, source in [('2019', args.itch2019), ('2021', args.itch2021)]:
        work = args.work/year
        work.mkdir()
        info, _ = dataset(source, year)
        lo, hi, n = info['start_byte'], info['end_byte'], info['rows']
        paths = dict(original=work/'original.bace', pq262=work/'market.parquet')
        invoke(old, 'v1-convert', source, paths['original'], lo, hi, workers=4)
        gate(old, ['tuned', 'pack', paths['pq262'], 262144, 'bss', source, lo, hi, n])
        _, sets, _ = prepare(old, source, year, work, paths)
        total, rows = raw_shares(source, lo, hi)
        placed = None
        if args.placed:
            placed = place_and_verify(new, source, year, work, paths)
        else:
            parity(old, new, source, year, work, paths)
        benchmark(old, new, year, work, paths, sets, total, rows, ranges=args.ranges, placed=placed)


if __name__ == '__main__':
    main()
