"""Interleave two AP1 readers and Parquet 262K on the same macOS host."""
import argparse
import json
import os
import random
from pathlib import Path
import time

from compare_projection import MODES, ORDERS, READERS, place_and_verify, trials
from preflight import dataset, fingerprint, gate, invoke, prepare, require, timed_query
from raw_shares import raw_shares


def check_inputs(old, new, year, work, paths, rows, placed):
    """Bind each timed file to its own source comparison, before and after timing."""
    spec = json.loads(Path(__file__).with_name('sessions.json').read_bytes())[year]
    proof = json.loads((work/'verified.json').read_bytes())
    match = json.loads((work/'parity.json').read_bytes())
    placement = json.loads((work/'place.json').read_bytes())
    n = spec['to'] - spec['from']
    require(rows == spec['rows'] == proof['rows'] == match['rows'] and
            proof['source_sha256'] == spec['sha256'] and
            n == proof['source_bytes'] == match['wire_checked'], 'wrong session')
    require(proof['executable'] == fingerprint(old) and
            placement['writer'] == match['executable'] == fingerprint(new),
            'wrong executable')
    for key in ('original', 'pq262'):
        path = paths[key]
        info = proof['readers'][key]
        require(info['wire_checked'] == n and info['bytes'] == path.stat().st_size and
                info['sha256'] == fingerprint(path), f'unverified {key} archive')
    # The placements may coincide. Compare each to its own proof, never to a
    # hard-coded artifact from a different build or a different data profile.
    require(match['same_size'] is True and
            placed.stat().st_size == placement['bytes'] == proof['readers']['original']['bytes']
            and fingerprint(placed) == placement['sha256'] == match['archive_sha256'],
            'candidate archive or size changed')
    for path in (paths['original'], placed):
        with path.open('rb') as f:
            f.seek(-24, os.SEEK_END)
            require(f.read(8) == b'BTIME027', 'expected AP1 archive')


def benchmark(old, new, year, work, paths, sets, total, rows, *, placed):
    year = str(year)
    check_inputs(old, new, year, work, paths, rows, placed)
    sets = {k: sets[k] for k in ('frozen', 'AAPL')}
    require(len(sets['frozen']) == 24 and len(sets['AAPL']) == 16, 'wrong window count')
    # Use exactly the historical three-slot permutation schedule.
    inputs = dict(zip(READERS, (
        ('current', old, paths, 'original'),
        ('candidate', new, {'original': placed}, 'original'),
        ('pq262', old, paths, 'pq262'),
    ), strict=True))
    with (work/'trials.jsonl').open('x') as out:
        def log(**data):
            print(json.dumps(dict(year=year, **data), allow_nan=False), file=out, flush=True)

        for mode in MODES:
            for rep in range(6):
                for pos, slot in enumerate(ORDERS[(rep + int(year)) % 6]):
                    label, exe, files, key = inputs[slot]
                    path = files[key]
                    args = ['tuned', 'sum', path] if key == 'pq262' else ['v1-sum-range-timed', path]
                    r, state = gate(exe, args, path, mode)
                    require((r['sum'], r['rows']) == (str(total), rows), 'raw sum mismatch')
                    log(cache=mode, group='sum', idx=0, reader=label, rep=rep, pos=pos,
                        ns=round(r['wall_s']*1e9), rss_B=r['hwm_after'], rows=rows,
                        user_s=r['user_s'], sys_s=r['sys_s'], exact=True, **state)
            print(time.ctime(), year, mode, '18 scans verified', flush=True)

        for mode in MODES:
            for group, idx, rep, order in trials(year, mode, sets):
                counts = {}
                for pos, slot in enumerate(order):
                    label, exe, files, key = inputs[slot]
                    r = timed_query(exe, files, key, sets[group][idx], mode)
                    if key == 'original':
                        counts[label] = (r['requested_B'], r['blocks'])
                    log(cache=mode, group=group, idx=idx, reader=label, rep=rep, pos=pos, **r)
                require(counts['current'] == counts['candidate'], 'AP1 lookup counts changed')
            print(time.ctime(), year, mode, '1440 lookups verified', flush=True)
    check_inputs(old, new, year, work, paths, rows, placed)


def crossover(old, new, work, windows):
    """Separate the two binary versions from the two placements in a warm diagnostic."""
    engines = {'old': old, 'new': new}
    files = {'old': 'prior.bace', 'new': 'placed.bace'}
    pairs = [(reader, layout) for reader in engines for layout in files]
    runs = [(year, group, i, rep, q)
            for year, sets in windows.items() for group in ('frozen', 'AAPL')
            for i, q in enumerate(sets[group]) for rep in range(8)]
    random.Random(61153).shuffle(runs)
    with (work/'warm-cross.jsonl').open('x') as out:
        for year, group, i, rep, q in runs:
            order = [(t+rep+i) % 4 for t in (0, 1, 3, 2)]
            if rep >= 4:
                order.reverse()
            counts = set()
            for pos, slot in enumerate(order):
                engine, layout = pairs[slot]
                path = work/year/files[layout]
                row = timed_query(engines[engine], dict(original=path), 'original', q, 'warm')
                counts.add((row['blocks'], row['requested_B']))
                print(json.dumps(dict(year=year, group=group, idx=i, rep=rep, pos=pos,
                                      engine=engine, layout=layout, cache='warm', **row)),
                      file=out, flush=True)
            require(len(counts) == 1, 'crossover read mismatch')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--cross', action='store_true', help='also isolate warm reader and layout effects')
    p.add_argument('old', type=Path, help='prior AP1 release binary (1d84ba0)')
    p.add_argument('new', type=Path, help='candidate AP1 release binary')
    p.add_argument('work', type=Path, help='new private scratch directory')
    p.add_argument('itch2019', type=Path)
    p.add_argument('itch2021', type=Path)
    args = p.parse_args()
    os.umask(0o077)
    args.work.mkdir()
    old, new = args.old.resolve(), args.new.resolve()
    windows = {}
    for year, source in [('2019', args.itch2019), ('2021', args.itch2021)]:
        work = args.work/year
        work.mkdir()
        info, _ = dataset(source, year)
        lo, hi, n = info['start_byte'], info['end_byte'], info['rows']
        canonical = work/'canonical.bace'
        paths = dict(original=work/'prior.bace', pq262=work/'market.parquet')
        result = invoke(old, 'v1-convert', source, canonical, lo, hi, workers=4)
        require(result['source_compared'] and result['messages'] == n and
                result['source_bytes'] == hi-lo, 'canonical conversion failed')
        invoke(old, 'v1-place', canonical, paths['original'])
        gate(old, ['tuned', 'pack', paths['pq262'], 262144, 'bss', source, lo, hi, n])
        _, sets, _ = prepare(old, source, year, work, paths)
        placed = place_and_verify(new, source, year, work, dict(original=canonical))
        total, rows = raw_shares(source, lo, hi)
        benchmark(old, new, year, work, paths, sets, total, rows, placed=placed)
        windows[year] = sets
    if args.cross:
        crossover(old, new, args.work, windows)


if __name__ == '__main__':
    main()
