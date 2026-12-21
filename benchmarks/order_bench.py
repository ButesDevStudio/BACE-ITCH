"""Order retrieval on the two pinned ITCH slices. Local inputs only, macOS."""
import argparse
import json
import math
import os
from pathlib import Path
import random
import statistics
import tempfile

from preflight import dataset, fingerprint, gate, invoke, require

REPS = 6
SEED = 24579
OPEN = 34200 * 10**9


def requests(fixed):
    # Preserve all historical windows. Wider cases exercise block boundaries,
    # and misses test empty answers both inside and outside the trading slice.
    cases = [('fixed', q['symbol'].to_bytes(8, 'big').decode('ascii').rstrip(),
              q['start'], q['end']) for q in fixed]
    cases.extend(('open', 'AAPL', OPEN+i*10**9, OPEN+(i+1)*10**9) for i in range(16))
    for sym in ('AAPL', 'MSFT', 'AMD'):
        cases.append(('minute', sym, OPEN, OPEN+60*10**9))
        cases.append(('five_minutes', sym, OPEN+600*10**9, OPEN+900*10**9))
    cases.extend([('miss', 'ZZZZZZZZ', OPEN, OPEN+10**9), ('miss', 'AAPL', 0, 1)])
    return cases


def reference(source, info, cases, dest):
    """Independent frame copy. Preserve original order, padding and length prefix."""
    dest.mkdir(mode=0o700)
    targets = {}
    frames = [bytearray() for _ in cases]
    counts = [0] * len(cases)
    for i, (_, sym, lo, hi) in enumerate(cases):
        targets.setdefault(sym.encode('ascii').ljust(8), []).append((i, lo, hi))
    with source.open('rb', buffering=4 << 20) as f:
        f.seek(info['start_byte'])
        for _ in range(info['rows']):
            h = f.read(2)
            n = int.from_bytes(h, 'big')
            b = f.read(n)
            if len(b) != n or n < 12:
                raise ValueError('bad raw frame')
            if b[0] not in (65, 70):
                continue
            qs = targets.get(b[24:32])
            if qs:
                require(n == (36 if b[0] == 65 else 40), 'bad add length')
                t = int.from_bytes(b[5:11], 'big')
                for i, lo, hi in qs:
                    if lo <= t < hi:
                        frames[i].extend(h)
                        frames[i].extend(b)
                        counts[i] += 1
        require(f.tell() == info['end_byte'], 'wrong raw slice')
    for i, data in enumerate(frames):
        (dest / str(i)).write_bytes(data)
        if cases[i][0] == 'miss':
            require(counts[i] == 0, 'expected an empty result')
    return counts


def whole_cases():
    cases = []
    for sym in ('AAPL', 'MSFT', 'AMD', 'KO'):
        for t in (34200, 43200, 57599):
            cases.append(('fixed', sym, t*10**9, (t+1)*10**9))
        for group, duration in (('minute', 60), ('five_minutes', 300)):
            cases.append((group, sym, 57300*10**9, (57300+duration)*10**9))
    return cases


def verify(exe, source, info, paths):
    """Independent full reconstruction checks, outside every timed query."""
    lo, hi = info['start_byte'], info['end_byte']
    b = invoke(exe, 'v1-scan', paths['bace'], 4, source, lo, hi)
    p, _ = gate(exe, ['tuned', 'scan', paths['parquet'], source, lo, hi])
    require(b['wire_verified'] and p['wire_checked'] == hi-lo
            and b['rows'] == p['rows'] == info['rows'], 'full source mismatch')
    return dict(rows=info['rows'], wire_bytes_per_reader=hi-lo, sha256=info['sha256'],
                binary=fingerprint(exe), full_byte_match=True,
                archives={k: dict(bytes=v.stat().st_size, sha256=fingerprint(v))
                          for k, v in paths.items()})


def check_answer(exe, archive, case, ref):
    """Verify the public CLI as well as the in-process timing boundary."""
    import subprocess
    import struct
    _, sym, lo, hi = case
    args = [exe, 'orders', archive, sym, str(lo), str(hi)]
    raw = ref.read_bytes()
    require(subprocess.check_output([*args, '--itch']) == raw, 'CLI wire mismatch')
    output = subprocess.check_output(args)
    cursor = 0
    for line in output.splitlines():
        r = json.loads(line)
        k = r['type']
        require(k in ('A', 'F') and r['symbol'] == sym and lo <= r['timestamp_ns'] < hi
                and (r['mpid'] is None) == (k == 'A') and isinstance(r['order_id'], str),
                'wrong JSON fields')
        msg = (struct.pack('>HcHH', 36 if k == 'A' else 40, k.encode('ascii'),
                           r['locate'], r['tracking']) + r['timestamp_ns'].to_bytes(6, 'big')
               + struct.pack('>QcI8sI', int(r['order_id']), r['side'].encode('ascii'),
                             r['shares'], r['symbol'].encode('ascii').ljust(8), r['price_1e4'])
               + (r['mpid'] or '').encode('ascii'))
        require(raw[cursor:cursor+len(msg)] == msg, 'CLI JSON mismatch')
        cursor += len(msg)
    require(cursor == len(raw), 'missing JSON orders')


def measure(exe, cases, counts, refs, paths, proof, dest):
    require(len(cases) == len(counts), 'cases and counts differ')
    rng = random.Random(SEED)
    with (dest / 'orders.jsonl').open('x') as f:
        for mode in ('cold', 'warm'):
            jobs = [(i, rep) for i in range(len(cases)) for rep in range(REPS)]
            rng.shuffle(jobs)
            for idx, rep in jobs:
                group, sym, lo, hi = cases[idx]
                ref = refs / str(idx)
                readers = ['bace', 'parquet']
                if (idx + rep) % 2:
                    readers.reverse()
                for position, key in enumerate(readers):
                    path = paths[key]
                    args = ['order-trial', key, path, sym, lo, hi, ref]
                    r, state = gate(exe, args, path, mode)
                    require(r['exact'] and r['output_B'] == ref.stat().st_size, 'output mismatch')
                    event = dict(cache=mode, group=group, idx=idx, reader=key, rep=rep,
                                 position=position, ns=round(r['wall_s']*1e9), rss_B=r['hwm_after'],
                                 orders=counts[idx], output_B=r['output_B'], exact=True,
                                 requested_B=r['requested_B'], user_s=r['user_s'], sys_s=r['sys_s'],
                                 **state)
                    print(json.dumps(event, allow_nan=False), file=f, flush=True)
            print(mode, len(jobs)*2, 'timed order extractions verified', flush=True)
    require(proof['binary'] == fingerprint(exe) and all(
        fingerprint(v) == proof['archives'][k]['sha256'] for k,v in paths.items()),
        'binary or archive changed')


def summarize(dest):
    proof = json.loads((dest / 'verified.json').read_text())
    rows = [json.loads(line) for line in (dest / 'orders.jsonl').read_text().splitlines()]
    groups = sorted({w[0] for w in proof['cases']})
    results = []
    seen = set()
    for row in rows:
        idx, rep, reader = row['idx'], row['rep'], row['reader']
        case = proof['cases'][idx]
        key = (idx, rep, reader, row['cache'])
        require(key not in seen and 0 <= idx < len(proof['cases']) and 0 <= rep < REPS and reader in ('bace', 'parquet')
                and row['cache'] in ('cold', 'warm') and row['group'] == case[0]
                and row['exact'] and row['orders'] == proof['counts'][idx]
                and row['position'] == ((idx + rep + (reader == 'parquet')) % 2)
                and row['measured_pages'] == (0 if row['cache']=='cold' else row['pages']),
                'bad timing schedule or result')
        seen.add(key)
    require(len(rows) == len(proof['cases'])*4*REPS, 'missing trial')
    for group in groups:
        for mode in ('cold','warm'):
            for reader in ('bace','parquet'):
                sample = [r for r in rows if (r['group'], r['cache'], r['reader']) ==
                          (group, mode, reader)]
                times = sorted(r['ns'] for r in sample)
                def percentile(p):
                    return times[math.ceil(len(times)*p)-1] / 1e6
                results.append(dict(group=group, cache=mode, reader=reader, calls=len(times),
                    p50_ms=statistics.median(times)/1e6, p95_ms=percentile(.95),
                    p99_ms=percentile(.99), max_ms=times[-1]/1e6,
                    peak_rss_B=max(r['rss_B'] for r in sample),
                    median_disk_B=statistics.median(r['disk_B'] for r in sample),
                    median_requested_B=statistics.median(r['requested_B'] for r in sample)))
    return dict(trials=len(rows), windows=len(proof['cases']), orders=sum(proof['counts']),
                exact=True, repeats=REPS, seed=SEED, results=results)


def restore_check(exe, source, info, archive, dest):
    """Exercise the standalone file restore as well as in-memory decoding."""
    with tempfile.TemporaryDirectory(dir=dest) as tmp:
        copy = Path(tmp) / 'restored.itch'
        restored = invoke(exe, 'restore', archive, copy)
        require(restored['decoded'] and restored['messages']==info['rows'], 'restore metadata')
        checked = 0
        with copy.open('rb') as actual, source.open('rb') as original:
            original.seek(info['start_byte'])
            while buf := actual.read(4 << 20):
                require(buf == original.read(len(buf)), 'restored file mismatch')
                checked += len(buf)
        require(checked == info['end_byte'] - info['start_byte'], 'restore length')
        return dict(session=info['session'], restore_byte_match=True, bytes=checked,
                    messages=info['rows'], workers=restored.get('decode_workers'),
                    binary=fingerprint(exe), sha256=info['sha256'])


def run(exe, source, info, cases, counts, refs, paths, dest):
    dest.mkdir(mode=0o700)
    proof = verify(exe, source, info, paths)
    restore = restore_check(exe, source, info, paths['bace'], dest)
    (dest/'restore.json').write_text(json.dumps(restore, indent=2))
    for idx, case in enumerate(cases):
        check_answer(exe, paths['bace'], case, refs / str(idx))
    proof.update(cases=cases, counts=counts, cli_wire_and_json=True)
    (dest/'verified.json').write_text(json.dumps(proof, indent=2))
    print('full source and CLI JSON + wire verification passed', flush=True)
    measure(exe, cases, counts, refs, paths, proof, dest)
    summary = summarize(dest)
    (dest/'summary.json').write_text(json.dumps(summary, indent=2))
    print(summary['windows'], 'windows,', summary['trials'], 'exact answers', flush=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('binary', type=Path)
    ap.add_argument('session', choices=('2019', '2021', 'whole'))
    ap.add_argument('source', type=Path)
    ap.add_argument('output', type=Path)
    args = ap.parse_args()
    os.umask(0o077)
    args.output.mkdir(mode=0o700)
    with tempfile.TemporaryDirectory(dir=args.output) as scratch:
        tmp = Path(scratch)
        exe, source = args.binary.resolve(), args.source
        paths = dict(bace=tmp/'placed.bace', parquet=tmp/'market.parquet')
        if args.session == 'whole':
            lo, hi = 0, source.stat().st_size
            cases = whole_cases()
        else:
            info, fixed = dataset(source, args.session)
            lo, hi = info['start_byte'], info['end_byte']
            cases = requests(fixed)
        r = invoke(exe, 'v1-convert', source, tmp/'base.bace', lo, hi, workers=4)
        require(r['source_compared'], 'base verification')
        if args.session == 'whole':
            info = dict(session="whole", start_byte=lo, end_byte=hi, sha256=fingerprint(source), rows=r['messages'])
        invoke(exe, 'v1-place', tmp/'base.bace', paths['bace'])
        gate(exe, ['tuned', 'pack', paths['parquet'], 262144, 'bss', source, lo, hi, info['rows']])
        (tmp/'base.bace').unlink()
        counts = reference(source, info, cases, tmp/'expected')
        run(exe,source,info,cases,counts,tmp/'expected',paths,args.output/'measurements')


if __name__ == '__main__':
    main()
