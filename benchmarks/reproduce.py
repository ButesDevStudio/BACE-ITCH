"""Local ITCH reproduction. Run via bace bench INPUT.itch NEW_DIRECTORY [options].

Python 3.11+ on macOS or Linux. Requires only the release binary, plus the
adjacent cache_probe.py on Darwin and sessions.json for named sessions.
All timings are generated anew. Only local measurements and hashes are retained.
"""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import random
from statistics import median
import subprocess
import sys
from time import perf_counter_ns
import tempfile

if sys.platform == 'darwin':
    import cache_probe
else:
    cache_probe = None

SEED = 41930
GROUPS = {'v1': 65536, 'raw-pco0': 16384}
TYPED_BYTES = 83  # Sum of the 21 fixed-width, non-null ITCH fields.


def require(condition, message):
    if not condition:
        raise ValueError(message)


def fingerprint(path, start=0, end=None):
    h = hashlib.sha256()
    with path.open('rb') as f:
        f.seek(start)
        remaining = (path.stat().st_size if end is None else end) - start
        while remaining > 0:
            block = f.read(min(remaining, 4 << 20))
            require(block, 'Unexpected EOF while hashing')
            h.update(block)
            remaining -= len(block)
    return h.hexdigest()


def custom(source):
    # One streaming pass, independent of both archive readers. ITCH offsets
    # below exclude the two-byte big-endian message length.
    rows = num = den = count = 0
    q = None
    with source.open('rb', buffering=1 << 20) as f:
        while prefix := f.read(2):
            n = int.from_bytes(prefix, 'big')
            require(len(prefix) == 2 and 12 <= n <= 50, 'Invalid ITCH length prefix')
            msg = f.read(n)
            require(len(msg) == n, 'Truncated ITCH message')
            rows += 1
            if msg[0] not in (65, 70):
                continue
            require(n == (36 if msg[0] == 65 else 40), 'Invalid add-order frame')
            ticker = int.from_bytes(msg[24:32], 'big')
            ts = int.from_bytes(msg[5:11], 'big')
            if q is None:
                q = dict(itch=True, symbol=ticker, start=ts, end=ts + 1_000_000_000)
            if ticker == q['symbol'] and q['start'] <= ts < q['end']:
                shares = int.from_bytes(msg[20:24], 'big')
                num += shares * int.from_bytes(msg[32:36], 'big')
                den += shares * 10000
                count += 1
    require(count, 'Expected at least one ITCH A or F add-order message')
    q['reference'] = list(map(str, (num, den, count)))
    return rows, [q]


def dataset(source, year):
    size = source.stat().st_size
    if year:
        spec = json.loads(Path(__file__).with_name('sessions.json').read_text())[year]
        lo, hi, rows = (spec[k] for k in ('from', 'to', 'rows'))
        if size == hi - lo:
            lo, hi = 0, size
        require(0 <= lo < hi <= size, 'Expected a complete session file or its exact slice')
        windows = [{k: q[k] for k in ('itch', 'symbol', 'start', 'end')} for q in spec['queries']]
    else:
        lo, hi = 0, size
        rows, windows = custom(source)
    require(windows and all(q['itch'] is True and 0 <= q['symbol'] < 2**64 - 1
                            and 0 <= q['start'] < q['end'] < 2**64 for q in windows),
            'Invalid ITCH query specification')
    require(rows > 0, 'Expected a nonempty ITCH file')
    checksum = fingerprint(source, lo, hi)
    if year:
        require(checksum == spec['sha256'], 'Input byte range does not match the named session')
    return dict(session=year, start_byte=lo, end_byte=hi, bytes=hi-lo,
                rows=rows, typed_bytes=TYPED_BYTES*rows, sha256=checksum), windows


def invoke(binary, *args, workers=1):
    # wait4 gives the peak of this particular child, unlike RUSAGE_CHILDREN.
    env = dict(os.environ, BACE_ENCODE_WORKERS=str(workers),
               BACE_DECODE_WORKERS=str(workers))
    cmd = [str(binary), *map(str, args)]
    start = perf_counter_ns()
    with subprocess.Popen(cmd, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL) as p:
        payload = p.stdout.read()
        _, status, usage = os.wait4(p.pid, 0)
        p.returncode = os.waitstatus_to_exitcode(status)
    elapsed = perf_counter_ns() - start
    require(p.returncode == 0, f'{args[0]} failed (exit {p.returncode}). Check input and release features.')
    result = json.loads(payload)
    result.update(cli_ns=elapsed, cli_user_s=usage.ru_utime, cli_sys_s=usage.ru_stime,
                  peak_rss_bytes=usage.ru_maxrss * (1 if sys.platform == 'darwin' else 1024))
    return result


def build(binary, source, info, archives):
    lo, hi, n = info['start_byte'], info['end_byte'], info['rows']
    data = {m: dict(group_rows=g, ingest={}) for m, g in GROUPS.items()}
    with tempfile.TemporaryDirectory(dir=archives['v1'].parent) as scratch:
        for method, workers in [('v1', 1), ('raw-pco0', 1), ('v1', 4)]:
            out = archives[method] if workers == 1 else Path(scratch)/'parallel.bace'
            if method == 'v1':
                r = invoke(binary, 'v1-archive', source, out, lo, hi, workers=workers)
                require(r['workers'] == workers and r['direct_compare'] and r['source_compared']
                        and r['decoded'], 'BACE conversion was not verified')
            else:
                r = invoke(binary, 'v1-control', method, source, lo, hi, n,
                           out.parent, GROUPS[method])
            size = out.stat().st_size
            require(r['messages'] == n and r['source_bytes'] == hi-lo and
                    r['archive_bytes'] == size, 'Archive dimensions differ from source')
            rec = data[method]
            # BACE always verifies internally. Direct requires a second CLI
            # process. Also require the same serial inverse on both archives.
            r['verified_cli_ns'] = r['cli_ns']
            if workers == 1:
                proof = invoke(binary, 'v1-scan', out, 1, source, lo, hi)
                require(proof['wire_verified'] and proof['rows'] == n, 'Wire validation failed')
                if method != 'v1':
                    r['verified_cli_ns'] += proof['cli_ns']
                rec.update(bytes=size, ratio=(hi-lo)/size, sha256=fingerprint(out), wire=proof)
            else:
                require(size == rec['bytes'] and fingerprint(out) == rec['sha256'],
                        'Parallel archive differs from serial archive')
                r['identical_to_serial'] = True
            r['raw_mb_s'] = (hi-lo)*1000/r['ingest_ns']
            r['verified_cli_mb_s'] = (hi-lo)*1000/r['verified_cli_ns']
            r['typed_mb_s'] = (info['typed_bytes']*1000/r['encode_ns']
                               if r['encode_ns'] is not None else None)
            rec['ingest'][str(workers)] = r
    return data


def prime(path):
    if cache_probe:
        state = cache_probe.residency(path)
        if state['resident_pages'] != state['pages'] or state['paged_out']:
            state = cache_probe.warm(path)
        return state
    with path.open('rb') as f:
        while f.read(1 << 20):
            pass
    return {'method': 'sequential priming only', 'verified': False}


def query(binary, method, path, q):
    cmd = [str(binary), 'select-inline', '-', str(GROUPS.get(method, GROUPS['v1'])), method,
           str(path), json.dumps(q, separators=(',', ':')), 'warm']
    # Both conditions use normal reads. File residency is controlled before
    # launch. The child gates the interval from fresh open to aggregate/drop.
    with subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, text=True) as child:
        try:
            require(child.stdout.readline().strip() == 'ready', 'Missing query start gate')
            before = cache_probe.disk_counter(child.pid) if cache_probe else None
            child.stdin.write('\n')
            child.stdin.flush()
            require(child.stdout.readline().strip() == 'done', 'Missing query stop gate')
            disk = cache_probe.disk_counter(child.pid) - before if cache_probe else None
            text, _ = child.communicate('\n')
        except BaseException:
            child.kill()
            child.wait()
            raise
    require(child.returncode == 0, f'{method} query failed or returned an incorrect result')
    row = json.loads(text)
    require(row['answer'] == q['reference'], 'Query did not match the reference')
    return dict(wall_ns=round(row['wall_s']*1e9), user_s=row['user_s'], sys_s=row['sys_s'],
                peak_rss_bytes=row['hwm_after'], requested_bytes=row['bytes_read'],
                disk_bytes=disk, blocks=row['time_blocks'], answer=row['answer'])


def stats(values):
    values = sorted(values)
    return dict(n=len(values), median=median(values), p95=values[math.ceil(.95*len(values))-1],
                p99=values[math.ceil(.99*len(values))-1], min=values[0], max=values[-1])


def summarize(rows):
    return dict(ms=stats(t['wall_ns']/1e6 for t in rows),
                requested_bytes=stats(t['requested_bytes'] for t in rows),
                disk_bytes=stats(t['disk_bytes'] for t in rows) if cache_probe else None,
                disk_positive=sum(t['disk_bytes'] > 0 for t in rows) if cache_probe else None,
                peak_rss_bytes=max(t['peak_rss_bytes'] for t in rows))


def trials(binary, info, archives, data, windows, repeats, log):
    scans, queries = [], []
    readers = dict(archives)
    if info['session']:
        for name in ('v1-s5-group', 'v1-s5-edge'):
            readers[name] = archives['v1']
            data[name] = dict(query_only=True, archive='v1')
    modes = ['warm', 'cold'] if cache_probe else ['warm']
    for rep in range(repeats):
        rng = random.Random(SEED + rep // 2)
        order = [(m, w) for m in archives for w in (1, 4)]
        rng.shuffle(order)
        for m, workers in (order[::(-1 if rep % 2 else 1)] if rep < min(3, repeats) else []):
            prime(archives[m])
            s = invoke(binary, 'v1-scan', archives[m], workers)
            require(s['workers'] == workers and s['rows'] == info['rows'] and
                    not s['wire_verified'], 'Unexpected scan result')
            s.update(phase='scan', method=m, repeat=rep, typed_mb_s=info['typed_bytes']*1000/s['wall_ns'])
            scans.append(s)
            print(json.dumps(s), file=log, flush=True)
        ids = list(range(len(windows)))
        rng.shuffle(ids)
        order = list(readers)
        rng.shuffle(order)
        for mode in modes[::(-1 if rep % 2 else 1)]:
            for rank, i in enumerate(ids):
                shift = rank % len(order)
                rotated = order[shift:] + order[:shift]
                for m in rotated[::(-1 if rep % 2 else 1)]:
                    state = cache_probe.evict(readers[m]) if mode == 'cold' else prime(readers[m])
                    if mode == 'cold':
                        require(state['verified'] and state['resident_pages'] == 0
                                and state['paged_out'] == 0, 'Cold state was not verified')
                    row = query(binary, m, readers[m], windows[i])
                    if mode == 'cold':
                        require(row['disk_bytes']>0, 'No disk activity recorded after eviction')
                    row.update(phase='query', method=m, repeat=rep, mode=mode, window=i, cache=state)
                    queries.append(row)
                    print(json.dumps(row), file=log, flush=True)
    for m in archives:
        record = data[m]
        record['scan'] = {}
        for w in (1, 4):
            group = [r for r in scans if r['method'] == m and r['workers'] == w]
            record['scan'][str(w)] = dict(typed_mb_s=stats(t['typed_mb_s'] for t in group),
                                          peak_rss_bytes=max(t['peak_rss_bytes'] for t in group))
    for m, record in data.items():
        record['cold'] = None
        for mode in modes:
            group = [r for r in queries if r['method'] == m and r['mode'] == mode]
            require(len(group) == repeats*len(windows), 'Incomplete query matrix')
            record[mode] = dict(overall=summarize(group), windows=[
                summarize([r for r in group if r['window'] == i]) for i in range(len(windows))
            ])


def machine():
    ram = cpu = None
    if sys.platform == 'darwin':
        import ctypes as c
        read = c.CDLL(None).sysctlbyname
        mem = c.c_uint64()
        size = c.c_size_t(c.sizeof(mem))
        if read(b'hw.memsize', c.byref(mem), c.byref(size), None, 0) == 0:
            ram = mem.value
        text = c.create_string_buffer(256)
        size.value = c.sizeof(text)
        if read(b'machdep.cpu.brand_string', text, c.byref(size), None, 0) == 0:
            cpu = text.value.decode(errors='replace')
    elif 'SC_PHYS_PAGES' in os.sysconf_names:
        pages = os.sysconf('SC_PHYS_PAGES')
        if pages > 0:
            ram = pages * os.sysconf('SC_PAGE_SIZE')
    return dict(os=platform.system(), release=platform.release(), arch=platform.machine(),
                logical_cpus=os.cpu_count(), ram_bytes=ram, cpu=cpu)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('binary', type=Path)
    parser.add_argument('input', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('--session', choices=['2019', '2021'])
    parser.add_argument('--repeats', type=int)
    a = parser.parse_args()
    require(sys.version_info >= (3, 11) and sys.platform in ('darwin', 'linux'),
            'Python 3.11+ on macOS or Linux is required')
    if a.repeats is None:
        a.repeats = 10 if a.session else 3
    require(a.repeats > 0, 'Use a positive repeat count')
    require(a.input.is_file() and a.binary.is_file(), 'Missing input or binary')
    require(not a.output.exists() and not a.output.is_symlink(), 'Use a new output directory')
    os.umask(0o077)
    binary = a.binary.resolve()
    binary_sha = fingerprint(binary)
    info, windows = dataset(a.input, a.session)
    a.output.mkdir(parents=True)
    with tempfile.TemporaryDirectory(dir=a.output, prefix='archives-') as scratch:
        work = Path(scratch)
        archives = {'v1': work/'market.bace', 'raw-pco0': work/'raw-pco0'}
        methods = build(binary, a.input, info, archives)
        if a.session:
            oracle = invoke(binary, 'raw-reference', a.input, info['start_byte'], info['end_byte'],
                            json.dumps(windows, separators=(',', ':')))
            require(oracle['rows'] == info['rows'] and len(oracle['answers']) == len(windows),
                    'Raw reference has the wrong session or window count')
            for q, answer in zip(windows, oracle['answers'], strict=True):
                q['reference'] = answer
        with (a.output/'trials.jsonl').open('x') as log:
            trials(binary, info, archives, methods, windows, a.repeats, log)
        for method, path in archives.items():
            require(fingerprint(path) == methods[method]['sha256'], 'Archive changed during benchmark')
    require(fingerprint(a.input, info['start_byte'], info['end_byte']) == info['sha256'],
            'Source changed during benchmark')
    require(binary_sha == fingerprint(binary), 'Release binary changed during benchmark')
    hardware = machine()
    result = dict(verified=True, input=info, methods=methods, queries=windows, hardware=hardware,
                  seed=SEED, repeats=a.repeats, scan_repeats=min(3, a.repeats), binary_sha256=binary_sha,
                  runner_sha256=fingerprint(Path(__file__)), python=platform.python_version(),
                  notes=[
                      'One build per configuration. Repetitions interleave primed scans and matched queries.',
                      'Raw ingest includes parsing, compression, writes and sync. Nested typed encode excludes parsing and sync.',
                      'Verified CLI includes startup and full source comparison. Direct uses two launches. BACE verifies internally.',
                      'Both archives also pass a sequential byte comparison. Parallel BACE must have the same SHA-256.',
                      'Typed rates use 83 bytes per row. Parallel encode has no separate typed timing.',
                      'Scan rates use full typed decode; queries time fresh open through aggregate and close, excluding startup.',
                      'Peak RSS is per-process high water. Direct build and wire verification use separate processes.',
                      'Queries are A/F add-order sums of shares times price, shares times 10000, and count. Half-open timestamps.',
                      'Session-only historic readers share the v1 archive and add no storage.',
                      'Every answer must match a separate source pass outside the timers.',
                      'Darwin checks file page residency. Process disk deltas are separate from device latency.'
                      if cache_probe else 'Warm reads are primed only. Cold tests and disk counters are unavailable here.'
                  ])
    with (a.output/'results.json').open('x') as f:
        json.dump(result, f, indent=2, allow_nan=False)
        f.write('\n')
    print(f"Verified {info['rows']:,} events, both archives and all query answers.")
    for method in archives:
        r = methods[method]
        ingest = ' / '.join(f"{r['ingest'][w]['raw_mb_s']:.1f}" if w in r['ingest'] else '—'
                            for w in ('1', '4'))
        decode = ' / '.join(f"{r['scan'][w]['typed_mb_s']['median']:.1f}" for w in ('1', '4'))
        print(f"{method}  {r['bytes']:,} B  ingest {ingest}  decode {decode} MB/s (1 / 4 workers)")
    for mode in ('warm', 'cold'):
        first, second = (methods[k][mode] for k in ('v1', 'raw-pco0'))
        if first is None:
            print('Cold measurements unavailable on this platform.')
            continue
        pairs = list(zip(first['windows'], second['windows'], strict=True))
        wins = sum(a['ms']['median'] < b['ms']['median'] for a, b in pairs)
        latency = ' vs '.join(f"{x['overall']['ms']['median']:.3f}" for x in (first, second))
        print(f'{mode}  median {latency} ms (BACE vs Direct)  {wins}/{len(pairs)} BACE window wins')
    print(f"Saved {a.output / 'results.json'} and {a.output / 'trials.jsonl'}")


if __name__ == '__main__':
    try:
        main()
    except (ValueError, RuntimeError, KeyError) as exc:
        sys.exit(f'Benchmark stopped: {exc}')
    except OSError as exc:
        sys.exit(f'Benchmark stopped: {exc.strerror}')
