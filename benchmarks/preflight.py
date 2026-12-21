"""Reproduce the two-session Original BACE versus Parquet storage checks.

Requires a release binary, full local feeds or matching cuts and an external
scratch directory. Cold timings require macOS. No session data is downloaded.
"""
import argparse
import itertools
import json
import math
import os
from pathlib import Path
import random
import statistics
import subprocess
import sys
import time

from reproduce import cache_probe as cp, dataset, fingerprint, invoke, require

NAMES = ('original', 'pq65', 'pq262')
GROUP = {'pq65': 65536, 'pq262': 262144}
REPS = {'frozen': 36, 'AAPL': 36}
PERM = tuple(itertools.permutations(NAMES))


def save(path, data):
    with path.open('x') as f:
        json.dump(data, f, indent=2, allow_nan=False)


def gate(exe, args, path=None, mode=None):
    """The same child lifecycle and file-cache check for both formats."""
    with subprocess.Popen([str(x) for x in (exe, *args)], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, text=True) as child:
        try:
            require(child.stdout.readline().strip() == 'ready', 'missing start gate')
            state = {}
            if path:
                state = prepare_cache(path, mode)
                before = cp.disk_counter(child.pid)
            child.stdin.write('\n')
            child.stdin.flush()
            require(child.stdout.readline().strip() == 'done', 'missing end gate')
            if path:
                state['disk_B'] = cp.disk_counter(child.pid) - before
                require(state['disk_B'] >= 0, 'invalid disk reading')
            text, _ = child.communicate('\n')
        except BaseException:
            child.kill()
            child.wait()
            raise
    require(child.returncode == 0, 'reader failed')
    return json.loads(text), state


def prepare_cache(path, mode):
    """File-local invalidation only. Do not throw away a completed measurement."""
    require(mode in ('cold', 'warm'), 'invalid cache condition')
    with cp._file(path) as (fd, length):
        pages = math.ceil(length / cp.PAGE)
        expected = 0 if mode == 'cold' else pages
        for attempt in range(4):
            if mode == 'cold':
                # Invalidate every range. Check the invalidated mapping and a
                # separate fresh mapping of the entire file before each call.
                if cp._count(fd, length, True) != (0, 0):
                    continue
            observed = cp._count(fd, length)
            if observed == (expected, 0):
                return dict(expected_pages=expected, measured_pages=observed[0],
                            pages=pages, prestart_retries=attempt)
            if mode == 'warm':
                cp.warm(path)
    raise RuntimeError('could not establish file residency before timing')


def oracle(exe, source, info, windows):
    r = invoke(exe, 'raw-reference', source, info['start_byte'], info['end_byte'],
               json.dumps(windows, separators=(',', ':')))
    require(r['rows'] == info['rows'], 'reference input count')
    return [dict(q, reference=ans) for q, ans in zip(windows, r['answers'], strict=True)]


def prepare(exe, source, y, work, paths=None):
    info, windows = dataset(source, y)
    lo, hi, n = info['start_byte'], info['end_byte'], info['rows']
    hot = [dict(symbol=int.from_bytes(b'AAPL    ', 'big'), itch=True,
                start=(34200+i)*10**9, end=(34201+i)*10**9) for i in range(16)]
    sets = {k: oracle(exe, source, info, qs) for k, qs in [('frozen', windows), ('AAPL', hot)]}
    sizes = {}
    if paths is None:
        paths = {k: work / f'{k}.archive' for k in NAMES}
        invoke(exe, 'v1-convert', source, paths['original'], lo, hi, workers=4)
        for k, group in GROUP.items():
            gate(exe, ['tuned', 'pack', paths[k], group, 'bss', source, lo, hi, n])
    for k, p in paths.items():
        if k == 'original':
            r = invoke(exe, 'v1-scan', p, 4, source, lo, hi)
            require(r['wire_verified'], 'wire mismatch')
        else:
            r, _ = gate(exe, ['tuned', 'scan', p, source, lo, hi])
            require(r['wire_checked'] == hi-lo, 'Parquet byte count')
        require(r['rows'] == n, 'row count mismatch')
        sizes[k] = dict(bytes=p.stat().st_size, sha256=fingerprint(p), wire_checked=hi-lo)
    save(work/'verified.json', dict(readers=sizes, rows=n, source_sha256=info['sha256'],
        source_bytes=hi-lo, executable=fingerprint(exe),
        nonempty={k:sum(int(q['reference'][2])>0 for q in qs) for k,qs in sets.items()}))
    return paths, sets, n


def order_for(rep, offset):
    return PERM[(rep + offset) % 6]


def schedule(sets, seed):
    rng = random.Random(seed)
    runs = []
    for group, reps in REPS.items():
        for idx in range(len(sets[group])):
            offset = rng.randrange(6)
            for rep in range(reps):
                runs.append((group, idx, rep, order_for(rep, offset)))
    rng.shuffle(runs)
    return runs


def timed_query(exe, paths, k, q, mode):
    request = json.dumps(q,separators=(',', ':'))
    p = paths[k]
    args = (['select-inline','-',65536,'v1',p,request,'warm'] if k == 'original'
            else ['tuned','query',p,request])
    r, state = gate(exe, args, p, mode)
    require(r['answer'] == q['reference'], 'exact quantity, notional or count mismatch')
    return dict(**state, ns=round(r['wall_s']*1e9), rss_B=r['hwm_after'], exact=True,
                requested_B=r['bytes_read' if k=='original' else 'requested'],
                blocks=r['time_blocks' if k=='original' else 'groups'])


def run_queries(exe, y, paths, sets, mode, out):
    if mode == 'warm':
        for p in paths.values():
            cp.warm(p)
    for group, idx, rep, order in schedule(sets,int(y)*10+(mode=='warm')):
        for pos,k in enumerate(order):
            result = timed_query(exe, paths, k, sets[group][idx], mode)
            print(json.dumps(dict(year=y,reader=k,cache=mode,group=group,idx=idx,
                                  rep=rep,pos=pos,**result)),file=out,flush=True)


def sums(exe,y,paths,n,mode,out):
    expected = None
    for rep in range(6):
        for pos,k in enumerate(order_for(rep,int(y))):
            p = paths[k]
            args = ['v1-sum',p] if k=='original' else ['tuned','sum',p]
            r,state = gate(exe,args,p,mode)
            if expected is None:
                expected = r['sum']
            require(r['rows']==n and r['sum']==expected, 'session sum mismatch')
            print(json.dumps(dict(year=y,reader=k,cache=mode,rep=rep,pos=pos,
                ns=round(r['wall_s']*1e9),rss_B=r['hwm_after'],rows=n,
                exact=True,**state)),file=out,flush=True)
    return expected


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('binary',type=Path)
    ap.add_argument('source2019',type=Path)
    ap.add_argument('source2021',type=Path)
    ap.add_argument('output',type=Path)
    a=ap.parse_args()
    require(sys.platform=='darwin','macOS required for verified eviction')
    os.umask(0o077)
    d=a.output.resolve()
    require(not d.is_relative_to(Path(__file__).resolve().parents[1]),'use separate scratch space')
    d.mkdir()
    exe=a.binary.resolve(strict=True)
    with (d/'latency.jsonl').open('x') as queries, (d/'sums.jsonl').open('x') as agg:
        for y,src in [('2019',a.source2019),('2021',a.source2021)]:
            work=d/y
            work.mkdir()
            paths,sets,n=prepare(exe,src,y,work)
            total=[]
            for mode in ('warm','cold') if y=='2019' else ('cold','warm'):
                print(y,mode,flush=True)
                run_queries(exe,y,paths,sets,mode,queries)
                total.append(sums(exe,y,paths,n,mode,agg))
            require(total[0]==total[1],'warm and cold totals differ')
            for k,p in paths.items():
                require(fingerprint(p)==json.loads((work/'verified.json').read_text())['readers'][k]['sha256'],
                        'archive changed during the benchmark')
    subprocess.run([sys.executable,Path(__file__).with_name('summarize_latency.py'),d],check=True)
    subprocess.run([sys.executable,Path(__file__).with_name("summarize_sums.py"),d],check=True)


if __name__=='__main__':
    main()
