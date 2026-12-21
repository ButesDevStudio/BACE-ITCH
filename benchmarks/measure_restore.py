"""Repeat the resident-file restore comparison on a Mac using preflight's archives."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from time import perf_counter_ns

from reproduce import cache_probe, dataset, fingerprint, require


def compare(source, info, output):
    require(output.stat().st_size == info['bytes'], 'restored length mismatch')
    with source.open('rb') as original, output.open('rb') as recovered:
        original.seek(info['start_byte'])
        while block := recovered.read(1 << 20):
            require(original.read(len(block)) == block, 'restored bytes differ')
        require(original.tell() == info['end_byte'], 'restored range mismatch')


def run(exe, archive, out, parallel):
    env = os.environ.copy()
    env.pop('BACE_DECODE_WORKERS', None)
    if parallel:
        env['BACE_DECODE_WORKERS'] = '4'
    cache_probe.warm(archive)
    start = perf_counter_ns()
    with subprocess.Popen([exe, 'restore', archive, out], stdout=subprocess.PIPE, env=env) as p:
        raw = p.stdout.read()
        _, status, usage = os.wait4(p.pid, 0)
        p.returncode = os.waitstatus_to_exitcode(status)
    ns = perf_counter_ns() - start
    require(p.returncode == 0, 'restore failed')
    return json.loads(raw), ns, usage.ru_maxrss


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    for name in ('binary', 'reference-bin', 'source2019', 'source2021', 'preflight-dir', 'output'):
        ap.add_argument('--'+name, required=True, type=Path)
    args = ap.parse_args()
    os.umask(0o077)
    require(sys.platform == 'darwin', 'requires macOS for matching resident-file checks')
    out = args.output.resolve()
    require(not out.is_relative_to(Path(__file__).resolve().parents[1]), 'use external scratch space')
    old = args.reference_bin.resolve(strict=True)
    new = args.binary.resolve(strict=True)
    require(fingerprint(old) != fingerprint(new), 'supply two distinct builds')
    arms = [('baseline', old), ('old_parallel', old), ('candidate', new)]
    with out.open('x') as log, tempfile.TemporaryDirectory(dir=out.parent) as tmp:
        restored = Path(tmp)/'restored.itch'
        for j, y in enumerate(('2019', '2021')):
            src = getattr(args, 'source'+y)
            info, _ = dataset(src, y)
            folder = args.preflight_dir/y
            archive = folder/'original.archive'
            recorded = json.loads((folder/'verified.json').read_text())
            require(fingerprint(archive) == recorded['readers']['original']['sha256'],
                    'archive differs from the preflight run')
            for rep in range(3):
                offset = (rep+j) % len(arms)
                for pos, (reader, exe) in enumerate(arms[offset:]+arms[:offset]):
                    r, ns, rss = run(exe, archive, restored, reader=='old_parallel')
                    require(r['messages']==info['rows'], 'message count mismatch')
                    compare(src, info, restored)
                    restored.unlink()
                    result = dict(year=y, rep=rep, pos=pos, reader=reader, ns=ns, rss=rss,
                                  workers=r['decode_workers'], source_verified=True)
                    print(json.dumps(result), file=log, flush=True)


if __name__ == '__main__':
    main()
