"""Verify and summarize the immutable-archive range-read comparison."""
import argparse
import json
from collections import defaultdict
from statistics import median
from pathlib import Path

from projection_report import day, ROOT, MODES, WINDOWS
from summarize_latency import check, stats

EVIDENCE = ROOT/'evidence/ranges'
IDS = ('current', 'ranges', 'pq262')
LABEL = dict(zip(IDS, ('BACE c5d0409', 'BACE range build', 'Parquet 262K')))


def paired_days(root, ids):
    source = json.loads((ROOT/'benchmarks/sessions.json').read_text())
    days = {}
    combined = defaultdict(list)
    for year in ('2019', '2021'):
        d = day(root, year, source[year], ids)
        days[year] = d
        by_window = defaultdict(list)
        for line in (root/year/'trials.jsonl').read_text().splitlines():
            r = json.loads(line)
            if r['group'] == 'frozen':
                combined[r['cache'],r['reader']].append(r)
            if r['group'] in WINDOWS:
                by_window[r['cache'],r['group'],r['idx'],r['reader']].append(r['ns'])
        for case in d['cases']:
            s = case['readers']
            group = case['group']
            if group == 'sum':
                if case['cache'] == 'cold':
                    b = [s[k]['median_disk_B'] for k in ids]
                    check(min(b) > 0, 'missing cold process counters')
                    case.update(read_reduction=1-b[1]/b[0], read_multiple=b[1]/b[2])
            else:
                times = lambda i,k: median(by_window[case['cache'],group,i,k])
                case['wins_vs_current'] = sum(times(i,ids[1]) < times(i,'current')
                                              for i in range(WINDOWS[group]))
    pooled = {m:{k:stats(combined[m,k]) for k in ids} for m in MODES}
    return days, pooled


def summary(root):
    days, pooled = paired_days(root, IDS)
    cases = [case for d in days.values() for case in d['cases']]
    scans = [s for s in cases if s['group']=='sum']
    lookups = [s for s in cases if s['group']!='sum']
    gates = {
        'cold_scan_half_bytes':all(s['read_reduction'] >= .50 for s in scans if s['cache']=='cold'),
        'scan_faster':all(min(s['old_over_new'], s['parquet_over_new']) > 1 for s in scans),
        'fixed_pooled_faster':all(p['ranges']['p50_ms'] < p['current']['p50_ms']
                                  for p in pooled.values()),
        'lookups_beat_parquet':all(s['parquet_over_new'] > 1 for s in lookups),
        'no_fixed_pooled_disk_increase':pooled['cold']['ranges']['median_disk_B']
                                        <= pooled['cold']['current']['median_disk_B'],
    }
    return dict(days=days, fixed_pooled=pooled, gates=gates)


def headline(report):
    cases = [c for d in report['days'].values() for c in d['cases']]
    cold = [c for c in cases if c['cache']=='cold' and c['group']=='sum']
    saves = [c['read_reduction'] for c in cold]
    ratio = [c['read_multiple'] for c in cold]
    times = [c['parquet_over_new'] for c in cases if c['group']=='sum']
    return (f"With the file cache cleared, range reads cut median macOS disk bytes by "
            f"{min(saves):.1%}–{max(saves):.1%} versus the previous 0.2.0 build. "
            f"BACE still read {min(ratio):.3f}–{max(ratio):.3f}× as many bytes as Parquet. "
            f"Across the four warm and cold comparisons, the Parquet reader took "
            f"{min(times):.2f}–{max(times):.2f}× as long to sum the same A/F shares.")


def render(report):
    days = report['days']
    total = lambda k: sum(d['bytes'][k] for d in days.values())
    lines = ['# Original BACE · checked range reads', '', headline(report), '',
             f"Both BACE builds produced identical files for {sum(d['rows'] for d in days.values()):,} "
             f"messages. BACE totaled {total('ranges'):,} B versus {total('pq262'):,} B for Parquet "
             f"({1-total('ranges')/total('pq262'):.1%} smaller). All three reconstructed the source bytes.", '',
             '## Submitted shares across a 90-minute slice', '',
             'Each row uses six runs of a single reader. Only the range reader checks a subset of '
             'the BACE payload. Both BACE modes validate the directory record. OS bytes are median '
             'process disk-read counters. Peak memory is maximum process RSS.', '',
             '| Year | Cache | Reader | File B | Median ms | Min–max ms | OS B | Peak MiB |',
             '|---|---|---|---:|---:|---:|---:|---:|']
    look = ['', '## One-second stock lookups', '',
            'All times are milliseconds. Each window ran 12 times per reader. The final column counts '
            'windows where the range build had a lower median than the previous build and Parquet, respectively.', '',
            '| Year | Cache | Set | Reader | n | p50 | p95 | p99 | Max | OS B | Wins vs prior / PQ |',
            '|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|']
    for y, d in days.items():
        for c in d['cases']:
            g = c['group']
            for k,s in c['readers'].items():
                start = f"| {y} | {c['cache']} |"
                if g=='sum':
                    lines.append(f"{start} {LABEL[k]} | {d['bytes'][k]:,} | {s['p50_ms']:.3f} | "
                                 f"{s['min_ms']:.3f}–{s['max_ms']:.3f} | {s['median_disk_B']:,.0f} | "
                                 f"{s['peak_rss_B']/2**20:.1f} |")
                else:
                    wins = (f"{c['wins_vs_current']} / {c['window_wins_vs_parquet']} of {WINDOWS[g]}"
                            if k == 'ranges' else '—')
                    name = 'Fixed' if g == 'frozen' else g
                    look.append(f"{start} {name} | {LABEL[k]} | {s['n']} | {s['p50_ms']:.3f} | "
                                f"{s['p95_ms']:.3f} | {s['p99_ms']:.3f} | {s['max_ms']:.3f} | "
                                f"{s['median_disk_B']:,.0f} | {wins} |")
    return '\n'.join(lines + look) + '\n'


def files(report):
    return {'results.md':render(report), 'summary.json':json.dumps(report, indent=2, allow_nan=False)+'\n'}


def audit():
    r = summary(EVIDENCE)
    for y in r['days']:
        old = ROOT/'evidence/projection'/y
        ref = json.loads((old/'verified.json').read_text())
        proof = json.loads((EVIDENCE/y/'verified.json').read_text())
        check(proof['readers'] == ref['readers'] and proof['executable'] ==
              json.loads((old/'parity.json').read_text())['executable'], 'range baseline changed')
    check(headline(r) in (ROOT/'STUDIES.md').read_text(), 'range headline mismatch')
    for name,data in files(r).items():
        check((EVIDENCE/name).read_text() == data, 'range results mismatch')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('work', type=Path)
    folder = parser.parse_args().work
    report = summary(folder)
    for name, data in files(report).items():
        with (folder/name).open('x') as f:
            f.write(data)
    print(json.dumps(report['gates'], indent=2))
