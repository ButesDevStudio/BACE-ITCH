"""Validate the matched AP1 comparison and generate all results from the trials."""
import argparse
import json
from pathlib import Path

from range_report import ROOT, WINDOWS, check, paired_days

EVIDENCE = ROOT / 'evidence/placement'
IDS = ('current', 'placed', 'pq262')
LABEL = dict(zip(IDS, ('BACE 0ed1760', 'BACE AP1', 'Parquet 262K')))


def summary(root):
    days, pooled = paired_days(root, IDS)
    cases = [c for d in days.values() for c in d['cases']]
    cold = [c for c in cases if c['group'] == 'sum' and c['cache'] == 'cold']
    main = [c for c in cases if c['group'] != 'AAPL']
    lookups = [c['readers'] for c in cases if c['group'] != 'sum']
    gates = {
        'same_size': all(d['bytes']['placed'] == d['bytes']['current'] for d in days.values()),
        'fewer_scan_bytes': all(c['read_reduction'] > 0 for c in cold),
        'beats_parquet': all(c['parquet_over_new'] > 1 for c in main),
        'scan_and_fixed_within_5pct': all(1/c['old_over_new'] <= 1.05 for c in main),
        'lookup_p99_never_higher': all(r['placed']['p99_ms'] <= r['current']['p99_ms']
                                       for r in lookups),
        'lookup_max_never_higher': all(r['placed']['max_ms'] <= r['current']['max_ms']
                                       for r in lookups),
    }
    pages = json.loads((root/'footprint.json').read_text())
    for year, d in days.items():
        counts = pages[year]
        check(counts['archive_bytes'] == d['bytes']['placed'] and counts['page_size'] == 16384 and
              counts['blocks'] == (d['rows']+65535)//65536 and
              0 < counts['placed_pages'] <= counts['always_left_pages'], 'bad page audit')
    return dict(days=days, fixed_pooled=pooled, gates=gates, pages=pages)


def headline(report):
    days = report['days']
    groups = [c for d in days.values() for c in d['cases']]
    cold = [c for c in groups if c['group'] == 'sum' and c['cache'] == 'cold']
    ratio = [c['read_multiple'] for c in cold]
    saved = [c['read_reduction'] for c in cold]
    speed = [c['parquet_over_new'] for c in groups if c['group'] == 'sum']
    return (f"On the two 90-minute Nasdaq slices, AP1 used the same storage as BACE 0ed1760. "
            f"For the A/F share sum it cut median cold disk bytes charged by macOS by "
            f"{min(saved):.1%}–{max(saved):.1%}. It read {min(ratio):.3f}–{max(ratio):.3f}× "
            f"the bytes of the tested Parquet reader. Across both cache states, Parquet took "
            f"{min(speed):.2f}–{max(speed):.2f}× as long for that sum.")


def render(report):
    days = report['days']
    size = lambda k: sum(d['bytes'][k] for d in days.values())
    rows = sum(d['rows'] for d in days.values())
    overview = ['## Cold medians', '',
                'Lookups use the 24 fixed windows per date. Opening stress tests are separate below. '
                'The sum covers the whole 90-minute slice. Disk MB use decimal units.', '',
                '| Date | Reader | Archive MB | Scan disk MB | Scan ms | Lookup ms |',
                '|---|---|---:|---:|---:|---:|']
    layout = ['## Isolating placement', '',
              'Holding the narrower quantity check constant, compare the selected positions with '
              'putting every quantity at the front of its bucket. These are calculated counts of '
              'distinct 16 KiB file pages including the map and directory. The measured time and '
              'disk counters above include both the placement and checksum changes.', '']
    for year, d in days.items():
        cold = {c['group']: c['readers'] for c in d['cases'] if c['cache'] == 'cold'}
        for k in IDS:
            scan, lookup = cold['sum'][k], cold['frozen'][k]
            overview.append(f"| {year} | {LABEL[k]} | {d['bytes'][k]/1e6:,.2f} | "
                            f"{scan['median_disk_B']/1e6:.2f} | {scan['p50_ms']:.2f} | {lookup['p50_ms']:.3f} |")
        x = report['pages'][year]
        layout.append(f"- {year} used {x['placed_pages']:,} pages versus {x['always_left_pages']:,} "
                      f"with the fixed placement ({1-x['placed_pages']/x['always_left_pages']:.1%} fewer). "
                      f"The shifted time map crossed an extra page in {x['map_page_crossings']} blocks.")
    scans = ['# Original BACE · AP1 placement comparison', '', headline(report), '',
             f"Each BACE configuration used {size('placed'):,} bytes across {rows:,} messages. "
             f"Parquet totaled {size('pq262'):,} bytes. BACE used {1-size('placed')/size('pq262'):.1%} less space. "
             'All three readers reconstructed the original framed messages byte for byte.', '',
             *overview, '', '## Sum of shares in new displayed orders', '',
             'Each row summarizes six calls on one configuration. Disk bytes are median macOS '
             'process counters. Memory is the highest observed peak RSS. Both BACE readers use '
             'checked ranges. AP1 checks the quantity streams together, while 0ed1760 checks all '
             'eight buckets. Full verification is separate.', '',
             '| Year | Cache | Reader | File bytes | p50 ms | Min–max ms | Disk bytes | Peak MiB |',
             '|---|---|---|---:|---:|---:|---:|---:|']
    lookups = ['', '## One-second stock lookups', '',
               'The answer uses submitted shares, weighted price and order count. Each window '
               'ran 12 times per reader. Percentiles use individual calls in milliseconds. '
               'Wins count lower AP1 medians per window versus current BACE and Parquet.', '',
               '| Year | Cache | Set | Reader | Calls | p50 | p95 | p99 | Max | Disk bytes | Peak MiB | Wins vs current / PQ |',
               '|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|']
    losses = []
    for y, d in days.items():
        for c in d['cases']:
            group = c['group']
            if group != 'sum':
                for metric in ('p50_ms', 'p99_ms', 'max_ms'):
                    prior, new = [c['readers'][k][metric] for k in IDS[:2]]
                    if new > prior:
                        losses.append(f"- {y} {c['cache']} {('fixed' if group == 'frozen' else group)} {metric[:-3]} "
                                      f"increased from {prior:.7f} to {new:.7f} ms ({new/prior-1:+.3%}).")
            for k, s in c['readers'].items():
                start = f"| {y} | {c['cache']} |"
                end = f"{s['median_disk_B']:,.0f} | {s['peak_rss_B']/2**20:.1f} |"
                if group == 'sum':
                    scans.append(f"{start} {LABEL[k]} | {d['bytes'][k]:,} | {s['p50_ms']:.3f} | "
                                 f"{s['min_ms']:.3f}–{s['max_ms']:.3f} | {end}")
                else:
                    wins = (f"{c['wins_vs_current']} / {c['window_wins_vs_parquet']} of {WINDOWS[group]}"
                            if k == 'placed' else '—')
                    name = 'Fixed' if group == 'frozen' else group
                    lookups.append(f"{start} {name} | {LABEL[k]} | {s['n']} | {s['p50_ms']:.4f} | "
                                   f"{s['p95_ms']:.4f} | {s['p99_ms']:.4f} | {s['max_ms']:.4f} | {end} {wins} |")
    notes = ['', *layout, '', '## Lookup regressions versus 0ed1760', '',
             'These are observed differences on the same windows. A single maximum can reflect '
             'system noise. The AAPL set covers the first 16 seconds. Pooling the fixed '
             'and opening windows would hide that skew.', '', *(losses or ['None observed.']), '',
             '[Method and limits](../../BENCHMARKS.md#placement-comparison) · [Machine-readable results](summary.json)']
    return '\n'.join(scans + lookups + notes) + '\n'


def files(report):
    return {'results.md': render(report),
            'summary.json': json.dumps(report, indent=2, allow_nan=False)+'\n'}


def audit():
    report = summary(EVIDENCE)
    for year in report['days']:
        ref = ROOT/'evidence/ranges'/year
        before = json.loads((ref/'verified.json').read_text())
        proof = json.loads((EVIDENCE/year/'verified.json').read_text())
        restore = json.loads((EVIDENCE/year/'restore-proof.json').read_text())
        check(restore['raw_slice_sha256'] == proof['source_sha256'] and
              restore['restore_checked_bytes'] == proof['source_bytes'] and
              restore['rows'] == proof['rows'] and restore['old_verify_rejected'] and
              restore['strict_and_ranges'] and restore['damage_rejections_per_reader'] > 0,
              'missing restore and damage checks')
        check(proof['readers'] == before['readers'] and proof['executable'] ==
              json.loads((ref/'parity.json').read_text())['executable'], 'placement baseline changed')
    check(headline(report) in (ROOT/'STUDIES.md').read_text(), 'placement headline mismatch')
    for name, data in files(report).items():
        check((EVIDENCE/name).read_text() == data, 'placement results mismatch')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('work', type=Path)
    folder = parser.parse_args().work
    report = summary(folder)
    for name, data in files(report).items():
        with (folder/name).open('x') as f:
            f.write(data)
    print(json.dumps(report['gates'], indent=2))
