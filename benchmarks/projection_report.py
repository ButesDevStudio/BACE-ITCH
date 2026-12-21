"""Check 0.2 projection evidence and render the paired tables, without market files."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
from statistics import median

from compare_projection import MODES, ORDERS, READERS, trials
from summarize_latency import check, stats

ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = ROOT/'evidence/projection'
LABEL = {'v011': 'BACE 0.1.1', 'v020': 'BACE 0.2.0-dev', 'pq262': 'Parquet 262K'}
WINDOWS = {'frozen': 24, 'AAPL': 16}


def schedule(year):
    for mode in MODES:
        for rep in range(6):
            yield mode, 'sum', 0, rep, ORDERS[(rep + int(year)) % 6]
    for mode in MODES:
        for run in trials(year, mode, {k: range(n) for k, n in WINDOWS.items()}):
            yield mode, *run


def day(root, year, source, ids=READERS):
    old, new, parquet = ids
    labels = dict(zip(READERS, ids, strict=True))
    folder = root/year
    proof = json.loads((folder/'verified.json').read_text())
    match = json.loads((folder/'parity.json').read_text())
    readers = proof['readers']
    check(proof['rows'] == source['rows'] == match['rows'] and
          proof['source_sha256'] == source['sha256'] and
          proof['source_bytes'] == source['to'] - source['from'] == match['wire_checked']
          and all(r['wire_checked'] == proof['source_bytes'] for r in readers.values()),
          'wrong session or incomplete verification')
    placed = new == 'placed'
    check(proof['executable'] != match['executable'], 'same reader binary')
    if new == 'candidate':
        plan = json.loads((folder/'place.json').read_text())
        check(match['same_size'] is True and plan['sha256'] == match['archive_sha256'] and
              plan['bytes'] == readers['original']['bytes'] and plan['seconds'] > 0 and
              plan['writer'] == match['executable'], 'bad AP1 comparison')
    elif placed:
        plan = json.loads((folder/'place.json').read_text())
        check(match['writer_identical'] is False and match['same_size'] is True and
              plan['sha256'] == match['archive_sha256'] != readers['original']['sha256'] and
              plan['bytes'] == readers['original']['bytes'] and plan['seconds'] > 0 and
              plan['writer'] == match['executable'], 'bad placement verification')
    else:
        check(match['writer_identical'] and readers['original']['sha256'] == match['archive_sha256'],
              'missing cross-version check')
    sizes = {k: readers['pq262' if k == 'pq262' else 'original']['bytes'] for k in ids}
    if new == 'candidate':
        sizes[new] = plan['bytes']
    data = defaultdict(list)
    it = iter((folder/'trials.jsonl').read_text().splitlines())
    for mode, group, i, rep, order in schedule(year):
        pair = {}
        for pos, slot in enumerate(order):
            key = labels[slot]
            r = json.loads(next(it, '{}'))
            check([r.get(k) for k in ('year','cache','group','idx','rep','reader','pos')] ==
                  [year, mode, group, i, rep, key, pos], 'missing, repeated or misordered trial')
            check(r['pages'] > 0 and r['expected_pages'] == r['measured_pages'] ==
                  (r['pages'] if mode == 'warm' else 0), 'wrong residency')
            check(r['exact'] is True and min(r['ns'], r['rss_B']) > 0 and r['disk_B'] >= 0,
                  'invalid result')
            if group == 'sum':
                check(r['rows'] == proof['rows'], 'sum skipped rows')
            elif key != 'pq262':
                pair[key] = (r['requested_B'], r['blocks'])
            data[mode, group, key].append(r)
        if pair:
            before, blocks = pair[old]
            check(pair[new] == (before + (32 * blocks if placed else 0), blocks),
                  'unexpected lookup request counts')
    check(next(it, None) is None, 'unexpected extra trials')
    result = dict(bytes=sizes, rows=proof['rows'], cases=[])
    for mode in MODES:
        for group in ('sum', *WINDOWS):
            rows = {k: data[mode, group, k] for k in ids}
            s = {k: stats(v) for k, v in rows.items()}
            for k, obs in rows.items():
                s[k]['min_ms'] = min(r['ns'] for r in obs)/1e6
            case = dict(cache=mode, group=group, readers=s,
                        old_over_new=s[old]['p50_ms']/s[new]['p50_ms'],
                        parquet_over_new=s[parquet]['p50_ms']/s[new]['p50_ms'])
            if group != 'sum':
                for key, obs in rows.items():
                    s[key]['median_requested_B'] = median(t['requested_B'] for t in obs)
                case['paired_wins_vs_parquet'] = sum(a['ns'] < b['ns'] for a,b in
                                                      zip(rows[new], rows[parquet], strict=True))
                case['window_wins_vs_parquet'] = sum(
                    median(r['ns'] for r in rows[new] if r['idx'] == i) <
                    median(r['ns'] for r in rows[parquet] if r['idx'] == i)
                    for i in range(WINDOWS[group]))
            result['cases'].append(case)
    return result


def summarize(root):
    source = json.loads((ROOT/'benchmarks/sessions.json').read_text())
    days = {y: day(root, y, source[y]) for y in ('2019', '2021')}
    ok = all((c['old_over_new'] >= 2 if c['group']=='sum' else c['parquet_over_new'] > 1)
             for d in days.values() for c in d['cases'])
    return dict(days=days, decision='KEEP' if ok else 'REVERT')


def headline(report):
    sums = [c for d in report['days'].values() for c in d['cases'] if c['group'] == 'sum']
    def span(key):
        xs = [c[key] for c in sums]
        return f'{min(xs):.2f}–{max(xs):.2f}×'
    disk = [c['readers']['v020']['median_disk_B'] / c['readers']['pq262']['median_disk_B']
            for c in sums if c['cache']=='cold' and c['readers']['pq262']['median_disk_B']]
    check(len(disk) == 2, 'missing disk baselines')
    lookups = [c for d in report['days'].values() for c in d['cases'] if c['group'] != 'sum']
    wins = sum(c['paired_wins_vs_parquet'] for c in lookups)
    calls = sum(c['readers']['v020']['n'] for c in lookups)
    changes = [100*(1/c['old_over_new'] - 1) for c in lookups]
    return (f"**Share sum on the two development slices.** Across cold and warm runs, "
            f"0.1.1 took {span('old_over_new')} as long as 0.2.0-dev. The tested Parquet 262K "
            f"reader took {span('parquet_over_new')} as long. These are ratios of medians. "
            f"In cold scans, macOS charged BACE {min(disk):.1f}–{max(disk):.1f}× as many "
            "disk bytes as Parquet. Slower storage could change the result.\n\n"
            f"**Stock lookups.** 0.2.0-dev finished sooner than Parquet on {wins:,} of {calls:,} "
            "paired calls. Relative to 0.1.1 the group medians changed by "
            f"{min(changes):+.1f}% to {max(changes):+.1f}% in elapsed time. "
            "The two BACE versions used byte-identical archives and the same lookup algorithm.")


def render(report):
    days = report['days']
    sums = [c for d in days.values() for c in d['cases'] if c['group']=='sum']
    def span(name):
        vals = [s[name] for s in sums]
        return f'{min(vals):.2f}–{max(vals):.2f}×'
    def total(k):
        return sum(d['bytes'][k] for d in days.values())
    lines = ['# Original BACE 0.2.0-dev · projection comparison', '',
             f"Across {sum(d['rows'] for d in days.values()):,} messages, both BACE writers "
             f"produced identical files totaling {total('v020'):,} bytes. The Parquet files "
             f"totaled {total('pq262'):,} bytes. BACE saved {1-total('v020')/total('pq262'):.1%}.", '',
             '## Sum of add-order shares', '',
             f"Median time ratios across the four session and cache combinations were "
             f"{span('old_over_new')} for 0.1.1 / 0.2.0-dev and {span('parquet_over_new')} "
             'for Parquet / 0.2.0-dev. Six measurements per cell. RSS is the highest process '
             'peak. OS bytes are median per-process disk counters.', '',
             '| Year | File cache | Reader | File bytes | Median ms | Min–max ms | OS bytes | Peak MiB |',
             '|---|---|---|---:|---:|---:|---:|---:|']
    lookups = ['', '## One stock for one second', '',
               'Fixed and AAPL opening windows are separate. Each window has 12 trials per reader. '
               'Percentiles use individual calls. The last column counts windows where the '
               '0.2.0-dev median beat Parquet. All latencies are in milliseconds.', '',
               '| Year | Cache | Windows | Reader | Calls | p50 | p95 | p99 | Max | OS bytes | Peak MiB | Wins |',
               '|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|']
    for year, day_data in days.items():
        for c in day_data['cases']:
            for k, s in c['readers'].items():
                start = f"| {year} | {c['cache']} |"
                end = f"{s['median_disk_B']:,.0f} | {s['peak_rss_B']/2**20:.1f} |"
                if c['group'] == 'sum':
                    lines.append(f"{start} {LABEL[k]} | {day_data['bytes'][k]:,} | "
                                 f"{s['p50_ms']:.2f} | {s['min_ms']:.2f}–{s['max_ms']:.2f} | {end}")
                else:
                    wins = f"{c['window_wins_vs_parquet']}/{WINDOWS[c['group']]}" if k=='v020' else '—'
                    name = 'Fixed' if c['group']=='frozen' else 'AAPL'
                    lookups.append(f"{start} {name} | {LABEL[k]} | {s['n']} | {s['p50_ms']:.3f} | "
                                   f"{s['p95_ms']:.3f} | {s['p99_ms']:.3f} | {s['max_ms']:.3f} | {end} {wins} |")
    return '\n'.join(lines + lookups) + '\n'


def files(root):
    report = summarize(root)
    return {'summary.json': json.dumps(report, indent=2, allow_nan=False)+'\n',
            'results.md': render(report)}


def audit():
    report = summarize(EVIDENCE)
    check(headline(report) in (ROOT/'STUDIES.md').read_text(), 'Projection headline mismatch')
    plan = json.loads((EVIDENCE/'plan.json').read_text())
    for year in report['days']:
        proof = json.loads((EVIDENCE/year/'verified.json').read_text())
        ref = json.loads((ROOT/'evidence/preflight'/year/'verified.json').read_text())
        check(proof['executable'] == plan['binary_011'] == ref['executable'], 'wrong frozen binary')
        for key in ('original', 'pq262'):
            check(ref['readers'][key] == proof['readers'][key], 'different reference archive')
    for name, content in files(EVIDENCE).items():
        check((EVIDENCE/name).read_text() == content, f'Projection evidence mismatch in {name}')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('work', type=Path)
    path = parser.parse_args().work
    for filename, data in files(path).items():
        with (path/filename).open('x') as dest:
            dest.write(data)
