"""Check the AP1 page and lookup comparison against the measured trials."""
import argparse
import json
from collections import defaultdict
from pathlib import Path
from statistics import median

from range_report import ROOT, WINDOWS, check, paired_days, stats

STORE = ROOT / 'evidence/ap1'
IDS = ('current', 'candidate', 'pq262')
LABEL = dict(zip(IDS, ('AP1 1d84ba0', 'AP1 revised', 'Parquet 262K'), strict=True))


def load(path):
    return json.loads(path.read_text())


def window_results(root, year):
    # Keep every per-window median, including zero, ties and opening spikes.
    calls = defaultdict(list)
    for line in (root/year/'trials.jsonl').read_text().splitlines():
        r = json.loads(line)
        if r['group'] in WINDOWS:
            calls[r['cache'], r['group'], r['idx'], r['reader']].append(r)
    out = []
    for mode in ('cold', 'warm'):
        for group, n in WINDOWS.items():
            for idx in range(n):
                info = {}
                for k in IDS:
                    rows = calls[mode, group, idx, k]
                    check(len(rows) == 12 and len({r['blocks'] for r in rows}) == 1,
                          'window coverage changed')
                    info[k] = dict(blocks=rows[0]['blocks'],
                                   requested_B=median(r['requested_B'] for r in rows),
                                   disk_B=median(r['disk_B'] for r in rows),
                                   p50_ms=median(r['ns'] for r in rows)/1e6,
                                   max_ms=max(r['ns'] for r in rows)/1e6)
                current, revised = [calls[mode, group, idx, k] for k in IDS[:2]]
                deltas = [b['ns']-a['ns'] for a,b in zip(current, revised, strict=True)]
                out.append(dict(cache=mode, group=group, idx=idx, readers=info,
                                paired_delta_ns=deltas, median_paired_delta_ns=median(deltas)))
    return out


def summary(root):
    days, pooled = paired_days(root, IDS)
    pages = load(root/'footprint.json')
    for year, d in days.items():
        a, b = [pages[year][k] for k in IDS[:2]]
        check(a['archive_bytes'] == d['bytes']['current'] ==
              b['archive_bytes'] == d['bytes']['candidate'] and
              a['blocks'] == b['blocks'] == (d['rows'] + 65535)//65536 and
              a['quantity_payload_bytes'] == b['quantity_payload_bytes'] and
              b['lookup_pages'] <= b['prior_lookup_pages'], 'invalid comparison footprint')
        d['windows'] = window_results(root, year)
        for case in d['cases']:
            r = case['readers']
            if case['group'] != 'sum':
                subset = [x['readers'] for x in d['windows'] if x['group'] == case['group']
                          and x['cache'] == case['cache']]
                diffs = [ns for x in d['windows'] if x['cache'] == case['cache']
                         and x['group'] == case['group'] for ns in x['paired_delta_ns']]
                case['median_paired_delta_us'] = median(diffs)/1e3
                case['windows_higher_disk'] = sum(x['candidate']['disk_B'] > x['current']['disk_B']
                                                   for x in subset)
            case['changes_vs_current'] = {
                k: r['candidate'][k] - r['current'][k] for k in
                ('p50_ms', 'max_ms', 'median_disk_B', 'peak_rss_B', 'p99_ms')
                if k != 'p99_ms' or case['group'] != 'sum'}
    cases = [c for d in days.values() for c in d['cases']]
    scans = [c for c in cases if c['group'] == 'sum']
    lookups = [c['readers'] for c in cases if c['group'] != 'sum']
    gates = dict(no_archive_growth=all(d['bytes']['candidate'] == d['bytes']['current']
                                      for d in days.values()),
                 scans_below_parquet_disk=all(c['read_multiple'] < 1 for c in scans if c['cache']=='cold'),
                 all_medians_beat_parquet=all(c['parquet_over_new'] > 1 for c in cases),
                 all_scan_medians_beat_ap1=all(c['old_over_new'] > 1 for c in scans))
    for key in ('p50_ms','p99_ms','max_ms'):
        gates['all_lookups_no_higher_'+key] = all(r['candidate'][key] <= r['current'][key]
                                                for r in lookups)
    return dict(days=days, fixed_pooled=pooled, pages=pages, gates=gates)


def headline(r):
    cases = [c for d in r['days'].values() for c in d['cases']]
    cold = [c for c in cases if c['group']=='sum' and c['cache']=='cold']
    ratios = [c['parquet_over_new'] for c in cases if c['group']=='sum']
    disk = [c['read_reduction'] for c in cold]
    pq = [c['read_multiple'] for c in cold]
    return (f"With the file cache cleared, the revised layout reduced macOS disk bytes for the "
            f"submitted-share scan by {min(disk):.1%}–{max(disk):.1%} versus AP1 at `1d84ba0`. "
            f"It read {pq[0]:.3f}× the Parquet bytes in 2019 and {pq[1]:.3f}× in 2021. "
            f"Across cold and warm runs the tested Parquet reader took {min(ratios):.2f}–"
            f"{max(ratios):.2f}× as long to return the same sum.")


def render(r):
    total = lambda k: sum(d['bytes'][k] for d in r['days'].values())
    rows = sum(d['rows'] for d in r['days'].values())
    cases = [c for d in r['days'].values() for c in d['cases'] if c['group'] != 'sum']
    wins = sum(c['paired_wins_vs_parquet'] for c in cases)
    n = sum(c['readers']['candidate']['n'] for c in cases)
    lines = ['# Original BACE · AP1 placement and lookup checks', '', headline(r), '',
             f"The two AP1 builds each used {total('candidate'):,} bytes for {rows:,} events. "
             f"Parquet used {total('pq262'):,} bytes. BACE used "
             f"{1-total('candidate')/total('pq262'):.1%} less space. All three readers matched "
             'the original source bytes on these two 90-minute development slices.', '',
             '## Submitted-share totals and fixed stock windows', '',
             'Cold and warm medians are separate. Scan times cover opening the archive through '
             'summing new displayed orders. Stock lookups use 24 fixed one-second windows per year. '
             'Disk MB are decimal process counters on cold scans. Peak MiB is the highest scan RSS.', '',
             '| Year | Reader | Archive MB | Disk MB | Cold scan ms | Warm scan ms | Cold lookup ms | Warm lookup ms | Peak MiB |',
             '|---|---|---:|---:|---:|---:|---:|---:|---:|']
    scans = ['', '## Scan spread', '', 'Six calls per row, including the slowest call.', '',
             '| Year | Cache | Reader | Archive bytes | OS read bytes p50 | Median ms | Min–max ms | Peak MiB |',
             '|---|---|---|---:|---:|---:|---:|---:|']
    detail = ['', '## Stock lookups including the open', '',
              f"Revised AP1 finished sooner than Parquet on {wins:,} of {n:,} paired lookup calls. "
              'Each window ran 12 times per reader. Percentiles use individual calls. The two wins '
              'columns count lower per-window medians for revised AP1 versus each baseline. '
              'AAPL covers the first 16 seconds of each session.', '',
              '| Year | Cache | Set | Reader | Calls | p50 ms | p95 ms | p99 ms | Max ms | OS bytes p50 | Peak MiB | vs AP1 | vs PQ |',
              '|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|']
    cost = ['', '## What changed', '',
            'Counting 16 KiB file pages models the scan footprint. The independent verifier also '
            'counts the map plus one bucket at a time. It checks every block against the earlier '
            'total, weighting all eight buckets equally. Actual reads depend on demand and read-ahead.', '']
    paired = ['', '## Paired lookup changes', '',
              'Each time difference uses the revised reader minus prior AP1 for the same window '
              'and repetition. Negative means less time. Extra disk counts windows where the median '
              'OS byte count grew. This differs from counting the theoretical pages for each bucket.', '',
              '| Year | Cache | Set | Median difference, µs | Windows with extra disk reads |',
              '|---|---|---|---:|---:|']
    misses = []
    for year, day in r['days'].items():
        a,b = [r['pages'][year][k] for k in IDS[:2]]
        cost.append(f"- {year} went from {a['placed_pages']:,} to {b['placed_pages']:,} scan pages. "
                    f"Of {8*b['blocks']:,} bucket placements, {b['more']:,} needed one more page "
                    f"and {b['fewer']:,} needed fewer.")
        values = {(c['cache'],c['group']):c['readers'] for c in day['cases']}
        for k in IDS:
            cold, warm = [values[m,'sum'][k] for m in ('cold','warm')]
            cs, ws = [values[m,'frozen'][k] for m in ('cold','warm')]
            peak = max(cold['peak_rss_B'],warm['peak_rss_B'])
            lines.append(f"| {year} | {LABEL[k]} | {day['bytes'][k]/1e6:,.2f} | {cold['median_disk_B']/1e6:.2f} | "
                         f"{cold['p50_ms']:.2f} | {warm['p50_ms']:.2f} | {cs['p50_ms']:.3f} | {ws['p50_ms']:.3f} | {peak/2**20:.1f} |")
        for c in day['cases']:
            group = c['group']
            name = 'fixed' if group == 'frozen' else group
            for k, item in c['readers'].items():
                start = f"| {year} | {c['cache']} |"
                if group == 'sum':
                    scans.append(f"{start} {LABEL[k]} | {day['bytes'][k]:,} | {item['median_disk_B']:,.0f} | "
                                 f"{item['p50_ms']:.3f} | {item['min_ms']:.3f}–{item['max_ms']:.3f} | "
                                 f"{item['peak_rss_B']/2**20:.1f} |")
                else:
                    win = (f"{c['wins_vs_current']}/{WINDOWS[group]} | {c['window_wins_vs_parquet']}/{WINDOWS[group]}"
                           if k == 'candidate' else '— | —')
                    detail.append(f"{start} {name} | {LABEL[k]} | {item['n']} | {item['p50_ms']:.4f} | "
                                  f"{item['p95_ms']:.4f} | {item['p99_ms']:.4f} | {item['max_ms']:.4f} | "
                                  f"{item['median_disk_B']:,.0f} | {item['peak_rss_B']/2**20:.1f} | {win} |")
            if group != 'sum':
                paired.append(f"| {year} | {c['cache']} | {name} | {c['median_paired_delta_us']:+.2f} | "
                              f"{c['windows_higher_disk']}/{WINDOWS[group]} |")
            for key in ('p50_ms', 'p99_ms', 'max_ms'):
                if c['changes_vs_current'].get(key, 0) > 0:
                    x,y = [c['readers'][k][key] for k in IDS[:2]]
                    misses.append(f"- {year} {c['cache']} {name} {key[:-3]} increased from "
                                  f"{x:.5f} to {y:.5f} ms ({y/x-1:+.2%}).")
    return '\n'.join(lines + scans + detail + paired + cost + ['', '## Observed slowdowns versus prior AP1', '',
                     'A single maximum is sensitive to scheduling and I/O variation. The comparison '
                     'cannot assign a cause to a single spike.', '', *(misses or ['None observed.']), '',
                     '[Method and reproduction](../../BENCHMARKS.md#ap1-revision) · '
                     '[JSON including each window](summary.json)']) + '\n'


def files(r):
    return {'results.md': render(r), 'summary.json': json.dumps(r,indent=2,allow_nan=False)+'\n'}


def cross_summary(root):
    observations = defaultdict(list)
    counts = defaultdict(set)
    for line in (root/'warm-cross.jsonl').read_text().splitlines():
        r = json.loads(line)
        key = r['year'], r['group'], r['idx'], r['rep']
        counts[key].add((r['blocks'], r['requested_B']))
        check(r['exact'] and r['cache'] == 'warm' and r['pages'] > 0 and
              r['measured_pages'] == r['pages'] == r['expected_pages'], 'bad crossover call')
        observations[r['year'], r['group'], r['engine'], r['layout']].append(r)
    check(len(observations) == 16 and all(len(v)==1 for v in counts.values()), 'bad crossover coverage')
    result = {}
    for year in ('2019','2021'):
        for group, n in WINDOWS.items():
            result[year+' '+group] = cells = {}
            for engine in ('old','new'):
                for layout in ('old','new'):
                    rows = observations[year,group,engine,layout]
                    check(sorted((r['idx'], r['rep']) for r in rows) ==
                          [(i, rep) for i in range(n) for rep in range(8)], 'bad crossover schedule')
                    check(sorted(r['pos'] for r in rows) == [i for i in range(4) for _ in range(n*2)],
                          'unbalanced crossover positions')
                    cells[engine+'-'+layout] = stats(rows)
    return result


def audit():
    r = summary(STORE)
    check(load(STORE/'cross-summary.json') == cross_summary(STORE), 'crossover stats changed')
    for y in r['days']:
        src = ROOT/'evidence/placement'/y
        proof = load(STORE/y/'verified.json')
        legacy = load(src/'place.json')
        check(proof['executable']==legacy['writer'] and proof['readers']['original']['sha256']==legacy['sha256']
              and proof['readers']['pq262']==load(src/'verified.json')['readers']['pq262'], 'baseline drift')
        restore = load(STORE/y/'restore-proof.json')
        check(restore['restore_checked_bytes']==proof['source_bytes'] and restore['raw_slice_sha256']==proof['source_sha256']
              and restore['bidirectional_ap1'] and restore['strict_and_ranges']
              and restore['damage_rejections_per_reader']>0 and restore['cross_lookup_checks']==80, 'restore mismatch')
    check(headline(r) in (ROOT/'STUDIES.md').read_text(), 'headline drift')
    for name, data in files(r).items():
        check((STORE/name).read_text()==data, 'AP1 results differ')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('work', type=Path)
    folder = parser.parse_args().work
    report = summary(folder)
    for name, data in files(report).items():
        with (folder/name).open('x') as f:
            f.write(data)
    if (folder/'warm-cross.jsonl').exists():
        with (folder/'cross-summary.json').open('x') as f:
            json.dump(cross_summary(folder), f, indent=2)
    print(json.dumps(report['gates'], indent=2))
