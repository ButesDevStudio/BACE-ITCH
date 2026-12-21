"""Recompute release summaries from recorded, price-free measurements."""
import json
from pathlib import Path
from statistics import median
from collections import defaultdict
from itertools import permutations, product
import sys

import summarize_latency
import summarize_sums
from reproduce import fingerprint, require

ROOT = Path(__file__).resolve().parents[1]
D = ROOT / 'evidence' / 'preflight'
YEARS = ('2019', '2021')
NAMES = {'original': 'Original BACE', 'pq65': 'Parquet 65K', 'pq262': 'Parquet 262K'}


def load(p):
    return json.loads(p.read_bytes())


def md(headings, rows, labels=1):
    all_rows = [headings, ['---'] * labels + ['---:'] * (len(headings) - labels), *rows]
    require(all(len(r) == len(headings) for r in rows), 'table dimensions')
    return '\n'.join('| ' + ' | '.join(map(str, r)) + ' |' for r in all_rows)


def restore_rows():
    records = [json.loads(s) for s in (D/'restore.jsonl').read_text().splitlines()]
    table = []
    expected = dict(baseline=1, old_parallel=4, candidate=4)
    require(len(records)==18, 'expected 18 timed restorations')
    for y in YEARS:
        values = []
        for method, workers in expected.items():
            r = [t for t in records if t['reader']==method and t['year']==y]
            require(sorted(t['rep'] for t in r)==[0,1,2] and sorted(t['pos'] for t in r)==[0,1,2],
                    'restore schedule changed')
            require(all(t['workers']==workers and t['source_verified'] and t['ns']>0 and t['rss']>0
                        for t in r), 'incomplete restoration')
            values.append((median(t['ns'] for t in r)/1e9,max(t['rss'] for t in r)/1048576))
        (old, old_mem), (parallel, par_mem), (new, new_mem) = values
        require(new < old*.85 and new <= parallel*1.1 and new_mem < 160, 'restore gate failed')
        table.append([y,f'{old:.3f}',f'{parallel:.3f}',f'{new:.3f}',f'{old/new:.2f}×',
                      f'{old_mem:.1f}',f'{par_mem:.1f}',f'{new_mem:.1f}'])
    return md(['Session','Old 1 worker, s','Old 4 workers, s','New default, s','Old default / new',
               'Old 1, MiB','Old 4, MiB','New, MiB'],table)


def checked_sources():
    spec = load(ROOT/'benchmarks/sessions.json')
    prior = load(ROOT/'evidence/s5live-measured.json')['years']
    verification = {y:load(D/y/'verified.json') for y in YEARS}
    build = load(D/'plan.json')
    require(build['reps']=={'frozen':36,'AAPL':36} and build['sums']==6, 'wrong trial counts')
    require(build['preflight']==fingerprint(ROOT/'benchmarks/preflight.py'),'runner changed')
    for y,v in verification.items():
        require(v['source_sha256']==spec[y]['sha256'] and v['rows']==spec[y]['rows']
                and v['source_bytes']==spec[y]['to']-spec[y]['from']
                and v['executable']==build['binary'], 'session or build differs')
        require(v['readers']['original']['sha256']==prior[y]['sha256']
                and v['readers']['original']['bytes']==prior[y]['v1_B'], 'v1 archive drift')
        require(v['nonempty']=={'frozen':24,'AAPL':16}, 'unexpected empty query')
        require(all(v['readers'][k]['wire_checked']==v['source_bytes'] for k in NAMES),
                'missing full source comparison')
    samples=[]
    for date in ('2021-07-13','2026-06-12'):
        r=load(D/('holdout-'+date+'.json'))
        require(r['verified'] and r['distinct_binaries'] and r['binary_sha256']['candidate']==build['binary']
                and r['rows']==2097152 and r['query_windows']==1,'sample identity')
        require(r['checks']==dict(archive_comparisons=3, cross_reader_verifications=2,
            four_worker_wire_scans=2, query_comparisons=2, restores_1_worker=2,
            restores_4_worker=2, verified_conversions=4),'sample verification incomplete')
        samples.append([date,f"{r['rows']:,}",f"{r['source_bytes']:,}",f"{r['archive_bytes']:,}"])
    return verification,md(['Prefix date','Events','Source B','BACE B'],samples)


def within_windows(raw):
    """Compare medians within windows. Quantiles pooled across windows can hide skew."""
    times = defaultdict(dict)
    for line in raw.splitlines():
        r = json.loads(line)
        key = tuple(r[k] for k in ('cache', 'group', 'year', 'idx', 'reader'))
        times[key][r['rep']] = (r['ns'], r['pos'])
    wanted = set(permutations(range(3)))
    medians = defaultdict(list)
    for mode, group in product(('cold', 'warm'), ('frozen', 'AAPL')):
        for year, idx in product(YEARS, range(summarize_latency.WINDOWS[group])):
            runs = [times[mode, group, year, idx, reader] for reader in NAMES]
            orders = [tuple(r[i][1] for r in runs) for i in range(36)]
            require(all(orders.count(p) == 6 for p in wanted), 'reader permutations unbalanced')
            base, *alternatives = (median(t[0] for t in r.values()) for r in runs)
            for name, other in zip(('pq65', 'pq262'), alternatives, strict=True):
                medians[mode, group, name].append(other/base)
    rows = []
    for (mode, group, name), values in medians.items():
        rows.append([mode, group, NAMES[name], len(values), sum(x > 1 for x in values),
                     sum(x >= 5.8 for x in values), f'{min(values):.2f}×', f'{median(values):.2f}×'])
    return md(['Cache','Windows','Comparator','Count','BACE faster','At least 5.8×',
               'Smallest ratio','Median ratio'], rows, 3)


def cold_spike(raw):
    """Pair each OS-cold call with the same window, repetition and fixed 262K layout."""
    trials = defaultdict(dict)
    for line in raw.splitlines():
        r = json.loads(line)
        if r['cache'] == 'cold':
            key = r['year'], r['group'], r['idx'], r['rep']
            trials[key][r['reader']] = r['ns']
    wins = sum(t['original'] < t['pq262'] for t in trials.values())
    ties = sum(t['original'] == t['pq262'] for t in trials.values())
    key, r = max(trials.items(), key=lambda pair: pair[1]['original']-pair[1]['pq262'])
    year, group, idx, rep = key
    symbol, clock = window_name(load(ROOT/'benchmarks/sessions.json'), year, group, idx)
    subset = [t['original'] for k,t in trials.items() if k[:3] == key[:3]]
    detail = [json.loads(line) for line in raw.splitlines()]
    counts = {(t['blocks'],t['requested_B'],t['disk_B']) for t in detail
              if (t['year'],t['group'],t['idx'],t['reader'],t['cache'])
              == (year,group,idx,'original','cold')}
    require(len(counts)==1 and len(subset)==36, 'review the outlier explanation')
    blocks, requested, disk = counts.pop()
    return (f"**Known cold lookup delay.** Including the AAPL opening windows, BACE finished "
            f"sooner on {wins:,} of {len(trials):,} matched calls against Parquet 262K, with {ties} ties. "
            f"The largest delay relative to Parquet occurred in {year} for {symbol} at {clock} ET "
            f"(repetition {rep}). BACE took {r['original']/1e6:.3f} ms and Parquet took "
            f"{r['pq262']/1e6:.3f} ms. BACE’s median for this second was {median(subset)/1e6:.3f} ms. "
            f"All {len(subset)} BACE calls touched {blocks} blocks, requested {requested:,} bytes "
            f"and recorded {disk:,} bytes on the OS disk counter. The logs cannot identify "
            "what delayed that call.")


def window_name(spec, year, group, idx):
    if group == 'frozen':
        query = spec[year]['queries'][idx]
        symbol = query['symbol'].to_bytes(8, 'big').decode('ascii').strip()
        start = query['start']
    else:
        symbol, start = 'AAPL', (34200 + idx)*10**9
    h, rem = divmod(start, 3600*10**9)
    m, rem = divmod(rem, 60*10**9)
    sec, frac = divmod(rem, 10**9)
    clock = f'{h:02}:{m:02}:{sec:02}.{frac:09}'.rstrip('0').rstrip('.')
    return symbol, clock


def slowest_calls(raw):
    """Identify the actual slowest Original lookup in every stratum, including warm."""
    buckets = defaultdict(list)
    for line in raw.splitlines():
        r = json.loads(line)
        if r['reader'] == 'original':
            buckets[r['year'], r['cache'], r['group']].append(r)
    spec = load(ROOT/'benchmarks/sessions.json')
    out = []
    for (year, mode, group), rows in sorted(buckets.items()):
        worst = max(rows, key=lambda x: x['ns'])
        idx = worst['idx']
        symbol, clock = window_name(spec, year, group, idx)
        window = [r for r in rows if r['idx']==idx]
        usual = median(r['ns'] for r in window)/1e6
        require(len({(r['requested_B'],r['blocks']) for r in window})==1,
                'request shape varied at a fixed window')
        out.append([year, mode, group, symbol, clock, worst['rep'], f'{usual:.4f}',
                    f"{worst['ns']/1e6:.4f}", worst['blocks'],
                    f"{worst['requested_B']:,}", f"{worst['disk_B']:,}"])
    return md(['Year','Cache','Group','Stock','Start ET','Rep','Window p50 ms',
               'Max ms','Blocks','Requested B','OS disk B'], out, 5)


def timing_control(raw, v):
    """Recheck both runs without selecting timings from the retired run."""
    first = D/'timing-audit'
    version = load(first/'plan.json')
    aligned = load(D/'plan.json')
    require(version.pop('binary') != aligned.pop('binary') and version == aligned,
            'expected a new binary and unchanged schedule')
    # Original plans retain the hash recorded before two private revision IDs
    # were removed from the rollback note. Verify the public copy separately.
    require(version['rule'] == 'b5d52abf0156ce90c45be1c36a855ab80341e107d24703121a61b32cb06d049c',
            'original rule fingerprint changed')
    require(fingerprint(D/'rules.json') == 'dc61a25cb9716d22f65e09cde4e4d401327c094bd28e7b86aa83f74aa034fd59',
            'release copy of rules changed')
    for y, current in v.items():
        previous = load(first/y/'verified.json')
        require(previous.pop('executable') == load(first/'plan.json')['binary'] and
                previous == {k:x for k,x in current.items() if k != 'executable'},
                'workload or archive mismatch across runs')
    def work(line):
        r = json.loads(line)
        return tuple(r[k] for k in ('year','reader','cache','group','idx','rep','pos',
                                    'exact','requested_B','blocks'))
    old = (first/'latency.jsonl').read_bytes()
    for a, b in zip(old.splitlines(), raw.splitlines(), strict=True):
        require(work(a) == work(b), 'lookup work changed across runs')
    legacy = summarize_latency.summarize(old, {'frozen':36, 'AAPL':36})
    require(legacy == load(first/'latency_summary.json') and
            summarize_latency.render(legacy) == (first/'latency.md').read_text(),
            'initial lookup record differs')
    sums = summarize_sums.summary(first/'sums.jsonl')
    require(sums == load(first/'sums_summary.json') and
            summarize_sums.render(sums) == (first/'sums.md').read_text(),
            'initial sum record differs')


def tables():
    v, samples = checked_sources()
    raw = (D/'latency.jsonl').read_bytes()
    timing_control(raw, v)
    report=summarize_latency.summarize(raw,{'frozen':36,'AAPL':36})
    require(report==load(D/'latency_summary.json'), 'lookup aggregate differs')
    require(summarize_latency.render(report)==(D/'latency.md').read_text(), 'lookup report differs')
    sums=summarize_sums.summary(D/'sums.jsonl')
    require(sums==load(D/'sums_summary.json'),'sum aggregate differs')
    require(summarize_sums.render(sums)==(D/'sums.md').read_text(), 'sum report differs')
    def find(reader,year,cache,group):
        row,=[r for r in report['results'] if (r['reader'],r['year'],r['cache'],r['group'])==
              (reader,year,cache,group)]
        return row
    def sum_ms(reader,y,mode):
        row,=[r for r in sums if (r['reader'],r['year'],r['cache'])==(reader,y,mode)]
        return row['ms']
    rows=[]
    ratios=[]
    for y in YEARS:
        for k,name in NAMES.items():
            b=v[y]['readers'][k]['bytes']
            p=find(k,y,'cold','frozen')
            w=find(k,y,'warm','frozen')
            rows.append([y,name,f'{b:,}',f"{w['p50_ms']:.3f}",f"{p['p50_ms']:.3f}",
                         f"{p['p99_ms']:.3f}",f"{sum_ms(k,y,'cold'):.1f}"])
    for condition in ('cold','warm'):
        for group in ('frozen','AAPL'):
            orig=find('original','pooled',condition,group)
            for k in ['pq65','pq262']:
                other=find(k,'pooled',condition,group)
                ratios.append([condition,group,NAMES[k],orig['n'],
                    *[f'{other[m]/orig[m]:.2f}×' for m in ('p50_ms','p95_ms','p99_ms','p999_ms','max_ms')]])
    size={k:sum(r['readers'][k]['bytes'] for r in v.values()) for k in NAMES}
    penalties = [x['original_time_over_reader'] for x in sums if x['reader']=='pq262']
    cold = [find('pq262',y,'cold','frozen')['p50_ms'] /
            find('original',y,'cold','frozen')['p50_ms'] for y in YEARS]
    w = [find(k,'pooled','warm','frozen')['p50_ms'] for k in ('original','pq262')]
    totals = (f"Across {sum(r['rows'] for r in v.values()):,} events, Original BACE used "
              f"**{100*(1-size['original']/size['pq262']):.1f}% less space** than Parquet with "
              "262,144 rows per group. Both formats reproduced every source byte.\n\n"
              f"**One stock for one second.** On the 24 fixed windows per date, Parquet 262K’s "
              f"median cold lookup took {cold[0]:.2f}× as long in 2019 and {cold[1]:.2f}× "
              f"as long in 2021. Pooling the warm calls across both dates, the median was "
              f"{w[0]:.4f} ms for BACE and {w[1]:.4f} ms for Parquet, a **{w[1]/w[0]:.2f}×** "
              "ratio. Both readers reopened the file on every call. This test excludes "
              "applications that keep file metadata open.\n\n"
              f"**Weak spot.** Summing one field across a 90-minute session took BACE "
              f"**{min(penalties):.1f}–{max(penalties):.1f}× as long** as Parquet 262K across cold "
              "and warm runs. BACE reconstructs a 21-column batch to sum one field. "
              "Parquet reads only the requested column.")
    scan = []
    for y, mode in product(YEARS, ('cold','warm')):
        bace = sum_ms('original',y,mode)
        other = sum_ms('pq262',y,mode)
        scan.append([y,mode,f'{bace:.3f}',f'{other:.3f}',f'{bace/other:.3f}×'])
    scan_table = md(['Date','File cache','BACE ms','Parquet 262K ms','BACE / Parquet'],scan,2)
    body=md(['Year','Reader','Archive B','Warm lookup p50 ms','Cold lookup p50 ms',
             'Cold lookup p99 ms','Cold sum median ms'],rows,2)
    ratio=md(['Cache','Windows','Comparator','Calls per reader','p50','p95','p99','p99.9','Max'],
             ratios,3)
    return dict(headline=totals, scans=scan_table, windows=within_windows(raw), outlier=cold_spike(raw), spikes=slowest_calls(raw), primary=body, ratios=ratio, restore=restore_rows(), samples=samples)


def main():
    items=tables()
    readme = (ROOT/'STUDIES.md').read_text()
    report = (ROOT/'BENCHMARKS.md').read_text()
    for name, table in items.items():
        text = readme if name in ('headline','outlier','primary','restore') else report
        require(table in text, 'Report discrepancy in '+name)
    print(items['primary'])
    print('Checked lookup order, integer answer flags, page residency, session sums, restore and holdout records.')


if __name__=='__main__':
    try:
        main()
    except (KeyError,ValueError,OSError) as exc:
        sys.exit(f'Preflight audit failed: {exc}')
