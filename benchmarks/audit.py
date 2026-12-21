"""Recompute the historical Pcodec comparison from saved observations. No feed or compiler needed."""
import csv
import json
import math
import subprocess
import sys
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / 'evidence'


def check(ok, message):
    if not ok:
        raise ValueError(message)


def csv_rows(path):
    with (DATA / path).open(newline='') as f:
        return list(csv.DictReader(f))


def validate(rows, year, pass_id, totals):
    groups = {k: {} for k in totals}
    for row in rows:
        if (row['year'], row['pass_id']) != (year, pass_id):
            continue
        reader, idx = row['reader'], int(row['window_id'])
        trials = [float(row[f't{i}_ms']) for i in range(10)]
        check(all(math.isfinite(x) and x > 0 for x in trials), 'Invalid latency')
        check(int(row['n']) == 10 and idx not in groups[reader], 'Duplicate or incomplete window')
        check(median(trials) == float(row['p50_ms']), 'Window median mismatch')
        groups[reader][idx] = trials

    report = {}
    for key, windows in groups.items():
        check(set(windows) == set(range(24)), 'Missing window')
        all_ms = sorted(t for trials in windows.values() for t in trials)
        record = totals[key]
        stats = [median(all_ms), all_ms[math.ceil(.95 * len(all_ms))-1],
                 all_ms[math.ceil(.99 * len(all_ms))-1], all_ms[-1]]
        check(len(all_ms) == record['n'] and stats == [record[f'{k}_ms'] for k in
              ('p50', 'p95', 'p99', 'max')], f'{year} {key} percentiles differ')
        wins = 'Reference'
        for other, reference in groups.items():
            if key == other:
                continue
            losses = [i for i in range(24) if median(windows[i]) >= median(reference[i])]
            saved = record['vs_' + other]
            check(len(losses) + saved['median_wins'] == 24 and
                  losses == [x['window_id'] for x in saved['not_faster']], 'Unmatched windows')
            if other == 'direct':
                wins = f'{24-len(losses)}/24'
        report[key] = (stats[0], stats[2], wins)
    return report


def main():
    source = json.loads((DATA / 's5live-measured.json').read_text())
    fresh = json.loads((DATA / 'unified-cold.json').read_text())
    specs = json.loads((ROOT / 'benchmarks/sessions.json').read_text())
    rows = csv_rows('s5live-windows.csv')
    paired = csv_rows('unified-windows.csv')
    trace = csv_rows('s5live-phases.csv')
    lines = ['| Session | Reader | Archive MB | Decode MB/s (1 / 4) | Raw ingest MB/s (1 / 4) | Cold p50 ms | Cold p99 ms | Wins vs Direct |',
             '|---|---|---:|---:|---:|---:|---:|---:|']
    notes = []
    for year in ('2019', '2021'):
        run = source['years'][year]
        spec = specs[year]
        check(run['checked']['wire_verified'] and run['events'] == spec['rows'] ==
              run['checked']['rows'] and run['raw_B'] == spec['to']-spec['from'], 'Wrong input')
        report = validate(rows, year, 's5live-cold', run['cold']['s5live-cold']['results'])
        new = validate(paired, year, 's6unified-cold', fresh['years'][year])

        def decoded(name):
            sample = run['s5live_typed'][name]
            rate = median(sample['all_MB_s'])
            check(len(sample['all_MB_s']) == 3 and rate == sample['median_MB_s'], 'Decode mismatch')
            return f'{rate:,.0f}'

        def ingest(workers):
            measurement = run['raw_ingest'][f's5live-write{workers}']
            rate = run['raw_B'] * 1000 / measurement['ingest_ns']
            check(math.isclose(rate, measurement['raw']), 'Ingest mismatch')
            return f'{rate:.0f}'

        prior = run['historical_ingest']
        bace = decoded('s5live-v1-1') + ' / ' + decoded('s5live-v1-4')
        direct = decoded('s5live-pco-1') + ' / ' + decoded('s5live-pco-4')
        rates = ingest(1) + ' / ' + ingest(4)
        for key, name, decode, raw in [
            ('prior', 'Previous BACE', decoded('current-v1-1') + ' / —', f"{prior['BACE v1']:.0f} / —"),
            ('candidate', 'BACE Latest', bace, rates),
            ('edge', 'BACE Edge', bace, rates),
            ('direct', 'Direct Pcodec 0', direct, f"{prior['Pcodec 0 / 16,384']:.0f} / —"),
        ]:
            size = run['direct_B' if key == 'direct' else 'v1_B'] / 1e6
            p50, p99, wins = report[key]
            lines.append(f'| {year} | {name} | {size:,.2f} | {decode} | {raw} | {p50:.3f} | {p99:.3f} | {wins} |')
        phase, = (x for x in trace if x['year'] == year and x['operation'] == 'full typed scan with Pcodec attribution' and x['reader'] == 's5livetrace-v1-1')
        share = float(phase['pcodec_ms']) / float(phase['total_ms'])
        notes.append(f"{year}  Unified vs Direct  {new['unified'][2]}  "
                     f"p50 {new['unified'][0]:.3f} / {new['direct'][0]:.3f} ms  "
                     f"p99 {new['unified'][1]:.3f} / {new['direct'][1]:.3f} ms  "
                     f"Historical Pcodec share {share:.1%}")
    table = '\n'.join(lines)
    print(table, *notes, sep='\n')
    subprocess.run([sys.executable, "-B", str(ROOT / "benchmarks" / "release_results.py"), "--check"], check=True)
    import release_audit
    release_audit.main()
    import projection_report
    projection_report.audit()
    import range_report
    range_report.audit()
    import placement_report
    placement_report.audit()
    import ap1_report
    ap1_report.audit()
    import order_report
    order_report.audit()
    print('Checked individual order timings, cache state, trial schedule and restoration records.')
    print('Checked 0.2.0 projection evidence against the frozen archives and all trials.')
    check(table in (ROOT / 'HISTORICAL.md').read_text(), 'HISTORICAL.md differs from the measurements')


if __name__ == '__main__':
    try:
        main()
    except (ValueError, OSError, KeyError, IndexError) as exc:
        raise SystemExit(f'Evidence check failed: {exc}')
