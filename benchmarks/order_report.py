"""Recompute the individual-record comparison from saved trials, without a feed."""
import argparse
import json
from pathlib import Path
import statistics
from order_bench import requests, whole_cases, summarize, require

DATA = Path(__file__).resolve().parents[1] / 'evidence' / 'orders'
LABELS = {'fixed':'1 second', 'open':'AAPL open 1 s', 'minute':'1 minute',
          'five_minutes':'5 minutes', 'miss':'Empty'}


def render(root):
    archive, table, detail = [], [], []
    lower_time = {'cold':0, 'warm':0}
    more_reads = cold_no_reads = warm_reads = 0
    rows = source_bytes = windows = results = trials = 0
    binary = None
    sessions = json.loads(Path(__file__).with_name('sessions.json').read_text())
    for year in ('2019','2021','whole'):
        label = '2020 full' if year == 'whole' else year + ' slice'
        path = root / year
        proof = json.loads((path/'verified.json').read_text())
        restore = json.loads((path/'restore.json').read_text())
        binary = binary or proof['binary']
        require(proof['binary'] == binary == restore['binary'] and proof['full_byte_match']
                and proof['cli_wire_and_json'] and restore['restore_byte_match']
                and proof['wire_bytes_per_reader'] == restore['bytes']
                and proof['rows'] == restore['messages'] and proof['sha256'] == restore['sha256'],
                'inconsistent verification records')
        if year != 'whole':
            spec = sessions[year]
            require(proof['sha256']==spec['sha256'] and proof['rows']==spec['rows'],
                    'wrong session')
        expected = requests(sessions[year]['queries']) if year != 'whole' else whole_cases()
        require(proof['cases'] == list(map(list,expected)), 'unexpected cases')
        data = summarize(path)
        require(data == json.loads((path/'summary.json').read_text()), 'summary differs')
        observations = [json.loads(line) for line in (path/'orders.jsonl').read_text().splitlines()]
        cold_no_reads += sum(r['cache']=='cold' and not r['disk_B'] for r in observations)
        warm_reads += sum(r['cache']=='warm' and r['disk_B']>0 for r in observations)
        rows += proof['rows']
        source_bytes += proof['wire_bytes_per_reader']
        windows += data['windows']
        results += data['orders']
        trials += data['trials']
        ab = proof['archives']['bace']['bytes']
        pq = proof['archives']['parquet']['bytes']
        archive.append(f"| {label} | {proof['rows']:,} | {proof['wire_bytes_per_reader']:,} | "
                       f"{ab:,} | {pq:,} | {1-ab/pq:.1%} |")
        for group, name in LABELS.items():
            ids = [i for i,c in enumerate(expected) if c[0]==group]
            if not ids:
                continue
            counts = [proof['counts'][i] for i in ids]
            line = f"| {label} | {name} | {len(ids)} | {sum(counts):,} |"
            for mode in ('cold','warm'):
                m = {r['reader']:r for r in data['results']
                     if r['group']==group and r['cache']==mode}
                b,p = m['bace'],m['parquet']
                wins = 0
                for i in ids:
                    pair = [r for r in observations if r['idx']==i and r['cache']==mode]
                    require(len({r['output_B'] for r in pair})==1 and
                            38*proof['counts'][i]<=pair[0]['output_B']<=42*proof['counts'][i],
                            'wrong result size')
                    medians = [statistics.median(r['ns'] for r in pair if r['reader']==k)
                               for k in ('bace','parquet')]
                    wins += medians[0]<medians[1]
                    if mode=='cold':
                        disk = [statistics.median(r['disk_B'] for r in pair if r['reader']==k)
                                for k in ('bace','parquet')]
                        more_reads += disk[0] > disk[1]
                lower_time[mode] += wins
                line += f" {b['p50_ms']:.3f} | {p['p50_ms']:.3f} | {wins}/{len(ids)} |"
                for reader,r in m.items():
                    detail.append(f"| {label} | {name} | {mode} | {reader} | {r['calls']} | "
                                  f"{r['p50_ms']:.3f} | {r['p95_ms']:.3f} | {r['p99_ms']:.3f} | "
                                  f"{r['max_ms']:.3f} | {r['peak_rss_B']/2**20:.2f} | "
                                  f"{r['median_requested_B']:,.0f} | {r['median_disk_B']:,.0f} |")
            table.append(line)
    return '\n'.join([
        '# Individual displayed order retrieval', '',
        f'Both readers matched the original framed ITCH bytes on {trials:,} timed queries. '
        f'The {windows} windows returned {results:,} records counting each window once. '
        'Overlapping windows can include the same order. The CLI also passed separate '
        'JSON and binary output checks for every window.', '',
        f'All {rows:,} messages were reconstructed from each archive and checked against '
        f'{source_bytes:,} source bytes. Separate BACE file restores matched byte for byte.', '',
        '| Dataset | Messages | Source bytes | BACE AP1 bytes | Parquet bytes | BACE space saved |',
        '|---|---:|---:|---:|---:|---:|', *archive, '',
        '## Median elapsed time in milliseconds', '',
        'Each timing runs from file open through materializing all matching A/F records in '
        'exchange order in RAM and closing the file. Terminal output, JSON formatting, '
        'process startup and comparison to raw data are excluded. Wins count windows '
        'where the BACE median was lower across six calls per reader and cache state.', '',
        '| Dataset | Window | Windows | Records | Cold BACE | Cold Parquet | Cold wins | Warm BACE | Warm Parquet | Warm wins |',
        '|---|---|---:|---:|---:|---:|---:|---:|---:|---:|', *table, '',
        f"BACE had the lower median on {lower_time['cold']}/{windows} cold windows and "
        f"{lower_time['warm']}/{windows} warm windows. It incurred more median OS disk "
        f"bytes on {more_reads}/{windows} cold windows. All window categories, including "
        "empty results, count here.", '',
        f"Of the cold calls, {cold_no_reads} had zero OS disk bytes. Of the warm calls, "
        f"{warm_reads} incurred OS disk reads.", '',
        '## Latency, memory and reads', '',
        'Percentiles pool individual calls per row. p95 and p99 use nearest ranks. '
        'Small samples often put p99 at the maximum. Peak RSS is the highest child '
        'process high-water mark through materialization. Both byte columns are medians. '
        'The macOS disk counter includes read-ahead. It cannot measure physical NAND traffic.', '',
        '| Dataset | Window | Cache | Reader | Calls | p50 ms | p95 ms | p99 ms | Max ms | Peak MiB | Requested B | OS disk B |',
        '|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|',
        *detail,'','[Benchmark protocol](../../BENCHMARKS.md#individual-order-records) · '
        '[2019 trials](2019/orders.jsonl) · [2021 trials](2021/orders.jsonl) · '
        '[Full-day trials](whole/orders.jsonl)', ''
    ])


def audit():
    require(render(DATA) == (DATA/'results.md').read_text(), 'order results differ')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('root', type=Path)
    print(render(parser.parse_args().root), end='')
