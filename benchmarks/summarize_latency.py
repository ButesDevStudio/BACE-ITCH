"""Validate the matched Original BACE / Parquet lookup trials and summarize them offline."""

import argparse
from collections import Counter, defaultdict
from hashlib import sha256
from itertools import product
import json
from pathlib import Path
from statistics import median


YEARS = ('2019', '2021')
CACHES = ('cold', 'warm')
WINDOWS = {'frozen': 24, 'AAPL': 16}
READERS = ('original', 'pq65', 'pq262')
LABELS = {'original': 'BACE', 'pq65': 'PQ65', 'pq262': 'PQ262'}
METRICS = ('p50', 'p95', 'p99', 'p999', 'max')
NUMBERS = ('idx', 'rep', 'pos', 'ns', 'disk_B', 'requested_B', 'rss_B', 'blocks',
           'expected_pages', 'measured_pages', 'pages')


def check(condition, message):
    if not condition:
        raise ValueError(message)


def validate(raw, repeats):
    """Validate each observation and the entire predeclared schedule before computing statistics."""
    for group in WINDOWS:
        check(repeats[group] > 0 and repeats[group] % 6 == 0,
              f'{group} repetitions must be a positive multiple of six')
    trials = defaultdict(dict)
    positions = Counter()
    page_counts = {}
    for line_no, line in enumerate(raw.splitlines(), 1):
        row = json.loads(line)
        where = f'Line {line_no}'
        check(isinstance(row, dict), f'{where} is not a JSON object')
        year, cache, group, reader = (row[k] for k in ('year', 'cache', 'group', 'reader'))
        check(year in YEARS and cache in CACHES and group in WINDOWS and reader in READERS,
              f'{where} has an unknown year, cache, group or reader')
        check(all(type(row[k]) is int for k in NUMBERS), f'{where} requires integer measurements')
        idx, rep, pos = row['idx'], row['rep'], row['pos']
        check(0 <= idx < WINDOWS[group] and 0 <= rep < repeats[group] and 0 <= pos < len(READERS),
              f'{where} is outside the planned window, repetition or position range')
        check(row['exact'] is True, f'{where} has no verified exact answer')
        check(row['ns'] > 0 and row['pages'] > 0, f'{where} has invalid time or page count')
        pages = page_counts.setdefault((year, reader), row['pages'])
        check(row['pages'] == pages, f'{where} has a changed archive page count')
        expected = pages if cache == 'warm' else 0
        check(row['measured_pages'] == row['expected_pages'] == expected,
              f'{where} has unverified cache residency')
        key = (year, cache, group, idx, rep)
        triple = trials[key]
        check(reader not in triple and all(t['pos'] != pos for t in triple.values()),
              f'{where} duplicates a reader or position for {key}')
        triple[reader] = row
        positions[year, cache, group, idx, reader, pos] += 1

    groups = defaultdict(list)
    for year, cache, group in product(YEARS, CACHES, WINDOWS):
        for idx in range(WINDOWS[group]):
            for rep in range(repeats[group]):
                key = (year, cache, group, idx, rep)
                triple = trials.get(key, {})
                check(len(triple) == len(READERS), f'Incomplete trial {key}')
                for reader, row in triple.items():
                    for period in (year, 'pooled'):
                        groups[period, cache, group, reader].append(row)
            for reader in READERS:
                counts = [positions[year, cache, group, idx, reader, pos] for pos in range(3)]
                check(counts == [repeats[group] // 3] * 3,
                      f'Unbalanced positions for {(year, cache, group, idx, reader)}')
    return groups


def stats(rows):
    ns = sorted(r['ns'] for r in rows)
    n = len(ns)

    def rank(per_mille):
        return ns[(per_mille * n - 1) // 1000] / 1_000_000

    disk = [r['disk_B'] for r in rows]
    # Negative counters are invalid, never negative byte counts. Keep their latency.
    exceptions = sum(b <= 0 if rows[0]['cache'] == 'cold' else b != 0 for b in disk)
    return dict(n=n, p50_ms=median(ns) / 1_000_000, p95_ms=rank(950), p99_ms=rank(990),
                p999_ms=rank(999), max_ms=ns[-1] / 1_000_000, p999_rank_from_top=1 + n // 1000,
                median_disk_B=median(disk) if min(disk) >= 0 else None,
                disk_exceptions=exceptions, peak_rss_B=max(r['rss_B'] for r in rows))


def ratios(num, den):
    return {k: num[k + '_ms'] / den[k + '_ms'] for k in METRICS}


def summarize(raw, repeats):
    groups = validate(raw, repeats)
    table = {key: stats(rows) for key, rows in groups.items()}
    results, comparisons, skew = [], [], []
    for year, group, cache in product((*YEARS, 'pooled'), WINDOWS, CACHES):
        common = dict(year=year, group=group, cache=cache)
        baseline = table[year, cache, group, 'original']
        for reader in READERS:
            data = table[year, cache, group, reader]
            results.append(dict(**common, reader=reader, **data))
            if reader != 'original':
                comparisons.append(dict(**common, reader=reader, **ratios(data, baseline)))
            if group == 'AAPL':
                other = table[year, cache, 'frozen', reader]
                skew.append(dict(year=year, cache=cache, reader=reader, **ratios(data, other)))
    distinct = [row for row in results if row['year'] != 'pooled']
    return dict(input_sha256=sha256(raw).hexdigest(), windows=WINDOWS, repetitions=repeats,
                observations=sum(row['n'] for row in distinct),
                disk_exceptions=sum(row['disk_exceptions'] for row in distinct),
                results=results, parquet_over_original=comparisons, aapl_over_frozen=skew)


def render(report):
    lines = [
        '# One-stock, one-second lookup latency', '',
        f"{report['observations']:,} matched calls passed the answer, ordering and file-cache checks. "
        'Pooled rows combine individual observations from both dates within each workload. '
        'Latency is in milliseconds. The median averages the two middle values for even n. '
        'Other percentiles use nearest rank.', '',
        '**Tail warning.** With fewer than 1,000 calls, p99.9 equals the maximum. '
        'With 1,000–1,999 calls it is the second slowest. Repeated calls on the same windows '
        'give limited evidence about rare delays on other dates.', '',
        f"OS disk counters flagged {report['disk_exceptions']:,} calls "
        '(cold with zero or negative bytes, warm with nonzero bytes). All timings count. '
        'A dash means a negative counter invalidated that group’s disk median. '
        'Process counters cannot establish physical SSD traffic.', '',
        '| Year | Group | Cache | Reader | n | p50 | p95 | p99 | p99.9 | Max | OS median B | Flags |',
        '| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |',
    ]
    for row in report['results']:
        disk = row['median_disk_B']
        lines.append('| ' + ' | '.join([
            row['year'], row['group'], row['cache'], LABELS[row['reader']], str(row['n']),
            *(f"{row[k + '_ms']:.4f}" for k in METRICS),
            '—' if disk is None else f'{disk:,.1f}'.removesuffix('.0'), str(row['disk_exceptions']),
        ]) + ' |')
    lines += [
        '', '## Matched Parquet / Original BACE latency ratios', '',
        'Each ratio divides the Parquet quantile by the BACE quantile for the same set of trials. '
        'Above 1 means BACE was faster at that quantile. The calls at a given percentile may '
        'come from different windows.', '',
        '| Year | Group | Cache | Parquet | p50 | p95 | p99 | p99.9 | Max |',
        '| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: |',
    ]
    for row in report['parquet_over_original']:
        lines.append('| ' + ' | '.join([
            row['year'], row['group'], row['cache'], LABELS[row['reader']],
            *(f'{row[k]:.3f}' for k in METRICS),
        ]) + ' |')
    lines += [
        '', '## AAPL / frozen latency ratios across both dates', '',
        'Above 1 means the reader took longer on AAPL. The two sets contain different windows, '
        'so this comparison cannot isolate ticker activity as the cause. '
        'Per-date ratios are in [the complete results](latency_summary.json).', '',
        '| Cache | Reader | p50 | p95 | p99 | p99.9 | Max |',
        '| --- | --- | ---: | ---: | ---: | ---: | ---: |',
    ]
    for row in report['aapl_over_frozen']:
        if row['year'] == 'pooled':
            lines.append('| ' + ' | '.join([
                row['cache'], LABELS[row['reader']], *(f'{row[k]:.3f}' for k in METRICS),
            ]) + ' |')
    return '\n'.join(lines) + '\n'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output_dir', type=Path, metavar='OUTPUT_DIR')
    parser.add_argument('--frozen-reps', type=int, default=36)
    parser.add_argument('--hot-reps', type=int, default=36)
    args = parser.parse_args()
    folder = args.output_dir
    try:
        report = summarize((folder / 'latency.jsonl').read_bytes(),
                           {'frozen': args.frozen_reps, 'AAPL': args.hot_reps})
        data = json.dumps(report, indent=2, allow_nan=False) + '\n'
        text = render(report)
        (folder / 'latency_summary.json').write_text(data, encoding='utf-8')
        (folder / 'latency.md').write_text(text, encoding='utf-8')
    except (ValueError, KeyError, OSError, TypeError) as exc:
        parser.error(str(exc))
    print(f"Validated {report['observations']:,} calls. Disk counter flags {report['disk_exceptions']:,}.")


if __name__ == '__main__':
    main()
