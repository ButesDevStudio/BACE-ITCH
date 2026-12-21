"""Summarize all 72 verified, alternating v1 and Parquet single-column sums."""
from pathlib import Path
import argparse
import itertools
import json
import statistics

READERS = ('original', 'pq65', 'pq262')


def summary(path):
    raw = [json.loads(line) for line in path.read_bytes().splitlines()]
    expected = set(itertools.product(('2019','2021'), ('cold','warm'), READERS, range(6)))
    slots = list(itertools.permutations(READERS))
    counts = json.loads(Path(__file__).with_name('sessions.json').read_text())
    data = {}
    for row in raw:
        y, c, reader, rep = key = tuple(row[k] for k in ('year','cache','reader','rep'))
        position = row['pos']
        if (key not in expected or position not in range(3) or
                slots[(rep+int(y))%6][position] != reader or row['exact'] is not True or
                row['ns']<=0 or row['rows']!=counts[y]['rows'] or row['disk_B']<0 or
                row['pages']<=0 or row['expected_pages']!=row['measured_pages'] or
                row['expected_pages']!=(0 if c=='cold' else row['pages'])):
            raise ValueError('invalid trial or cache state')
        expected.remove(key)
        data.setdefault(key[:3],[]).append(row)
    if expected:
        raise ValueError('missing session sum trials')
    result=[]
    for y,c in itertools.product(('2019','2021'), ('cold','warm')):
        medians={k:statistics.median(r['ns'] for r in data[y,c,k]) for k in READERS}
        for reader in READERS:
            obs=data[y,c,reader]
            result.append(dict(year=y,cache=c,reader=reader,n=len(obs),
                ms=medians[reader]/1e6,original_time_over_reader=medians['original']/medians[reader],
                median_disk_B=statistics.median(x['disk_B'] for x in obs),
                disk_exceptions=sum((x['disk_B']>0)!=(c=='cold') for x in obs),
                peak_rss_B=max(x['rss_B'] for x in obs)))
    return result


def render(rows):
    text=['# Sum of add_shares over the complete morning slice','',
          'Six trials per reader and condition. Each call includes opening the archive, scanning, summing and closing. Exact integer totals and row counts matched. Original decodes all 21 fields. Parquet projects only add_shares. A ratio above one means Original took longer.','',
          '| Session | Cache | Reader | Median ms | Original time / reader | Median disk B | Disk flags |',
          '| --- | --- | --- | ---: | ---: | ---: | ---: |']
    for r in rows:
        text.append('| {year} | {cache} | {reader} | {ms:.3f} | {original_time_over_reader:.3f}× | {median_disk_B:,.0f} | {disk_exceptions} |'.format(**r))
    return '\n'.join(text)+'\n'


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output_dir',type=Path)
    d=parser.parse_args().output_dir
    rows=summary(d/'sums.jsonl')
    (d/'sums.md').write_text(render(rows))
    (d/'sums_summary.json').write_text(json.dumps(rows,indent=2)+'\n')
    print('Validated 72 whole-slice sums.')


if __name__=='__main__':
    main()
