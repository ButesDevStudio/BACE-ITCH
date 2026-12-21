"""Local macOS wall-clock benchmark for the existing three-date rule screen.

Requires matching BACE and ticker-sorted ITCH Parquet archives, in date order.
Input files are never modified. Any mismatched minute or score stops the run.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import statistics
import subprocess
import sys
import time

import duckdb
import cache_probe
from preflight import prepare_cache

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "examples"))
import screen_flow as sf

# Keep the projection and aggregation in DuckDB. Use one parameterized query
# per date, with the connection open throughout. No reference to price or ID.
SQL = """
SELECT symbol, ns_since_midnight // 60000000000 - 570 AS minute,
       count(*) FILTER (WHERE byte0=66), count(*) FILTER (WHERE byte0=83),
       coalesce(sum(add_shares) FILTER (WHERE byte0=66),0),
       coalesce(sum(add_shares) FILTER (WHERE byte0=83),0)
FROM read_parquet(?)
WHERE ns_since_midnight >= 34200000000000 AND ns_since_midnight < 39600000000000
  AND kind IN (65,70) AND symbol IN (?,?,?,?)
GROUP BY 1,2
"""
KEYS = {int.from_bytes(s.encode().ljust(8), "big"): s for s in sf.SYMBOLS}


def sha(path):
    with open(path, "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


# Explicitly type the parameters to match the Parquet UBIGINT column.
# Signed Python integers can otherwise promote the entire column to HUGEINT.
QUERIES = {
    "duckdb": SQL,
    "typed": SQL.replace("?,?,?,?", ",".join(["?::UBIGINT"] * len(KEYS))),
    "equality": " UNION ALL ".join(
        [SQL.replace("symbol IN (?,?,?,?)", "symbol = CAST(? AS UBIGINT)")] * len(KEYS)
    ),
}


def duck_session(con, path, method):
    result = {key: [[0] * 4 for _ in range(90)] for key in sf.SYMBOLS}
    params = ([p for k in KEYS for p in (str(path), k)]
              if method == "equality" else [str(path), *KEYS])
    for key, minute, *row in con.execute(QUERIES[method], params).fetchall():
        if not 0 <= minute < 90:
            raise RuntimeError("Bad minute in SQL result")
        result[KEYS[key]][minute] = row
    return result


def prepare(paths, mode):
    # A cache fill can displace an earlier file. Verify the entire set
    # again after preparing all three and before starting the wall timer.
    for attempt in range(3):
        prep = [prepare_cache(p, mode) for p in paths]
        final = [cache_probe.residency(p) for p in paths]
        if all(r["resident_pages"] == x["expected_pages"] and not r["paged_out"]
               for x, r in zip(prep, final)):
            return dict(prep=prep, final=final, retries=attempt)
    raise RuntimeError(f"Unable to verify {mode} residency for all three archives")


def timed(method, paths, args, con):
    started = time.perf_counter()
    if method == "rust":
        result = json.loads(subprocess.check_output([args.bace, "screen", *paths]))
        panels = [dict(zip(result["symbols"], bins, strict=True)) for bins in result.pop("panels")]
    elif method == "previous":
        result, panels = sf.screen(paths, args.previous)
    else:
        panels = []
        durations = []
        for path in paths:
            t = time.perf_counter()
            panels.append(duck_session(con, path, method))
            durations.append(time.perf_counter() - t)
        result = sf.evaluate_panels(panels)
        result.update(collect_seconds=durations, symbols=sf.SYMBOLS)
    wall = time.perf_counter() - started
    # Convert tuples to lists only for the untimed equality check.
    collect = result.pop("collect_seconds")
    score = result.pop("evaluation_seconds")
    if tuple(result.pop("symbols")) != sf.SYMBOLS:
        raise RuntimeError("Unexpected symbol order")
    answer = json.loads(json.dumps(dict(panels=panels, score=result)))
    return dict(wall_s=wall, collect_s=collect, score_s=score), answer


def schedule(previous, inferred):
    # Both cache states get ABBA and BAAB. Put the old path first and last
    # equally often. No alternation or retry decisions depend on timings.
    for i in range(4):
        for mode in (("cold", "warm") if i % 2 == 0 else ("warm", "cold")):
            order = ["rust", "duckdb"] if inferred else ["rust", "typed", "equality"]
            if (i in (1, 2)) ^ (mode == "warm"):
                order.reverse()
            if not inferred and i >= 2:
                order = ["typed" if x == "equality" else "equality" if x == "typed" else x
                         for x in order]
            if previous and i in (0, 3):
                order.insert(0 if i == 0 else len(order), "previous")
            for method in order:
                yield i, mode, method


def summarize(rows):
    summary = {}
    for name in sorted({(r["mode"], r["method"]) for r in rows}):
        selected = [r for r in rows if (r["mode"], r["method"]) == name]
        times = [x["wall_s"] for x in selected]
        t = statistics.median(times)
        summary["/".join(name)] = dict(
            trials=len(times), median_s=t, min_s=min(times), max_s=max(times),
            experiments_per_hour=3600/t,
            median_collect_s=statistics.median(sum(x["collect_s"]) for x in selected),
            median_score_s=statistics.median(x["score_s"] for x in selected))
    return summary


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--inferred", action="store_true",
                    help="Repeat the older DuckDB query with inferred parameter types instead of both typed plans")
    ap.add_argument("--bace", type=Path, required=True)
    ap.add_argument("--previous", type=Path, help="Optional pre-screen BACE binary for the Python workflow")
    ap.add_argument("--archives", type=Path, nargs=3, required=True)
    ap.add_argument("--parquet", type=Path, nargs=3, required=True)
    ap.add_argument("--reference", type=Path, help="Optional independent raw-frame panels and Python scores")
    ap.add_argument("--output", type=Path, required=True, help="New private results directory")
    args = ap.parse_args()
    args.bace = args.bace.resolve(strict=True)
    if args.previous:
        args.previous = args.previous.resolve(strict=True)
    bace = [p.resolve(strict=True) for p in args.archives]
    parquet = [p.resolve(strict=True) for p in args.parquet]
    if len({(p.stat().st_dev, p.stat().st_ino) for p in bace + parquet}) != 6:
        ap.error("Provide six distinct input files")
    os.umask(0o077)
    os.environ["BACE_DECODE_WORKERS"] = "4"
    args.output.mkdir(exist_ok=False, parents=True)
    ref = json.loads(args.reference.read_text()) if args.reference else None
    meta = dict(version=duckdb.__version__, python=sys.version, machine=platform.machine(),
                os=platform.platform(), workers=4, sql=QUERIES, binary=sha(args.bace),
                previous=sha(args.previous) if args.previous else None,
                independent_reference=bool(ref), schedule=list(schedule(args.previous, args.inferred)),
                sizes={k: [p.stat().st_size for p in v] for k, v in [("bace", bace), ("sorted", parquet)]})
    (args.output / "method.json").write_text(json.dumps(meta, indent=2))
    rows = []
    config = dict(threads=4, autoinstall_known_extensions=False, autoload_known_extensions=False)
    with duckdb.connect(":memory:", config=config) as con, (args.output/"runs.jsonl").open("x") as log:
        # Warm up code paths separately. No cached, precomputed answers inside timed runs.
        for method in (("duckdb", "rust") if args.inferred else ("typed", "equality", "rust")):
            _, answer = timed(method, bace if method in ("rust", "previous") else parquet, args, con)
            if ref is None:
                ref = answer
            if answer != ref:
                raise RuntimeError(f"{method} warm-up disagrees with reference")
        (args.output/"answer.json").write_text(json.dumps(ref, indent=2))
        for i, mode, method in meta["schedule"]:
            paths = bace if method in ("rust", "previous") else parquet
            state = prepare(paths, mode)
            load = os.getloadavg()
            record, answer = timed(method, paths, args, con)
            record.update(method=method, mode=mode, round=i, cache=state,
                          exact=answer == ref, load=load)
            print(json.dumps(record), file=log, flush=True)
            if answer != ref:
                raise RuntimeError(f"{method} disagreement in round {i}")
            rows.append(record)
            print(time.ctime(), i, mode, method, round(record["wall_s"], 4), flush=True)
    summary = summarize(rows)
    (args.output/"summary.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
