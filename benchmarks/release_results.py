"""Check the redacted development trials and regenerate the release tables."""
import argparse
import csv
from collections import defaultdict
from hashlib import sha256
from itertools import product
from math import ceil, isfinite
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "evidence" / "release"
# Fingerprints cover the three public CSV files only. Normalize Windows line endings.
CSV_SHA256 = {
    "sessions": "f58ea8cb3e43432757a78a4a2ddc94866a7b17057b1b1f8317286355fc6dac3c",
    "lookups": "0b8f37851e31af26d653c4124b366e305684915dcedb50e6129ef6776c0d33c7",
    "screens": "41c713732f6c25518e3bb420ebd1ba59e7131524f28b1c8358f17df6ab1fc6e7",
}
STATES = ("cold", "warm")
READERS = ("prior", "bace", "parquet")
SHAPES = {"fixed": "1 s", "open": "Busy open · 1 s", "minute": "1 min",
          "five_minutes": "5 min", "miss": "Empty"}
METHODS = {(1, "previous"): "Prior BACE + Python", (1, "rust"): "BACE Rust",
           (1, "duckdb"): "DuckDB · inferred IN", (2, "rust"): "BACE Rust",
           (2, "typed"): "DuckDB · UBIGINT IN", (2, "equality"): "DuckDB · four equalities"}
FIELDS = ("messages", "source_bytes", "bace_bytes", "parquet_bytes")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def rows(name):
    text = (DATA / f"{name}.csv").read_text(encoding="utf-8")
    require(sha256(text.encode()).hexdigest() == CSV_SHA256[name], f"{name}.csv changed")
    return csv.DictReader(text.splitlines())


def load():
    sessions = {r["session"]: r for r in rows("sessions")}
    require(list(sessions) == list("ABC"), "Expected three sessions")
    for r in sessions.values():
        require(r["source_exact"] == "1" and all(int(r[k]) > 0 for k in FIELDS), "Archive check")

    def pages(session, reader, state):
        key = "bace_bytes" if reader in ("bace", "prior", "previous", "rust") else "parquet_bytes"
        return ceil(int(sessions[session][key]) / 16384) if state == "warm" else 0

    windows = [(s, i) for s in sessions for i in range(1, int(sessions[s]["windows"]) + 1)]
    missing = set(product(windows, range(1, 5), READERS, STATES))
    shapes, lookup = {}, defaultdict(list)
    for r in rows("lookups"):
        s, shape, reader, state = r["session"], r["shape"], r["reader"], r["state"]
        w = (s, int(r["window"]))
        missing.remove((w, int(r["rep"]), reader, state))  # Duplicate or unknown keys also fail.
        require(shape in SHAPES and shapes.setdefault(w, shape) == shape, "Window changed")
        require(int(r["resident_pages"]) == pages(s, reader, state), "Lookup cache check")
        require(r["exact"] == "1" and int(r["elapsed_ns"]) > 0 and int(r["disk_bytes"]) >= 0
                and int(r["peak_rss_bytes"]) > 0, "Lookup check")
        lookup[state, shape, reader].append(r)
    require(not missing, "Missing lookup trials")

    missing = {(*method, rep, state) for method in METHODS for state in STATES
               for rep in ((1, 4) if method[1] == "previous" else range(1, 5))}
    screen = defaultdict(list)
    for r in rows("screens"):
        phase, method, state = int(r["pass"]), r["method"], r["state"]
        missing.remove((phase, method, int(r["rep"]), state))
        require(all(int(r[f"pages_{s}"]) == pages(s, method, state) for s in sessions),
                "Screen cache check")
        seconds = float(r["elapsed_s"])
        require(r["exact"] == "1" and isfinite(seconds) and seconds > 0, "Screen check")
        screen[phase, method, state].append(seconds)
    require(not missing, "Missing screen trials")
    totals = [sum(int(r[k]) for r in sessions.values()) for k in FIELDS]
    return sessions, totals, lookup, screen


def table(header, body, left=1):
    def line(values):
        return "| " + " | ".join(map(str, values)) + " |"
    return "\n".join([line(header), line(["---"] * left + ["---:"] * (len(header) - left)),
                      *(line(row) for row in body)])


def ms(trials):
    return median(int(t["elapsed_ns"]) for t in trials) / 1_000_000


def headline():
    """Return just the Markdown table for the README results markers."""
    _, (_, _, bace, parquet), lookup, screen = load()
    body = [("Archive · all sessions", f"{bace / 1e9:.9f} GB", f"{parquet / 1e9:.9f} GB",
             f"BACE uses {1 - bace / parquet:.2%} less space")]
    for key, label in [("fixed", "Orders · 1 s"), ("five_minutes", "Orders · 5 min"),
                       ("typed", "16-rule screen · DuckDB")]:
        if key == "typed":
            a, b = (median(screen[2, method, "cold"]) * 1000 for method in ("rust", "typed"))
        else:
            a, b = (ms(lookup["cold", key, reader]) for reader in ("bace", "parquet"))
        winner = "BACE" if a < b else ("DuckDB" if key == "typed" else "Parquet")
        body.append((label, f"{a:.3f} ms", f"{b:.3f} ms",
                     f"{winner} {max(a, b) / min(a, b):.2f}× faster"))
    return table(["Storage or cold median", "BACE", "Ticker-sorted Parquet", "Observed result"], body)


def report():
    sessions, totals, lookup, screen = load()
    archives = [[f"{s} · {r['span']}", *(f"{int(r[k]):,}" for k in FIELDS)] for s, r in sessions.items()]
    archives.append(["Total", *(f"{v:,}" for v in totals)])
    latency, costs = [], []
    for state, shape in product(STATES, SHAPES):
        groups = [lookup[state, shape, reader] for reader in READERS]
        paired = defaultdict(lambda: defaultdict(list))
        for trials in groups[1:]:
            for r in trials:
                paired[r["session"], r["window"]][r["reader"]].append(r)
        wins = sum(ms(p["bace"]) < ms(p["parquet"]) for p in paired.values())
        latency.append([state, SHAPES[shape], len(groups[0]), *(f"{ms(t):.3f}" for t in groups),
                        f"{wins}/{len(paired)}"])
        if state == "cold" and shape in ("fixed", "five_minutes"):
            for label, trials in zip(("Prior BACE", "BACE", "Sorted Parquet"), groups):
                times = sorted(int(r["elapsed_ns"]) for r in trials)
                p99 = f"{times[ceil(len(times) * .99) - 1] / 1e6:.3f}" if len(times) >= 100 else "—"
                disk = median(int(r["disk_bytes"]) for r in trials)
                rss = max(int(r["peak_rss_bytes"]) for r in trials)
                costs.append([SHAPES[shape], label, p99, f"{times[-1] / 1e6:.3f}",
                              f"{disk:,.0f}", f"{rss / 2**20:.2f}"])
    screens = []
    for key, label in METHODS.items():
        times = [screen[key[0], key[1], state] for state in STATES]
        screens.append([key[0], label, len(times[0]), *(f"{median(ts) * 1000:,.3f}" for ts in times)])
    return f"""# BACE 0.2.0 development measurements

Three Nasdaq ITCH inputs used during development on a shared 16 GB Apple M1 Pro. A and C are 90-minute slices. B is a full day. These are historical measurements on one machine. The release packaging did not include a new run or an independent holdout.

## Storage and fidelity

{table(["Input", "Messages", "Source bytes", "BACE bytes", "Sorted Parquet bytes"], archives)}

BACE used {1 - totals[2] / totals[3]:.2%} less storage across the three files combined. Full reconstructions matched every source byte. The sorted files matched previously verified archives and include an ordinal for restoring feed order.

Parquet and Arrow 56.2.1 used Zstd level 3, 262,144 rows per group, a 4,096-row page limit and 1,024-row write batches. Symbol, locate and message type used dictionaries. Timestamps, tracking and ordinal used delta binary packing. Other columns used byte-stream split.

## Individual orders

Each call opened a fresh reader and materialized the matching A/F submissions in feed order. Timers excluded process launch, printing and output writes. The Rust Parquet reader selected pages and restored feed order. BACE could use up to four workers on wide requests. Prior BACE used the same archive with the earlier reader.

{table(["Cache", "Window", "Calls per reader", "Prior BACE ms", "BACE ms", "Sorted Parquet ms", "BACE faster windows"], latency, 2)}

Times are medians of individual calls pooled by shape. The last column compares each window’s four-call median against sorted Parquet. The standard one-second group excludes busy-open and empty probes. Warm results still include opening the reader. A separate earlier experiment with readers held open favored sorted Parquet. Reuse was outside this run.

### Cold tails and resource costs

{table(["Window", "Reader", "p99 ms", "Max ms", "Median disk B", "Peak RSS MiB"], costs, 2)}

The newer reader used more memory on five-minute lookups and had a higher one-second p99 than the prior reader. The p99 uses nearest rank and is omitted below 100 calls. RSS includes initial process memory. Disk counters come from the process. They cannot establish physical SSD traffic.

## Three-session screen

One trial aggregates the first 90 regular minutes for four stocks across three dates and evaluates a 16-rule submission screen. All trial outputs matched an independent raw-stream reference for 1,080 stock-minutes and agreed on scores. This measures research workflow time. It provides no evidence about trading returns.

{table(["Pass", "Reader", "Runs per state", "Cold median ms", "Warm median ms"], screens, 2)}

Rust timing includes starting the command and loading its JSON. DuckDB 2.0.1 used an open connection, projected SQL and a Python scorer. Both had four workers. The first pass inferred a wider integer type in SQL. Pass two matched the stored symbol type explicitly. The [README](../../README.md) uses the typed IN comparison from that pass. The second SQL variant used four equality queries combined with `UNION ALL`. See [screen benchmark](../../benchmarks/flow_bench.py).

## Cache controls and audit

Before timing, `mincore` checked every input after file-local `msync(MS_SYNC | MS_INVALIDATE)` for cold runs or page loading for warm runs. Cold required zero resident pages and warm required every 16 KiB page. Process and device caches remained uncontrolled. Trials rotated readers. File-cache contention required alternating file batches for the last 193 warm full-day lookups. All completed calls were retained.

[Sessions](sessions.csv) · [Lookup trials](lookups.csv) · [Screen trials](screens.csv) · [Table generator](../../benchmarks/release_results.py)

Run `python3 -B benchmarks/release_results.py --check` at the repository root. The check verifies CSV fingerprints, trial coverage, recorded match flags, page counts and both reports. The CSVs retain anonymized timing and verification observations. Independently checking source fidelity or rerunning the workload requires the original data, which is excluded.
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--check", action="store_true", help="verify the report and README table")
    action.add_argument("--write", action="store_true", help="regenerate results.md only")
    args = parser.parse_args()
    path = DATA / "results.md"
    rendered = report()
    if args.check:
        require(path.read_text(encoding="utf-8") == rendered, "Stale results.md")
        readme = (ROOT / "README.md").read_text(encoding="utf-8")
        start, end = "<!-- results:start -->", "<!-- results:end -->"
        require(readme.count(start) == readme.count(end) == 1 and
                f"{start}\n{headline()}\n{end}" in readme, "Stale or missing README table")
        print("Verified 3 sessions, 2,784 lookups, 44 screens and both Markdown reports.")
    elif args.write:
        path.write_text(rendered, encoding="utf-8")
    else:
        print(rendered, end="")


if __name__ == "__main__":
    main()
