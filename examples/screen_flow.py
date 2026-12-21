"""Explore displayed order flow with the standalone bace binary and Python 3.

    python3 examples/screen_flow.py older.bace middle.bace latest.bace

Pass three distinct sessions in date order, each covering 09:30–11:00 ET.
Only A/F submissions are used. The score predicts which side submits more
shares in the next minute. It says nothing about executions or future returns.
"""
import argparse
import json
from pathlib import Path
from struct import Struct
import subprocess
from time import perf_counter

DEFAULT_BACE = Path(__file__).resolve().parents[1] / "bace"
MINUTE = 60_000_000_000
OPEN = 570 * MINUTE
SYMBOLS = ("AAPL", "MSFT", "AMD", "KO")
# Length, tag, high/low halves of 48-bit timestamp, side and shares.
PREFIX = Struct(">Hc4xHI8xcI")
LOOKBACKS = (1, 2, 5, 10)
RULES = [(metric, n, sign) for metric in ("shares", "count")
         for n in LOOKBACKS for sign in (1, -1)]


def collect(binary, archive, symbol):
    """Read one stock once. Each bin holds buy/sell count and buy/sell shares."""
    data = [[0, 0, 0, 0] for _ in range(90)]
    args = [binary, "orders", archive, symbol, "09:30:00", "11:00:00", "--itch"]
    with subprocess.Popen(args, stdout=subprocess.PIPE) as child:
        read = child.stdout.read
        while header := read(PREFIX.size):
            if len(header) != PREFIX.size:
                raise ValueError("Short order header")
            length, kind, hi, lo, side, qty = PREFIX.unpack(header)
            if (kind, length) not in ((b'A', 36), (b'F', 40)) or side not in (b'B', b'S'):
                raise ValueError("Invalid order")
            tail = read(length + 2 - PREFIX.size)
            minute = (((hi << 32) | lo) - OPEN) // MINUTE
            if (len(tail) != length + 2 - PREFIX.size or tail[:8] != symbol.encode().ljust(8)
                    or not 0 <= minute < len(data)):
                raise ValueError("Unexpected order payload")
            j = int(side == b'S')
            data[minute][j] += 1
            data[minute][2 + j] += qty
    if child.returncode:
        raise RuntimeError(f"Order reader exited with {child.returncode}")
    if not any(x[0] + x[1] for x in data):
        raise ValueError(f"No submissions for {symbol} during the requested session")
    return data


def evaluate(panel, rule):
    metric, n, sign = rule
    j = 2 if metric == "shares" else 0
    correct = count = 0
    for bins in panel.values():
        # Every rule uses the same target minutes. History ends before t.
        for t in range(max(LOOKBACKS), len(bins)):
            target = bins[t][2] - bins[t][3]
            if not target:
                continue
            history = sum(x[j] - x[j + 1] for x in bins[t - n:t])
            # Fixed tie break for a neutral predictor. No hindsight.
            correct += (sign * history >= 0) == (target > 0)
            count += 1
    if not count:
        raise ValueError("No non-tied outcomes. Check the dates and symbols.")
    return dict(correct=correct, n=count, accuracy=correct/count)


def screen(archives, binary, symbols=SYMBOLS):
    if len(archives) != 3 or len({Path(p).resolve() for p in archives}) != 3:
        raise ValueError("Supply three different sessions in chronological order")
    if not symbols or len(set(symbols)) != len(symbols) or any(
        not s or len(s) > 8 or not s.isascii() or not s.isprintable() or s.strip() != s
        for s in symbols
    ):
        raise ValueError("Supply distinct printable 1–8 character symbols")
    panels, read_s = [], []
    for path in archives:
        start = perf_counter()
        panels.append({s: collect(binary, path, s) for s in symbols})
        read_s.append(perf_counter() - start)
    result = evaluate_panels(panels)
    result.update(symbols=symbols, collect_seconds=read_s)
    return result, panels


def evaluate_panels(panels):
    start = perf_counter()
    train, validation, later = panels
    # Use the oldest session to shortlist, the next to choose one, then test once.
    scores = {r: evaluate(train, r) for r in RULES}
    shortlist = sorted(RULES, key=lambda r: -scores[r]['correct'])[:4]
    val = {r: evaluate(validation, r) for r in shortlist}
    chosen = max(shortlist, key=lambda r: val[r]['correct'])
    result = evaluate(later, chosen)
    simple = evaluate(later, ("shares", 1, 1))
    predictions = {"question": "Which side submits more shares next minute?",
                   "rules": [{"rule": r, "train": scores[r], "validation": val.get(r)} for r in RULES],
                   "selected": chosen, "later": result, "repeat_last_minute": simple,
                   "test_outcomes_excluding_ties": result["n"],
                   "evaluation_seconds": perf_counter() - start}
    return predictions


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("archives", nargs=3, type=Path)
    p.add_argument("--bace", type=Path, default=DEFAULT_BACE)
    p.add_argument("--symbols", nargs="+", default=SYMBOLS)
    args = p.parse_args()
    try:
        result, _ = screen(args.archives, args.bace.resolve(), args.symbols)
    except (OSError, RuntimeError, ValueError) as error:
        p.exit(1, f"Order study failed. {error}\n")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
