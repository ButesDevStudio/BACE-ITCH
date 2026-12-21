"""Summarize displayed ITCH A/F submissions in [start, end). These are not fills.

    python3 examples/order_flow.py day.bace AAPL 09:30:00 09:35:00 --bace ./bace
    from order_flow import order_flow
    flow = order_flow("day.bace", "AAPL", "09:30:00", "09:35:00", bace="./bace")

Times are exchange clocks or integer nanoseconds since midnight.
"""

import argparse
import json
from pathlib import Path
import subprocess


HERE = Path(__file__).resolve().parent
DEFAULT_BACE = HERE / "bace" if (HERE / "bace").is_file() else HERE.parent / "bace"


def order_flow(archive, symbol, start, end, *, bace=DEFAULT_BACE):
    """Return counts, shares and the first largest order in feed order, if any."""
    totals = {side: {"orders": 0, "shares": 0} for side in ("B", "S")}
    largest = None
    cmd = [Path(bace).expanduser().resolve(), "orders", archive, symbol, str(start), str(end)]
    with subprocess.Popen(cmd, stdout=subprocess.PIPE) as proc:
        for line in proc.stdout:
            row = json.loads(line)
            if (not isinstance(row, dict) or row.get("type") not in ("A", "F")
                    or row.get("symbol") != symbol.rstrip(" ") or row.get("side") not in ("B", "S")
                    or any(type(row.get(k)) is not int or row[k] < 0
                           for k in ("shares", "price_1e4", "timestamp_ns"))
                    or not isinstance(row.get("order_id"), str)):
                raise ValueError("Unexpected BACE order record")
            side = totals[row["side"]]
            side["orders"] += 1
            side["shares"] += row["shares"]
            if largest is None or row["shares"] > largest["shares"]:
                largest = row
    if proc.returncode:
        raise RuntimeError(f"BACE orders failed with status {proc.returncode}")
    return {"buy": totals["B"], "sell": totals["S"], "largest": largest}


def main():
    parser = argparse.ArgumentParser(description="Count submitted orders and shares for one ticker.")
    parser.add_argument("archive")
    parser.add_argument("symbol")
    parser.add_argument("start", help="inclusive exchange time")
    parser.add_argument("end", help="exclusive exchange time")
    parser.add_argument("--bace", default=DEFAULT_BACE, help="path to the BACE executable")
    args = parser.parse_args()
    try:
        flow = order_flow(**vars(args))
    except (OSError, ValueError, RuntimeError) as exc:
        parser.exit(1, f"Order lookup failed. {exc}\n")

    print(f"{args.symbol} · submitted orders · [{args.start}, {args.end})")
    for name in ("buy", "sell"):
        side = flow[name]
        print(f"{name.title():4}  {side['orders']:,} orders, {side['shares']:,} shares")
    row = flow["largest"]
    if row is None:
        print("No new displayed orders in this window.")
        return
    dollars, fraction = divmod(row["price_1e4"], 10_000)
    action = "buy" if row["side"] == "B" else "sell"
    print(f"Largest submission · {action} {row['shares']:,} shares at ${dollars:,}.{fraction:04d}"
          f" · order {row['order_id']} · {row['timestamp_ns']} ns since midnight")


if __name__ == "__main__":
    main()
