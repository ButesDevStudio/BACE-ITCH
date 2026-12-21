"""Generate a deterministic ITCH 5.0 fixture or exercise the public BACE CLI.

    python3 benchmarks/smoke.py --sample example.itch
    python3 benchmarks/smoke.py

Python 3.11+ standard library only. No private data or helper scripts.
"""
import argparse
import json
import os
from pathlib import Path
import struct
import subprocess
import tempfile

from raw_shares import raw_shares

ROOT = Path(__file__).resolve().parents[1]
SYMBOLS = (b"FICT    ", b"SYNTH   ")
OPEN_NS = 34_200_000_000_000
CYCLES = 17_203
ROWS = 8 + CYCLES * 8  # two full 65,536-row groups and a 6,560-row tail
LENGTHS = {b"S": 12, b"R": 39, b"A": 36, b"F": 40, b"X": 23, b"E": 31,
           b"U": 35, b"C": 36, b"D": 19}


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def sample():
    """Produce length-prefixed messages. Each cycle fully retires both adds."""
    data = bytearray()
    rows = 0

    def emit(kind, locate, ns, body):
        nonlocal rows
        size = 11 + len(body)
        require(size == LENGTHS[kind], f"Wrong synthetic message size for {kind!r}")
        data.extend(struct.pack(">HcHH", size, kind, locate, rows & 65535))
        data.extend(ns.to_bytes(6, "big"))
        data.extend(body)
        rows += 1

    emit(b"S", 0, OPEN_NS - 5_000_000_000, b"O")
    for locate, ticker in enumerate(SYMBOLS, 1):
        directory = struct.pack(">8s2sI9sIc", ticker, b"QN", 100, b"NC  TNN1N", 0, b"N")
        emit(b"R", locate, OPEN_NS - 4_000_000_000 + locate, directory)
    emit(b"S", 0, OPEN_NS - 1_000_000_000, b"S")
    emit(b"S", 0, OPEN_NS, b"Q")
    for i in range(CYCLES):
        t = OPEN_NS + i * 5_400_000_000_000 // CYCLES
        locate = 1 + i % 2
        ticker = SYMBOLS[locate - 1]
        bid = 1_000_000 + 45_000 * locate + (i % 117) * 100
        ask = bid + 200
        ref = 3 * i + 1
        emit(b"A", locate, t, struct.pack(">QcI8sI", ref, b"B", 200 + i % 97, ticker, bid))
        emit(b"F", locate, t, struct.pack(">QcI8sI4s", ref+1, b"S", 300, ticker, ask, b"TEST"))
        # Preserve wire order despite a local clock inversion on distinct orders.
        emit(b"X", locate, t+300, struct.pack(">QI", ref, 25))
        emit(b"E", locate, t+200, struct.pack(">QIQ", ref+1, 20, 2*i+1))
        emit(b"U", locate, t+400, struct.pack(">QQII", ref, ref+2, 150, bid+100))
        emit(b"C", locate, t+500, struct.pack(">QIQcI", ref+1, 50, 2*i+2, b"Y", ask))
        emit(b"D", locate, t+600, struct.pack(">Q", ref+1))
        emit(b"D", locate, t+700, struct.pack(">Q", ref+2))
    for j, event in enumerate((b"M", b"E", b"C")):
        emit(b"S", 0, 57_600_000_000_000 + j * 1_000_000_000, event)
    require(rows == ROWS, "Incomplete synthetic session")
    return bytes(data)


def cli(*args, reject=False):
    result = subprocess.run(["./bace", *map(str, args)], cwd=ROOT,
                            capture_output=True, text=True)
    expected = 1 if reject else 0
    if result.returncode != expected or (reject and "panicked" in result.stderr):
        raise RuntimeError(f"bace {args[0]} returned {result.returncode}, expected {expected}\n"
                           f"{result.stdout[-1000:]}\n{result.stderr[-2000:]}")
    return result.stdout


def exercise(folder, raw):
    source = folder / "example.itch"
    archive = folder / "example.bace"
    restored = folder / "restored.itch"
    source.write_bytes(raw)
    cli("v1-convert", source, archive)
    inspected = json.loads(cli("inspect", archive))
    verified = json.loads(cli("verify", archive, source))
    for report in (inspected, verified):
        require(report["messages"] == ROWS, "Wrong message count")
        require(report["source_bytes"] == len(raw), "Wrong source byte count")
    require(verified["source_compared"] is True, "Verification skipped the original")
    total, count = raw_shares(source, 0, len(raw))
    require(json.loads(cli("sum-shares", archive)) == {"sum": str(total), "rows": count},
            "Projected sum differs from raw A/F messages")
    require(json.loads(cli("sum-shares", "--ranges", archive)) ==
            {"sum": str(total), "rows": count, "coverage": "order-buckets"},
            "Checked bucket sum differs from raw A/F messages")
    cli("restore", archive, restored)
    require(restored.read_bytes() == raw, "Restored bytes differ from synthetic input")

    packed = archive.read_bytes()
    require(len(packed) > 100, "Archive unexpectedly short")
    damaged = bytearray(packed)
    damaged[len(damaged)//2] ^= 1
    for name, body in (("flipped", damaged), ("truncated", packed[:-1])):
        bad = folder / f"{name}.bace"
        dest = folder / f"{name}.itch"
        bad.write_bytes(body)
        cli("verify", bad, reject=True)
        require(not cli("sum-shares", bad, reject=True), "Partial sum on damaged archive")
        cli("restore", bad, dest, reject=True)
        require(not dest.exists(), f"Partial output published for {name} archive")

    # A range query checks its own input. Verify still rejects a flipped
    # timestamp, which intentionally lies outside this aggregate's read set.
    def u32(at):
        return struct.unpack_from("<I", packed, at)[0]

    offset = 12 + 24
    desc = offset + 18 + u32(offset + 10)
    body = desc + 48
    time_map = body + u32(desc + 36)
    buckets = time_map + u32(desc + 40)
    for location in (0, time_map, buckets, buckets + 32, len(packed)-1):
        damaged = bytearray(packed)
        damaged[location] ^= 1
        bad = folder / "bad-range.bace"
        bad.write_bytes(damaged)
        require(not cli("sum-shares", "--ranges", bad, reject=True), "Printed a damaged sum")
    damaged = bytearray(packed)
    damaged[body] ^= 1
    bad.write_bytes(damaged)
    require(json.loads(cli("sum-shares", "--ranges", bad))["sum"] == str(total),
            "An unused timestamp affected the order aggregate")
    cli("sum-shares", bad, reject=True)
    cli("verify", bad, source, reject=True)
    cli("sum-shares", "--ranges", folder / "truncated.bace", reject=True)

    output = folder / "bench"
    cli("bench", source, output, "--repeats", 1)
    results = json.loads((output / "results.json").read_text(encoding="utf-8"))
    require(results["verified"] is True, "Benchmark did not verify its results")
    require(source.read_bytes() == raw, "Input was modified")
    print(f"PASS  {ROWS:,} synthetic messages, exact restoration, both damage checks and bench")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sample", type=Path, metavar="PATH",
                        help="write a new synthetic .itch file and exit without invoking BACE")
    args = parser.parse_args()
    os.umask(0o077)
    raw = sample()
    if args.sample is not None:
        try:
            with args.sample.open("xb") as f:
                f.write(raw)
        except FileExistsError:
            parser.error(f"Refusing to overwrite {args.sample}")
        print(f"Wrote {ROWS:,} synthetic messages ({len(raw):,} bytes) to {args.sample}")
        return
    with tempfile.TemporaryDirectory(prefix="bace-smoke-") as tmp:
        exercise(Path(tmp).resolve(), raw)


if __name__ == "__main__":
    main()
