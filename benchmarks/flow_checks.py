"""Synthetic cross-check against the independent Python submission-rule scorer."""
import json
import os
from pathlib import Path
import struct
import sys
import tempfile

from order_checks import ROOT, cli
sys.path.insert(0, str(ROOT / "examples"))
import screen_flow as sf


def fixture(day):
    symbols = ("ABC", "ABCDEFGH", "MSFT", "KO")
    totals = {s: [[0] * 4 for _ in range(90)] for s in symbols}
    frames = []

    def add(t, symbol, qty, sell, attributed, locate):
        kind = b'F' if attributed else b'A'
        suffix = b'ABCD' if attributed else b''
        body = (struct.pack(">cHH", kind, locate, 65535) + t.to_bytes(6, "big")
                + struct.pack(">QcI8sI", len(frames), b'S' if sell else b'B', qty,
                              symbol.encode().ljust(8), 1234) + suffix)
        frames.append(len(body).to_bytes(2, 'big') + body)
        minute = (t - sf.OPEN) // sf.MINUTE
        if symbol in totals and 0 <= minute < 90:
            bin_ = totals[symbol][minute]
            bin_[int(sell)] += 1
            bin_[2 + int(sell)] += qty

    # Include a skipped block, a page wholly in one minute, backward time,
    # multiple locate IDs per symbol, extreme shares, and a literal tail.
    for _ in range(65536):
        add(sf.OPEN - 1, "ABC", 1, False, False, 4)
    for i in range(65536):
        symbol = (*symbols, 'UNUSED')[i % 5]
        minute = 1 if i < 4096 else (i * 29 + day) % 91
        ns = sf.OPEN + minute * sf.MINUTE - (i % 2)
        add(ns, symbol, (0, 2**32 - 1, 10, i + day)[i % 4],
            (i + day) % 7 < 3, i % 4 == 2, i % 11)
    add(sf.OPEN, 'KO', 1234, True, True, 31)
    add(sf.OPEN + 90 * sf.MINUTE, 'MSFT', 999, True, False, 21)
    return b''.join(frames), totals


def exercise(tmp):
    files, panels = [], []
    for day in range(3):
        raw, panel = fixture(day)
        src, dst = tmp / f'{day}.itch', tmp / f'{day}.bace'
        src.write_bytes(raw)
        cli("v1-convert" if day == 0 else "convert", src, dst)
        cli("verify", dst, src)
        files.append(dst)
        panels.append(panel)
    symbols = list(reversed(panels[0]))
    expected = json.loads(json.dumps(sf.evaluate_panels(panels)))
    expected.pop("evaluation_seconds")
    for count in ("1", "4"):
        os.environ["BACE_DECODE_WORKERS"] = count
        got = json.loads(cli("screen", *files, *symbols))
        assert got["symbols"] == symbols
        assert got["panels"] == [[p[s] for s in symbols] for p in panels]
        assert {k: got[k] for k in expected} == expected
    cli("screen", *files, "ABC", "ABC", reject=True)
    cli("screen", *files, "ABSENT", reject=True)
    cli("screen", *files, " ABC", reject=True)
    link = tmp / 'repeat'
    link.hardlink_to(files[0])
    cli("screen", files[0], files[1], link, *symbols, reject=True)
    # Hit a selected payload even if the damaged column isn't projected.
    bad = tmp / "bad.bace"
    for i in (0, 2):
        data = bytearray(files[i].read_bytes())
        second = 12 + 24 + int.from_bytes(data[24:28], "little")
        end = second + 24 + int.from_bytes(data[second+12:second+16], "little")
        for offset in (second+24, end-1, len(data)-1):
            data[offset] ^= 1
            bad.write_bytes(data)
            cli("screen", bad, *files[1:], *symbols, reject=True)
            data[offset] ^= 1
        bad.write_bytes(data[:-1])
        cli("screen", bad, *files[1:], *symbols, reject=True)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Run without Python -O")
    with tempfile.TemporaryDirectory() as path:
        exercise(Path(path))
    print("PASS  opening-minute bins, rules, two placements, boundaries and damaged input")
