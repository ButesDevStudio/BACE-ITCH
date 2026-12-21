"""Compare individual orders to independent synthetic A/F wire frames and JSON."""
import json
import os
from pathlib import Path
import struct
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]


def cli(*args, reject=False):
    # The launcher honors BACE_BIN. Keep stdout binary for exact ITCH comparisons.
    p = subprocess.run(["./bace", *map(str, args)], cwd=ROOT, capture_output=True)
    if reject:
        if p.returncode in (1, 2) and not p.stdout and b"panicked" not in p.stderr:
            return
    elif not p.returncode:
        return p.stdout
    raise RuntimeError(f"Unexpected {args[0]} status {p.returncode}, stderr {p.stderr[-500:]!r}")


def fixture():
    orders = []

    def frame(kind, ns, body):
        return (struct.pack(">HcHH", 11 + len(body), kind, 513, 65535)
                + ns.to_bytes(6, "big") + body)

    def add(ns, symbol, oid, mpid=None):
        kind, side = ("F", "S") if mpid else ("A", "B")
        price = 0xffffffff if mpid else 1
        qty = 0xffffffff if not mpid else 1234
        body = struct.pack(">QcI8sI", oid, side.encode(), qty, symbol.encode().ljust(8), price)
        wire = frame(kind.encode(), ns, body + (mpid or "").encode())
        orders.append((wire, dict(type=kind, symbol=symbol, timestamp_ns=ns, order_id=str(oid),
                                  locate=513, tracking=65535, side=side, shares=qty,
                                  price_1e4=price, mpid=mpid)))
        return wire

    # ABC and ABCDEFGH share a ticker bucket. Include a trade for the same
    # stock, repeated times across blocks, a backward clock and a literal tail.
    trade = frame(b"P", 100, struct.pack(">QcI8sIQ", 10, b"B", 5, b"ABC     ", 42, 7))
    delete = frame(b"D", 99, struct.pack(">Q", 12))
    raw = (add(99, "ABC", 12) + delete * (65536 - 5)
           + add(101, "ABC", 2**64 - 1, "TEST") + trade
           + add(100, "ABCDEFGH", 23) + add(100, "ABC", 42)
           + add(100, "ABC", 43, "ZXCV") + delete * (65536 - 2) + add(102, "ABC", 44)
           + add(101, "ABC", 45) + add(103, "ABCDEFGH", 46, "LAST"))
    return raw, orders


def exercise(folder):
    src, old, placed, bad = (folder / p for p in ("data.itch", "v1.bace", "ap1.bace", "bad.bace"))
    raw, orders = fixture()
    src.write_bytes(raw)
    cli("v1-convert", src, old)
    cli("place", old, placed)
    for archive in (old, placed):
        cli("verify", archive, src)
        for ticker, lo, hi in [("ABC", 0, 104), ("ABC", 100, 101), ("ABC", 101, 102),
                               ("ABCDEFGH", 100, 104), ("ABC", 104, 106), ("BAR", 99, 101)]:
            expected = [(wire, row) for wire, row in orders
                        if row["symbol"] == ticker and lo <= row["timestamp_ns"] < hi]
            args = ("orders", archive, ticker, lo, hi)
            if cli(*args, "--itch") != b"".join(wire for wire, _ in expected):
                raise RuntimeError(f"Wire mismatch for {args}")
            if [json.loads(line) for line in cli(*args).splitlines()] != [r for _, r in expected]:
                raise RuntimeError(f"JSON mismatch for {args}")

        if cli("orders", archive, "ABC", "00:00:00.000000100", "00:00:00.000000102", "--itch") != cli("orders",archive,"ABC",100,102,"--itch"):
            raise RuntimeError("clock bounds disagree with ns bounds")

        for args in [("ABC", 100, 100), ("ABC", 101, 100), ("ABC", "bad", 101),
                     ("", 0, 101), ("ABCDEFGHI", 0, 101), ("ABC", 0, 101, "--unknown")]:
            cli("orders", archive, *args, reject=True)

        data = bytearray(archive.read_bytes())
        bad.write_bytes(data[:-1])
        cli("orders", bad, "ABC", 99, 104, reject=True)
        # Corrupt the first selected timestamp stream in either layout.
        payload = 12 + 24
        metadata = struct.unpack_from("<I", data, payload + 10)[0]
        data[payload + 18 + metadata + 48] ^= 1
        bad.write_bytes(data)
        cli("orders", bad, "ABC", 99, 104, "--itch", reject=True)


def split_references(folder):
    # Cross ticker buckets and switch locate IDs, including for the same ticker.
    # More than 32 adds and non-adds exercise both halves of the split ID stream.
    rows, expected = [], bytearray()
    for i in range(512):
        target = i % 3 == 0
        symbol = b'TEST    ' if target else f"S{i%31:07d}".encode('ascii')
        locate = i % 29
        t = (i * 173) % 67
        head = struct.pack('>HH', locate, i) + t.to_bytes(6, 'big')
        mpid = b'ABCD' if i % 2 else b''
        order = struct.pack('>Hc', 36 + len(mpid), b'F' if mpid else b'A') + head
        order += struct.pack('>QcI8sI', i+10, b'B', i, symbol, 50_000-i) + mpid
        rows.extend((order, b'\x00\x13D' + head + struct.pack('>Q', i+10)))
        if target and 4 <= t < 52:
            expected.extend(order)
    src, old, placed = [folder / f for f in ('split.itch','split.bace','split-ap.bace')]
    src.write_bytes(b''.join(rows))
    cli('v1-convert', src, old)
    cli('place', old, placed)
    for path in old, placed:
        if cli('orders', path, 'TEST', 4, 52, '--itch') != expected:
            raise RuntimeError('wrong add ordinal after crossing buckets')


def page_boundaries(folder):
    # Reuse the same ticker with two locate IDs. Prices in a later
    # page depend on earlier updates outside the selected time range.
    rows, expected = [], []
    for i in range(4096 * 4 + 17):
        ns = (100, 800, 200, 800, 99)[i // 4096] + i % 4
        target = i % 7 in (0, 1)
        symbol = b"ABC     " if target else b"OTHER   "
        mpid = b"EDGE" if i % 11 == 0 else b""
        head = struct.pack(">HcHH", 36 + len(mpid), b"F" if mpid else b"A", 1 + i % 2, i)
        frame = (head + ns.to_bytes(6, "big")
                 + struct.pack(">QcI8sI", 2**63 + i, b"S", 11 + i, symbol, 90_000 - i)
                 + mpid)
        rows.append(frame)
        if target:
            expected.append((ns, frame))
    src, old, placed = (folder / p for p in ("pages.itch", "pages.bace", "pages-ap.bace"))
    src.write_bytes(b"".join(rows))
    cli("v1-convert", src, old)
    cli("place", old, placed)
    for path in (old, placed):
        cli("verify", path, src)
        for lo, hi in [(99, 100), (201, 202), (550, 552), (800, 803), (99, 804)]:
            want = b"".join(r for t, r in expected if lo <= t < hi)
            if cli("orders", path, "ABC", lo, hi, "--itch") != want:
                raise RuntimeError("cross-page order mismatch")


if __name__ == "__main__":
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="bace-orders-") as tmp:
        exercise(Path(tmp))
        split_references(Path(tmp))
        page_boundaries(Path(tmp))
    print("PASS  A/F records, exact ITCH and JSON, interval edges and damaged input")
