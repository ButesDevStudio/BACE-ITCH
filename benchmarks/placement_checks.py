"""Exercise AP1 conversion, read paths and corruption handling with synthetic ITCH."""
import json
import os
from pathlib import Path
import struct
import tempfile

from raw_shares import raw_shares
from smoke import OPEN_NS, cli, require, sample


def damage_points(packed):
    """Locate actual quantity payloads independently of the AP1 reader."""
    payload = 12 + 24
    require(packed[payload:payload+9] == b"BCOL0001\x1b", "Expected stage 27")
    require(struct.unpack_from("<I", packed, payload+10)[0] == 3 and
            packed[payload+18:payload+21] == b"AP1", "Wrong AP1 metadata")
    desc = payload + 21
    clock = desc + 48
    ts, index = struct.unpack_from("<II", packed, desc+36)
    table = clock + ts
    codes_at = table + index - 32
    codes = struct.unpack_from("<8I", packed, codes_at)
    widths = struct.unpack_from("<8I", packed, codes_at+32)
    moved = codes_at + 64
    lane = moved + sum(c & 0x3fffffff for c in codes if c >> 30 == 2)
    hits = {}
    for code, width in zip(codes, widths):
        mode, length = code >> 30, code & 0x3fffffff
        require(mode < 3 and length <= width, "Invalid AP1 placement")
        if length:
            require(length > 4, "Missing compressed quantity stream")
            offset = (lane, lane + width - length, moved)[mode]
            rest = lane + length if mode == 0 else lane
            qty_count = struct.unpack_from("<I", packed, offset)[0]
            require(qty_count == struct.unpack_from("<I", packed, rest)[0] > 0,
                    "Quantity count differs from the bucket count")
            hits.setdefault(mode, offset + 4 + (length - 4) // 2)
        moved += length if mode == 2 else 0
        lane += width - (length if mode == 2 else 0)
    require(hits, "Expected at least one quantity stream")
    return clock, [table, codes_at, codes_at + 32, *hits.values(), len(packed)-1]


def damage(folder, packed, source, total):
    clock, checked = damage_points(packed)
    bad, dest = folder / "bad.bace", folder / "failed.itch"
    for at in [*checked, clock, None]:
        data = bytearray(packed)
        if at is None:
            data.pop()
        else:
            data[at] ^= 1
        bad.write_bytes(data)
        cli("verify", bad, source, reject=True)
        cli("restore", bad, dest, reject=True)
        require(not dest.exists(), "Partial restore escaped")
        require(not cli("sum-shares", bad, reject=True), "Strict sum accepted corruption")
        if at == clock:
            require(json.loads(cli("sum-shares", "--ranges", bad))["sum"] == str(total),
                    "Unrelated timestamp changed a range sum")
        else:
            require(not cli("sum-shares", "--ranges", bad, reject=True), "Damaged range accepted")
    require(not cli("recover", bad, dest, reject=True), "Recovered an incomplete first segment")
    require(not dest.exists() and not list(folder.glob(".bace-*.tmp")), "Partial recovery escaped")


def exercise(folder, raw, multi=False):
    folder.mkdir()
    src, old, new, out = [folder / f for f in ("raw.itch", "old.bace", "new.bace", "out.itch")]
    src.write_bytes(raw)
    total, rows = raw_shares(src, 0, len(raw))
    cli("v1-convert", src, old)
    before = old.read_bytes()
    cli("place", old, new)
    packed = new.read_bytes()
    direct = folder / "direct.bace"
    report = json.loads(cli("convert", src, direct))
    require(report["source_compared"] and direct.read_bytes() == packed,
            "Standalone placement changed legacy convert + place bytes")
    cli("place", old, new, reject=True)
    require(old.read_bytes() == before and new.read_bytes() == packed, "Overwrote archive")
    # No filename can suppress validation via a successful help response.
    cli("verify", folder / "missing.bace", "help", reject=True)
    proof = json.loads(cli("verify", new, src))
    require(proof["source_compared"] is True, "Skipped original comparison")
    for report in (proof, json.loads(cli("inspect", new))):
        require(report["messages"] == rows and report["source_bytes"] == len(raw), "Bad counts")
    cli("restore", new, out)
    require(out.read_bytes() == src.read_bytes() == raw, "Wire bytes changed")
    for options in [(), ("--ranges",)]:
        result = json.loads(cli("sum-shares", *options, new))
        require((result["sum"], result["rows"]) == (str(total), rows), "Wrong share total")
    for ticker, delta in [("FICT", 0), ("SYNTH", 2700), ("FICT", 5399), ("MISSING", 0)]:
        start = OPEN_NS + delta * 10**9
        args = ticker, start, start + 10**9
        expected = json.loads(cli("query", old, *args))["answer"]
        require(json.loads(cli("query", new, *args))["answer"] == expected, "Lookup changed")
    if multi:
        damage(folder, packed, src, total)
        bad, dest = folder / "truncated.bace", folder / "failed.bace"
        bad.write_bytes(before[:-1])
        cli("place", bad, dest, reject=True)
        require(not dest.exists(), "Published conversion of damaged input")


def check_lookup_edges(folder):
    """Compare both layouts to raw integer arithmetic over a disordered clock."""
    raw = bytearray()
    records = []
    for i in range(65536 + 4096 + 17):
        # Cross 256-value Pcodec batches, timestamp pages and a block boundary.
        t = OPEN_NS + i + (31 if i % 97 == 0 else 0)
        ticker = b"RARE    " if i % 4096 in (0, 255, 256, 257) else b"REGULAR "
        shares = (i * 59) % 100000 + 1
        price = 20000 - i % 251
        records.append((t, ticker, shares, price))
        raw.extend(struct.pack(">HcHH", 36, b"A", 1 if ticker == b"RARE    " else 2,
                               i & 65535))
        raw.extend(t.to_bytes(6, "big"))
        raw.extend(struct.pack(">QcI8sI", i+1, b"B", shares, ticker, price))
    src, old, new = [folder / f for f in ("edge.itch", "edge.bace", "edge-placed.bace")]
    src.write_bytes(raw)
    cli("v1-convert", src, old)
    cli("place", old, new)
    for ticker in (b"RARE    ", b"REGULAR ", b"NONE    "):
        for low, high in [(0, 90000), (1, 255), (255, 257), (257, 258), (4096, 8200),
                          (65530, 65543), (65536, 65537), (65536+4096, 80000), (80000, 90000)]:
            start, end = OPEN_NS + low, OPEN_NS + high
            rows = [(q,p) for t,s,q,p in records if s == ticker and start <= t < end]
            expected = [sum(q*p for q,p in rows), sum(q*10000 for q,_ in rows), len(rows)]
            for path in (old, new):
                result = json.loads(cli("query", path, ticker.decode().strip(), start, end))
                require(list(map(int, result["answer"])) == expected, "Wrong time prefix or price chain")
    damaged = folder / "magic.bace"
    data = bytearray(new.read_bytes())
    data[0] ^= 1
    damaged.write_bytes(data)
    for offset in (0, 90000):
        cli("query", damaged, "RARE", OPEN_NS+offset, OPEN_NS+offset+100, reject=True)


def main():
    os.umask(0o077)
    raw = sample()
    single = (struct.pack(">HcHH", 36, b"A", 1, 0) + OPEN_NS.to_bytes(6, "big") +
              struct.pack(">QcI8sI", 1, b"B", 0xffffffff, b"FICT    ", 12500))
    with tempfile.TemporaryDirectory(prefix="bace-ap1-") as tmp:
        root = Path(tmp)
        check_lookup_edges(root)
        exercise(root / "multiple blocks", raw, multi=True)
        exercise(root / "single", single)
        exercise(root / "empty lanes", raw[:14] * 33)
        exercise(root / "sparse with literal tail", raw[:14] * 65536 + single)
    print("PASS  AP1 placement, source parity, projections, lookups and corruption checks")


if __name__ == "__main__":
    main()
