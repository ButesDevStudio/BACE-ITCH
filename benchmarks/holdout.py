"""Offline v1 cross-version integrity check on one local, uncompressed ITCH stream.

Use trusted full-featured bace-bench binaries. Input and output stay outside
the checkout. No timing, paths, tickers or market answers are published.
"""
import argparse
from collections import Counter
import json
import os
from pathlib import Path
import tempfile

from reproduce import dataset, fingerprint, invoke, require


def same_bytes(left, right):
    with left.open("rb") as a, right.open("rb") as b:
        while True:
            block = a.read(1 << 20)
            require(block == b.read(1 << 20), "byte comparison failed")
            if not block:
                return


def validate(binary, reference, source, tmp):
    # The Python wire parser counts every frame. It picks the first A/F order
    # and sums the same ticker in [its timestamp, its timestamp + one second).
    info, (window,) = dataset(source, None)
    symbol = window["symbol"].to_bytes(8, "big").decode("ascii").rstrip(" ")
    require(symbol and window["end"] - window["start"] == 10**9, "invalid query")
    bins = {"reference": reference, "candidate": binary}
    digests = {name: fingerprint(exe) for name, exe in bins.items()}
    archives = {}
    checks = Counter()

    def check_source(result):
        require(result["source_compared"] is True and result["decoded"] is True
                and result["messages"] == info["rows"] and result["source_bytes"] == info["bytes"],
                "incomplete source verification")

    first = tmp / "reference-1.bace"
    for writer, exe in bins.items():
        for workers in (1, 4):
            archive = tmp / f"{writer}-{workers}.bace"
            result = invoke(exe, "v1-convert", source, archive, workers=workers)
            check_source(result)
            require(result["workers"] == workers and result["archive_bytes"] == archive.stat().st_size,
                    "wrong worker count or archive length")
            checks["verified_conversions"] += 1
            if archive != first:
                same_bytes(first, archive)
                checks["archive_comparisons"] += 1
            if workers == 1:
                archives[writer] = archive

    for reader, writer in (("candidate", "reference"), ("reference", "candidate")):
        exe, archive = bins[reader], archives[writer]
        check_source(invoke(exe, "verify", archive, source))
        checks["cross_reader_verifications"] += 1
        scan = invoke(exe, "v1-scan", archive, 4, source, 0, info["bytes"])
        require(scan["workers"] == 4 and scan["rows"] == info["rows"]
                and scan["wire_verified"] is True, "four-worker scan failed")
        checks["four_worker_wire_scans"] += 1
        for workers in (1, 4):
            restored = tmp / "restored.itch"
            result = invoke(exe, "restore", archive, restored, workers=workers)
            require(result["decode_workers"] == workers and result["messages"] == info["rows"],
                    "unexpected restore mode or row count")
            same_bytes(source, restored)
            restored.unlink()
            checks[f"restores_{workers}_worker"] += 1
        query = invoke(exe, "v1-query", archive, symbol, window["start"], window["end"])
        require(query["answer"] == window["reference"], "lookup disagrees with raw ITCH")
        checks["query_comparisons"] += 1

    require(fingerprint(source) == info["sha256"], "input changed during validation")
    require(all(fingerprint(exe) == digests[name] for name, exe in bins.items()),
            "executable changed during validation")
    return dict(verified=True, rows=info["rows"], source_bytes=info["bytes"],
                source_sha256=info["sha256"], archive_bytes=first.stat().st_size,
                archive_sha256=fingerprint(first), binary_sha256=digests,
                distinct_binaries=len(set(digests.values())) == 2,
                query_windows=1, checks=dict(checks))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("binary", "reference-bin", "input", "output"):
        parser.add_argument("--" + name, required=True, type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    root = Path(__file__).resolve().parents[1]
    source = args.input.resolve(strict=True)
    out = args.output.absolute()
    require(source.is_file() and not source.is_relative_to(root), "use an external regular input")
    require(not out.resolve().is_relative_to(root), "output must be outside this checkout")
    require(not os.path.lexists(out), "output directory must be new")
    out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=out.parent, prefix=".bace-check-") as scratch:
        tmp = Path(scratch)
        result = validate(args.binary.resolve(strict=True), args.reference_bin.resolve(strict=True),
                          source, tmp)
        summary = tmp / "summary.json"
        summary.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        out.mkdir()
        summary.replace(out / summary.name)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
