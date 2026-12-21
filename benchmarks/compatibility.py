"""Check the Original BACE v1 profile against the 0.1.0 synthetic fixture."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import tempfile

from smoke import ROOT, ROWS, require, sample

# Captured from preview 0.1.0. Never refresh these during the test.
SOURCE_SHA = "859e8f6dc03518c02e706675523288afc3c1c9384181ed15ecd6d9c2517c633d"
ARCHIVE_SHA = "fc2019e9f3a7339f0d2d7621784ba37eb4223b496207f2884c1b3d763c5537a8"
WINDOW = ("FICT", "34200000000000", "34201000000000")
ANSWER = ["1047310400", "10020000", "4"]


def call(binary, *args, reject=False, workers=1):
    env = dict(os.environ, BACE_ENCODE_WORKERS=str(workers), BACE_DECODE_WORKERS=str(workers))
    if binary is not None:
        env["BACE_BIN"] = str(binary)
    result = subprocess.run([ROOT / "bace", *map(str, args)], cwd=ROOT,
                            env=env, text=True, capture_output=True)
    require(result.returncode == int(reject) and "panicked" not in result.stderr,
            f"{args[0]} returned {result.returncode}, expected {int(reject)}\n{result.stderr[-800:]}")
    if not reject:
        return json.loads(result.stdout)


def read_back(reader, archive, source, target, workers):
    proof = call(reader, "verify", archive, source, workers=workers)
    require(proof["source_compared"] and proof["messages"] == ROWS, "source parity check missing")
    result = call(reader, "query", archive, *WINDOW)
    require(result["answer"] == ANSWER, "FICT query changed")
    call(reader, "restore", archive, target, workers=workers)
    require(target.read_bytes() == source.read_bytes(), "restored source differs")


def damage_checks(folder, packed, raw):
    damaged, target = folder / "bad.bace", folder / "failed.itch"
    for index in (0, 8, 12, len(packed) // 2, len(packed) - 1, None):
        body = bytearray(packed)
        if index is None:
            body.pop()
        else:
            body[index] ^= 1
        damaged.write_bytes(body)
        call(None, "verify", damaged, reject=True)
        call(None, "restore", damaged, target, reject=True)
        require(not target.exists(), "published partial output")
        if index in (0, 8, len(packed) - 1, None):
            call(None, "query", damaged, *WINDOW, reject=True)

    # Only the first complete segment may be published after truncation.
    damaged.write_bytes(packed + packed[:-1])
    call(None, "verify", damaged, reject=True)
    call(None, "query", damaged, *WINDOW, reject=True)
    report = call(None, "recover", damaged, target)
    require(report["segments"] == 1 and report.get("damage") and target.read_bytes() == raw,
            "recovery failed to isolate the intact segment")
    truncated = folder / "short.itch"
    truncated.write_bytes(raw[:-1])
    out = folder / "invalid.bace"
    call(None, "convert", truncated, out, reject=True)
    require(not out.exists(), "published an incomplete source")


def check(folder, reference):
    raw = sample()
    require(sha256(raw).hexdigest() == SOURCE_SHA, "source fixture changed")
    source = folder / "source.itch"
    source.write_bytes(raw)
    builds = [("candidate", None, 1), ("parallel", None, 4)]
    if reference:
        require(reference.is_file(), "missing reference executable")
        builds.append(("reference", reference, 1))
    for name, binary, workers in builds:
        archive = folder / f"{name}.bace"
        info = call(binary, "v1-convert", source, archive, workers=workers)
        require(info["source_compared"] and info["workers"] == workers, "unchecked conversion")
        require(sha256(archive.read_bytes()).hexdigest() == ARCHIVE_SHA,
                f"{name} differs from the frozen v1 bytes")
        read_back(None, archive, source, folder / f"{name}.itch", workers)
    candidate = folder / "candidate.bace"
    if reference:
        read_back(reference, candidate, source, folder / "old-reader.itch", 1)
    damage_checks(folder, candidate.read_bytes(), raw)
    require(source.read_bytes() == raw, "original input changed")
    return dict(profile="BACEITCH-v1/fusion-pco8", messages=ROWS, archive_sha256=ARCHIVE_SHA,
                source_sha256=SOURCE_SHA, query=ANSWER, fixture_verified=True,
                reference_binary_sha256=sha256(reference.read_bytes()).hexdigest() if reference else None)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference-bin", type=Path, help="trusted preview 0.1.0 bace-bench executable")
    args = parser.parse_args()
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="bace-v1-") as tmp:
        print(json.dumps(check(Path(tmp), args.reference_bin.resolve(strict=True)
                               if args.reference_bin else None), sort_keys=True))
