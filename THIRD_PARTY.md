# Third-party dependencies

[LICENSES.csv](LICENSES.csv) lists all 112 registry packages in [Cargo.lock](benchmarks/Cargo.lock), including optional and target-specific dependencies. The table below covers the 9 direct dependencies declared in [Cargo.toml](benchmarks/Cargo.toml). The license expressions belong to the dependencies. They do not set a license for BACE or any market data.

| Crate | Locked version | License expression |
| --- | --- | --- |
| `arrow` | 56.2.1 | `Apache-2.0` |
| `arrow-ipc` | 56.2.1 | `Apache-2.0` |
| `bytemuck` | 1.25.2 | `Zlib OR Apache-2.0 OR MIT` |
| `bytes` | 1.12.2 | `MIT` |
| `libc` | 0.2.191 | `MIT OR Apache-2.0` |
| `parquet` | 56.2.1 | `Apache-2.0` |
| `pco` | 1.1.0 | `Apache-2.0` |
| `serde_json` | 1.0.157 | `MIT OR Apache-2.0` |
| `zstd` | 0.13.6 | `BSD-3-Clause` |

This source package references dependencies through Cargo. It contains no crate archives or compiled executables. The [MIT license](LICENSE) covers the project’s own code. Pcodec (`pco` 1.1.0) declares [Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0). The lockfile’s `r-efi` entry offers MIT or Apache-2.0 as alternatives to LGPL. The inventory also records joint requirements for `unicode-ident` and `zstd-sys`.

## Verification

For each locked package, verify the crate archive's SHA-256 against the lockfile before reading its packaged `Cargo.toml`. The inventory records the matching name, version, checksum and original license field. The SPDX column expands the legacy `MIT/Apache-2.0` spelling to `MIT OR Apache-2.0`. Other expressions are unchanged.

## Release review

The inventory covers the source package. A particular build may use a subset of these dependencies. Before distributing a binary or vendored code, review the actual build and collect its applicable notices and license texts, including Arrow and Parquet notices, Unicode data and the Zstandard sources bundled with `zstd-sys`.

The `notice_files` column lists matching license, copying, notice and third-party filenames inside each archive. A blank means the filename scan found none. These crates still declare licenses in their manifests. Check upstream for the corresponding texts for `better_io`, `dtype_dispatch`, `flatbuffers`, `pco`, `r-efi`, `thrift`.

The optional three-date comparison uses the separately installed DuckDB Python package (tested with 2.0.1). The package is outside the Rust inventory and is not bundled. The command-line tool, synthetic checks and saved evidence audit run without DuckDB.
