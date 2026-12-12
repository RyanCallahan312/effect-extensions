# /// script
# requires-python = ">=3.11"
# dependencies = ["pyarrow==26.0.1", "fakesnow[server]==0.13.2", "snowflake-connector-python==5.3.0", "adbc-driver-snowflake==1.11.0"]
# ///
"""Compare public JS row and batch iterators on one executed Fakesnow query."""

import argparse
import hashlib
import importlib.metadata
import json
import logging
import os
import runpy
import subprocess
from pathlib import Path

from fakesnow import server
from fakesnow.server import app


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--adbc-library", type=Path)
    parser.add_argument("--adbc-version", help="required version reported by the optional native library")
    parser.add_argument("--wire-replay", action="store_true",
                        help="capture one real Fetch body and replay it into the public JS iterators")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if (args.adbc_library is None) != (args.adbc_version is None):
        parser.error("--adbc-library and --adbc-version must be supplied together")
    if args.wire_replay and args.adbc_library is not None:
        parser.error("--wire-replay exercises only the JS client at its Fetch boundary")
    native = None
    if args.adbc_library is not None:
        library = args.adbc_library.resolve()
        if not library.is_file():
            parser.error("the native library must exist")
        native = {
            "externalLibrary": str(library),
            "sha256": hashlib.sha256(library.read_bytes()).hexdigest(),
            "version": args.adbc_version,
        }
    root = Path(__file__).parent
    typed = runpy.run_path(str(root / "run-typed-decode-live.py"))
    metrics = runpy.run_path(str(root / "run-fakesnow.py"))["ServerMetrics"]
    app.add_middleware(metrics)
    logging.disable(logging.INFO)
    versions = {
        name: importlib.metadata.version(name)
        for name in ("fakesnow", "duckdb", "pyarrow")
    }
    with typed["fixture_directory"](None, root, False) as fixture, server(host="127.0.0.1") as settings:
        typed["seed"](fixture, settings)
        completed = subprocess.run(
            ["node", str(root / "row-batches.mjs"), str(fixture)],
            capture_output=True,
            env={
                **os.environ,
                "BENCH_NATIVE": json.dumps(native),
                "BENCH_VERSIONS": json.dumps(versions),
                "BENCH_WIRE_REPLAY": "1" if args.wire_replay else "0",
                "FAKESNOW_PORT": str(settings["port"]),
            },
            text=True,
            timeout=120,
        )
        if completed.returncode:
            raise RuntimeError(completed.stderr)
    if args.output:
        args.output.write_text(completed.stdout, encoding="utf-8")
    else:
        print(completed.stdout, end="")


if __name__ == "__main__":
    main()
