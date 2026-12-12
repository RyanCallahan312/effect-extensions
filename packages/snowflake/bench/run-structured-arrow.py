# /// script
# requires-python = ">=3.11"
# dependencies = ["pyarrow==26.0.1", "fakesnow[server]==0.13.2", "snowflake-connector-python==5.3.0", "adbc-driver-snowflake==1.11.0"]
# ///
"""Compare fully materialized native structured Arrow results over loopback."""

import argparse
import base64
import hashlib
import json
import logging
import os
import runpy
import subprocess
import sys
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
from fakesnow import server
from fakesnow.server import app

from vector_fixture import PreparedResponses


def compact(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def normalize(value):
    if isinstance(value, (Decimal, int)):
        return str(value)
    if isinstance(value, dict):
        return {key: normalize(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [normalize(item) for item in value]
    return value


def prepare(path, root):
    # Import the same independently generated schema and rows as connector E2E.
    sys.path.insert(0, str(root.parent / "e2e"))
    from structured_arrow import ROWS, SQL, native_structured_result

    data = native_structured_result()["data"]
    original = pa.ipc.open_stream(base64.b64decode(data["rowsetBase64"])).read_all()
    rows = ROWS * 2000
    table = pa.Table.from_arrays(list(zip(*rows, strict=True)), schema=original.schema)
    output = pa.BufferOutputStream()
    with pa.ipc.new_stream(output, table.schema) as writer:
        writer.write_table(table, max_chunksize=300)
    ipc = output.getvalue().to_pybytes()
    restored = pa.ipc.open_stream(ipc).read_all()
    assert list(zip(*(column.to_pylist() for column in restored.columns), strict=True)) == rows

    data.update(returned=len(rows), total=len(rows), rowsetBase64=base64.b64encode(ipc).decode("ascii"))
    body = compact({"success": True, "data": data}).encode("utf-8")
    (path / "body.json").write_bytes(body)
    expected = normalize(ROWS)
    (path / "manifest.json").write_text(compact({
        "sql": SQL,
        "names": table.column_names,
        "rows": len(rows),
        "expectedCycle": expected,
        "bodySha256": hashlib.sha256(body).hexdigest(),
        "ipcSha256": hashlib.sha256(ipc).hexdigest(),
        "orderedSha256": hashlib.sha256("".join(
            compact(expected[index % len(expected)]) + "\n" for index in range(len(rows))
        ).encode("utf-8")).hexdigest(),
        "responseBytes": len(body),
        "pyarrow": pa.__version__,
    }), encoding="utf-8")
    return {SQL: body}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--adbc-library", type=Path, required=True)
    parser.add_argument("--adbc-version", default="v1.16.0")
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    root = Path(__file__).resolve().parent
    library = args.adbc_library.resolve()
    if not library.is_file() or not args.adbc_version.strip():
        parser.error("an existing native DLL and version are required")
    logging.disable(logging.INFO)
    with TemporaryDirectory(prefix="snowflake-structured-arrow-") as directory:
        directory = Path(directory)
        metrics = runpy.run_path(str(root / "run-fakesnow.py"))["ServerMetrics"]
        app.add_middleware(PreparedResponses, responses=prepare(directory, root))
        app.add_middleware(metrics)
        with server(host="127.0.0.1") as settings:
            report = subprocess.check_output(
                ["node", "--expose-gc", str(root / "structured-arrow.mjs"), str(directory)],
                timeout=90, encoding="utf-8",
                env={
                    **os.environ,
                    "FAKESNOW_PORT": str(settings["port"]),
                    "BENCH_ADBC_LIBRARY": str(library),
                    "BENCH_ADBC_VERSION": args.adbc_version,
                    "BENCH_ADBC_SHA256": hashlib.sha256(library.read_bytes()).hexdigest(),
                    "BENCH_BASELINE_DIST": str(args.baseline.resolve()) if args.baseline else "",
                },
            )
        if args.output:
            args.output.write_text(report, encoding="utf-8")
        else:
            print(report, end="")


if __name__ == "__main__":
    main()
