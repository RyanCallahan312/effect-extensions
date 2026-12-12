# /// script
# requires-python = ">=3.11"
# dependencies = ["pyarrow==26.0.1", "fakesnow[server]==0.13.2", "snowflake-connector-python==5.3.0", "adbc-driver-snowflake==1.11.0"]
# ///
"""Compare executed and prepared plain TEXT with equivalent Arrow dictionary TEXT."""

import argparse
import base64
import hashlib
import importlib.metadata
import json
import logging
import os
import runpy
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import snowflake.connector
from fakesnow import server
from fakesnow.server import app, shared_fs

from vector_fixture import PreparedResponses, compact


def prepare(directory):
    count = 20_000
    ids = [str(row) for row in range(1, count + 1)]
    categories = ["", "雪🚀", "O'Reilly", *[
        f"expedition {item:02} " + hashlib.sha256(str(item).encode()).hexdigest() * 2
        for item in range(29)
    ]]
    indices = [None if row % 17 == 0 else (row * 13 + row // 31) % len(categories)
               for row in range(1, count + 1)]
    labels = [None if index is None else categories[index] for index in indices]
    digest = hashlib.sha256()
    for row in zip(ids, labels, strict=True):
        digest.update((json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n").encode())

    plain = pa.array(labels, type=pa.string())
    encoded = pa.DictionaryArray.from_arrays(
        pa.array(indices, type=pa.int16()), pa.array(categories, type=pa.string())
    )
    responses = {}
    workloads = []
    rowtype = [
        {"name": "ID", "type": "text", "nullable": False, "length": 32},
        {"name": "LABEL", "type": "text", "nullable": True, "length": 1024},
    ]
    for name, column in (("plain", plain), ("dictionary", encoded)):
        schema = pa.schema([
            pa.field("ID", pa.string(), nullable=False, metadata={"logicalType": "TEXT", "byteLength": "128"}),
            pa.field("LABEL", column.type, metadata={"logicalType": "TEXT", "byteLength": "4096"}),
        ])
        table = pa.Table.from_arrays([pa.array(ids), column], schema=schema)
        buffer = pa.BufferOutputStream()
        with pa.ipc.new_stream(buffer, schema) as writer:
            writer.write_table(table, max_chunksize=5000)
        ipc = buffer.getvalue().to_pybytes()
        oracle = pa.ipc.open_stream(ipc)
        assert oracle.schema == schema
        batches = list(oracle)
        assert [batch.num_rows for batch in batches] == [5000] * 4
        assert [value for batch in batches for value in batch.column(0).to_pylist()] == ids
        assert [value for batch in batches for value in batch.column(1).to_pylist()] == labels
        file = f"{name}.arrow"
        (directory / file).write_bytes(ipc)
        query = f"SELECT ID, LABEL FROM BENCH_PREPARED_{name.upper()} ORDER BY N"
        payload = compact({"success": True, "data": {
            "queryId": name, "queryResultFormat": "arrow", "statementTypeId": 4096,
            "rowtype": rowtype, "returned": count, "total": count,
            "rowsetBase64": base64.b64encode(ipc).decode("ascii"),
        }}).encode("ascii")
        workloads.append({
            "name": name, "query": query, "file": file, "prepared": True,
            "physicalLabel": str(column.type), "ipcBytes": len(ipc),
            "ipcSha256": hashlib.sha256(ipc).hexdigest(), "responseBytes": len(payload),
        })
        responses[query] = payload
    workloads.insert(0, {
        "name": "executed", "query": "SELECT ID, LABEL FROM BENCH_EXECUTED ORDER BY N",
        "prepared": False,
    })
    manifest = {
        "rows": count, "names": ["ID", "LABEL"], "nulls": labels.count(None),
        "cardinality": len(categories), "orderedSha256": digest.hexdigest(), "workloads": workloads,
    }
    (directory / "manifest.json").write_text(compact(manifest), encoding="utf-8")
    return responses, pa.table({"ID": ids, "LABEL": labels})


def seed(table, settings):
    with snowflake.connector.connect(
        **settings, database="BENCH_DB", schema="PUBLIC",
        enable_server_session_keep_alive_auto_detection=False,
    ) as connection, connection.cursor() as cursor:
        cursor.execute("CREATE TABLE BENCH_EXECUTED (N BIGINT, ID VARCHAR, LABEL VARCHAR)")
    with shared_fs.duck_conn.cursor() as duck:
        duck.register("dictionary_fixture_seed", table)
        duck.execute("""INSERT INTO BENCH_DB.PUBLIC.BENCH_EXECUTED
                        SELECT CAST(ID AS BIGINT), ID, LABEL FROM dictionary_fixture_seed""")
        stored = duck.sql(
            "SELECT ID, LABEL FROM BENCH_DB.PUBLIC.BENCH_EXECUTED ORDER BY N"
        ).to_arrow_table()
    assert stored.to_pylist() == table.to_pylist()


def main():
    parser = argparse.ArgumentParser(
        description=__doc__,
        epilog=(
            "The built connector and native ADBC both read the same 20,000 ordered rows. "
            "Most repeated labels are 142 characters. The executed control uses Fakesnow; "
            "prepared plain and dictionary responses use identical logical values."
        ),
    )
    for option in ("--adbc-library", "--output"):
        parser.add_argument(option, required=True, type=Path)
    parser.add_argument("--baseline", type=Path, help="also compare a previously built connector dist")
    parser.add_argument("--adbc-version", required=True)
    parser.add_argument("--probe-only", action="store_true", help="probe once per path without timed samples")
    args = parser.parse_args()
    if args.baseline is not None and not (args.baseline / "session.js").is_file():
        parser.error("--baseline must point to a built connector dist")
    if not args.adbc_library.is_file():
        parser.error("--adbc-library must point to the native shared library")

    root = Path(__file__).parent
    metrics = runpy.run_path(str(root / "run-fakesnow.py"))["ServerMetrics"]
    logging.disable(logging.INFO)
    with TemporaryDirectory(prefix="snowflake-dictionary-") as directory:
        fixture = Path(directory)
        responses, table = prepare(fixture)
        app.add_middleware(PreparedResponses, responses=responses)
        app.add_middleware(metrics)
        with server(host="127.0.0.1") as settings:
            seed(table, settings)
            output = subprocess.check_output(
                ["node", str(root / "dictionary.mjs"), directory], text=True, timeout=180,
                env={
                    **os.environ,
                    "FAKESNOW_PORT": str(settings["port"]),
                    "BENCH_BASELINE": str(args.baseline.resolve()) if args.baseline else "",
                    "BENCH_ADBC_LIBRARY": str(args.adbc_library.resolve()),
                    "BENCH_ADBC_VERSION": args.adbc_version,
                    "BENCH_ADBC_SHA256": hashlib.sha256(args.adbc_library.read_bytes()).hexdigest(),
                    "BENCH_DICTIONARY_PROBE_ONLY": "1" if args.probe_only else "0",
                    "BENCH_VERSIONS": json.dumps({
                        name: importlib.metadata.version(name)
                        for name in ("fakesnow", "duckdb", "pyarrow")
                    }),
                },
            )
    args.output.write_text(output, encoding="utf-8")


if __name__ == "__main__":
    main()
