# /// script
# requires-python = ">=3.11"
# dependencies = ["pyarrow==26.0.1", "fakesnow[server]==0.13.2", "snowflake-connector-python==5.3.0", "adbc-driver-snowflake==1.11.0"]
# ///
"""Run native ADBC and the public connector against data seeded from the offline fixture."""

import argparse
import hashlib
import importlib.metadata
import json
import logging
import os
import runpy
import subprocess
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

import adbc_driver_snowflake
import pyarrow as pa
import snowflake.connector
from fakesnow import server
from fakesnow.server import app, shared_fs

from interval_fixture import prepare_intervals
from json_chunks_fixture import prepare_json_chunks
from uuid_fixture import prepare_uuids
from vector_fixture import PreparedResponses, prepare as prepare_vectors


def seed(fixture, settings):
    manifest = json.loads((fixture / "manifest.json").read_text(encoding="utf-8"))
    mixed = next(entry for entry in manifest["workloads"] if entry["name"] == "mixed")
    data = (fixture / mixed["file"]).read_bytes()
    assert hashlib.sha256(data).hexdigest() == mixed["ipcSha256"]
    table = pa.ipc.open_stream(data).read_all()
    assert table.num_rows == mixed["rows"]

    with snowflake.connector.connect(
        **settings, database="BENCH_DB", schema="PUBLIC",
        enable_server_session_keep_alive_auto_detection=False,
    ) as connection, connection.cursor() as cursor:
        cursor.execute("""
            CREATE TABLE BENCH_VARIED (
                N NUMBER(19,0), ID VARCHAR, AMOUNT NUMBER(38,4), BYTES BINARY, NOTE VARCHAR
            )
        """)

    with shared_fs.duck_conn.cursor() as duck:
        duck.register("varied_fixture_seed", table)
        duck.execute("""
            INSERT INTO BENCH_DB.PUBLIC.BENCH_VARIED
            SELECT CAST(ID AS BIGINT), ID, AMOUNT, BYTES, NOTE FROM varied_fixture_seed
        """)
        stored = duck.sql("""
            SELECT ID, AMOUNT, BYTES, NOTE
            FROM BENCH_DB.PUBLIC.BENCH_VARIED ORDER BY N
        """).to_arrow_table()
    assert stored.to_pylist() == table.to_pylist(), "seed must preserve exact decimals and bytes"
    return table


def column_projection(table):
    names = ["AMOUNT", "BYTES"]
    digest = hashlib.sha256()
    for row in table.select(names).to_pylist():
        amount = None if row["AMOUNT"] is None else format(row["AMOUNT"], "f")
        binary = None if row["BYTES"] is None else row["BYTES"].hex()
        digest.update((json.dumps([amount, binary], separators=(",", ":")) + "\n").encode())
    return {"names": names, "orderedSha256": digest.hexdigest()}


@contextmanager
def fixture_directory(path, scripts, vectors):
    if path is not None:
        yield path
        return
    with TemporaryDirectory(prefix="snowflake-varied-arrow-") as directory:
        path = Path(directory)
        if not vectors:
            prepare = runpy.run_path(str(scripts / "run-typed-decode.py"))["prepare"]
            prepare(path, 20_000)
        yield path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture", type=Path, help="reuse a previously generated Arrow fixture")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--vectors", action="store_true", help="compare independently generated VECTOR wire responses")
    modes.add_argument("--json-chunks", action="store_true", help="compare mixed connector JSON with remote chunks")
    modes.add_argument("--intervals", action="store_true", help="compare independently generated interval wire responses")
    modes.add_argument("--uuids", action="store_true", help="compare independently generated UUID wire responses")
    modes.add_argument("--columns", action="store_true", help="compare direct AMOUNT/BYTES column materialization from a four-column Arrow query")
    parser.add_argument("--positional", action="store_true", help="compare positional value arrays on executed varied data")
    parser.add_argument("--stored-result", action="store_true",
                        help="with --columns, compare same-session stored result GET with fresh SQL")
    parser.add_argument(
        "--baseline", type=Path, help="also measure a built connector snapshot on varied data or with --json-chunks"
    )
    parser.add_argument("--adbc-library", type=Path, help="use this native Snowflake ADBC shared library")
    parser.add_argument("--adbc-version", help="declared version of the external native ADBC library")
    parser.add_argument("--cpu-profile-dir", type=Path,
                        help="save Node CPU profiles for replaying the captured mixed result in copy and view modes")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.stored_result and not args.columns:
        parser.error("--stored-result requires --columns")
    if (args.adbc_library is None) != (args.adbc_version is None):
        parser.error("--adbc-library and --adbc-version must be supplied together")
    if args.adbc_library is not None:
        args.adbc_library = args.adbc_library.resolve()
        if not args.adbc_library.is_file() or not args.adbc_version.strip():
            parser.error("the external ADBC library must exist and have a nonempty declared version")
    arrow_replay = args.vectors or args.intervals or args.uuids
    if args.cpu_profile_dir and (arrow_replay or args.json_chunks or args.columns):
        parser.error("--cpu-profile-dir needs an executed mixed named or positional row workload")
    if args.positional and (arrow_replay or args.json_chunks):
        parser.error("--positional runs only on the executed varied-data workload")
    if args.columns and (args.positional or args.baseline):
        parser.error("--columns already compares physical column access with indexed reads and cannot be combined with --positional or --baseline")
    if (arrow_replay or args.json_chunks) and args.fixture is not None:
        parser.error("replay modes generate their own fixtures and cannot be combined with --fixture")
    if args.baseline is not None:
        if arrow_replay:
            parser.error("--baseline is supported on varied data and --json-chunks")
        args.baseline = args.baseline.resolve()
        if not all((args.baseline / name).is_file() for name in ("session.js", "values.js")):
            parser.error("--baseline must point to a built directory containing session.js and values.js")
    root = Path(__file__).parent
    metrics_class = runpy.run_path(str(root / "run-fakesnow.py"))["ServerMetrics"]
    logging.disable(logging.INFO)
    with fixture_directory(args.fixture, root, arrow_replay) as fixture:
        if args.vectors:
            app.add_middleware(PreparedResponses, responses=prepare_vectors(fixture))
        if args.intervals:
            app.add_middleware(PreparedResponses, responses=prepare_intervals(fixture))
        if args.uuids:
            app.add_middleware(PreparedResponses, responses=prepare_uuids(fixture))
        if args.json_chunks:
            responses = {}
            objects = {}
            app.add_middleware(PreparedResponses, responses=responses, objects=objects)
        app.add_middleware(metrics_class)
        with server(host="127.0.0.1") as settings:
            projection = None
            if args.json_chunks:
                prepared_responses, prepared_objects = prepare_json_chunks(fixture, settings["port"])
                responses.update(prepared_responses)
                objects.update(prepared_objects)
            elif not arrow_replay:
                table = seed(fixture, settings)
                if args.columns:
                    projection = column_projection(table)
            report = benchmark(args, fixture, settings, root, projection)
    if args.output:
        args.output.write_text(report, encoding="utf-8")
    else:
        print(report, end="")


def benchmark(args, fixture, settings, root, projection=None):
    versions = {
        name: importlib.metadata.version(name)
        for name in ("fakesnow", "adbc-driver-snowflake", "snowflake-connector-python", "duckdb", "pyarrow")
    }
    native_library = args.adbc_library or Path(adbc_driver_snowflake._driver_path())
    versions.update(
        adbcNativeSource="external library" if args.adbc_library else "pinned Python wheel",
        adbcNativeVersion=args.adbc_version or versions["adbc-driver-snowflake"],
        adbcNativeSha256=hashlib.sha256(native_library.read_bytes()).hexdigest(),
    )
    return subprocess.check_output(
        ["node", "--expose-gc", str(root / "typed-decode-live.mjs"), str(fixture)],
        timeout=180, text=True,
        env={
            **os.environ,
            "FAKESNOW_PORT": str(settings["port"]),
            "BENCH_ADBC_LIBRARY": str(native_library),
            "BENCH_CPU_PROFILE_DIR": str(args.cpu_profile_dir.resolve()) if args.cpu_profile_dir else "",
            "BENCH_PACKAGE_VERSIONS": json.dumps(versions),
            "BENCH_VECTORS": "1" if args.vectors else "0",
            "BENCH_JSON_CHUNKS": "1" if args.json_chunks else "0",
            "BENCH_INTERVALS": "1" if args.intervals else "0",
            "BENCH_UUIDS": "1" if args.uuids else "0",
            "BENCH_POSITIONAL": "1" if args.positional else "0",
            "BENCH_STORED_RESULT": "1" if args.stored_result else "0",
            "BENCH_COLUMN_PROJECTION": json.dumps(projection),
            "BENCH_BASELINE_DIST": str(args.baseline) if args.baseline else "",
        },
    )


if __name__ == "__main__":
    main()
