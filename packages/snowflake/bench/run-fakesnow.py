# /// script
# requires-python = ">=3.11"
# dependencies = ["fakesnow[server]==0.13.2", "snowflake-connector-python==5.3.0", "adbc-driver-snowflake==1.11.0"]
# ///
"""Run two Node drivers against one temporary Snowflake-compatible HTTP server."""

import argparse
import csv
import gzip
import importlib.metadata
import json
import logging
import os
import re
import subprocess
from hashlib import sha256
from pathlib import Path
from platform import python_version
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter_ns, process_time_ns
from unittest.mock import patch
from urllib.parse import parse_qs
from urllib.request import urlopen

import snowflake.connector
from fakesnow import server as start_server
from fakesnow.server import app, sessions, shared_fs
from starlette.responses import JSONResponse

from wire_replay import WireReplay


CONNECT_SQL = "SELECT 'connected' AS VALUE"
CONNECT_QUERY_TAG = "bench-fresh-first-query"


class ServerMetrics:
    def __init__(self, app, *, connect=False, query_tag=None, track_query_bodies=False):
        self.app = app
        self.connect = connect
        self.query_tag = query_tag
        self.track_query_bodies = track_query_bodies
        self.query_body_bytes = 0
        self.query_sql_bytes = 0
        self.array_bind_requests = 0
        self.requests = 0
        self.body_bytes = 0
        self.handler_ns = 0
        self.partition_ns = 0
        self.replayed_requests = 0
        self.login_requests = 0
        self.query_requests = 0
        self.result_get_requests = 0
        self.active_queries = 0
        self.peak_queries = 0
        self.pool_trace = None
        self.login_handler_ns = 0
        self.query_handler_ns = 0
        self.logout_handler_ns = 0
        self.logout_requests = 0
        self.pat_logins = 0
        self.connect_queries = 0
        self.connect_logouts = 0

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        if scope["path"] == "/__bench/metrics":
            if scope["query_string"] == b"resetPoolPeak=1":
                self.peak_queries = self.active_queries
            if scope["query_string"] == b"tracePool=1":
                self.pool_trace = []
                self.peak_queries = self.active_queries
            metrics = {
                "cpuMs": process_time_ns() / 1e6,
                "requests": self.requests,
                "replayedRequests": self.replayed_requests,
                "bytes": self.body_bytes,
                "handlerMs": self.handler_ns / 1e6,
                "partitionMs": self.partition_ns / 1e6,
                "loginRequests": self.login_requests,
                "queryRequests": self.query_requests,
                "resultGetRequests": self.result_get_requests,
                "peakQueries": self.peak_queries,
                "poolTrace": self.pool_trace,
            }
            if self.connect:
                metrics.update(
                    loginHandlerMs=self.login_handler_ns / 1e6,
                    queryHandlerMs=self.query_handler_ns / 1e6,
                    logoutHandlerMs=self.logout_handler_ns / 1e6,
                    logoutRequests=self.logout_requests,
                    patLogins=self.pat_logins,
                    connectQueries=self.connect_queries,
                    connectLogouts=self.connect_logouts,
                )
            if self.track_query_bodies:
                metrics.update(queryBodyBytes=self.query_body_bytes, querySqlBytes=self.query_sql_bytes,
                               arrayBindRequests=self.array_bind_requests)
            response = JSONResponse(metrics)
            if scope["query_string"] == b"stopPoolTrace=1":
                self.pool_trace = None
            return await response(scope, receive, send)

        start = perf_counter_ns()
        if scope["method"] == "GET" and scope["path"].startswith("/queries/") and scope["path"].endswith("/result"):
            self.result_get_requests += 1
        query = scope["path"] == "/queries/v1/query-request"
        login = scope["path"] == "/session/v1/login-request"
        logout = (
            self.connect and scope["method"] == "POST" and scope["path"] == "/session"
            and parse_qs(scope["query_string"]).get(b"delete") == [b"true"]
        )
        observe = self.connect and (login or query or logout) and scope["method"] == "POST"
        track = self.track_query_bodies and query and scope["method"] == "POST"
        request_body = bytearray() if observe or track else None
        pat = False
        query_matches = False
        logout_matches = False
        headers = dict(scope["headers"]) if observe else {}
        auth = re.fullmatch(rb'Snowflake Token="([^"]+)"', headers.get(b"authorization", b"")) if observe else None
        session_auth = auth is not None and auth.group(1).decode("ascii", errors="replace") in sessions
        if logout:
            logout_matches = session_auth and headers.get(b"content-length", b"0") == b"0"

        async def inspect_connect_request():
            nonlocal pat, query_matches
            message = await receive()
            if request_body is not None and message["type"] == "http.request":
                request_body.extend(message.get("body", b""))
                if not message.get("more_body", False):
                    if login:
                        params = parse_qs(scope["query_string"])
                        pat = (
                            params.get(b"databaseName") == [b"BENCH_DB"]
                            and params.get(b"schemaName") == [b"PUBLIC"]
                            and explicit_pat(request_body, headers.get(b"content-encoding"))
                        )
                    elif query and observe:
                        query_matches = session_auth and matching_connect_query(
                            request_body, headers.get(b"content-encoding"), self.query_tag
                        )
                    if track:
                        self.query_body_bytes += len(request_body)
                        payload = gzip.decompress(request_body) if request_body.startswith(b"\x1f\x8b") else request_body
                        decoded = json.loads(payload)
                        self.query_sql_bytes += len(decoded["sqlText"].encode("utf-8"))
                        self.array_bind_requests += any(
                            isinstance(binding["value"], list)
                            for binding in decoded.get("bindings", {}).values()
                        )
                    request_body.clear()
            return message
        if query:
            self.active_queries += 1
            self.peak_queries = max(self.active_queries, self.peak_queries)

        async def record(message):
            if message["type"] == "http.response.body":
                self.body_bytes += len(message.get("body", b""))
                if not message.get("more_body", False):
                    self.requests += 1
                    self.query_requests += int(query)
                    self.login_requests += int(login)
                    if scope.get("bench_wire_replay"):
                        self.replayed_requests += 1
                    elapsed = perf_counter_ns() - start
                    self.handler_ns += elapsed
                    if self.connect:
                        if login:
                            self.login_handler_ns += elapsed
                            self.pat_logins += int(pat)
                        if query:
                            self.query_handler_ns += elapsed
                            self.connect_queries += int(query_matches)
                        if logout:
                            self.logout_handler_ns += elapsed
                            self.logout_requests += 1
                            self.connect_logouts += int(logout_matches)
                    if query and self.pool_trace is not None:
                        params = parse_qs(scope["query_string"].decode("ascii"))
                        self.pool_trace.append({
                            "requestId": params.get("requestId", [None])[0],
                            "handlerMs": elapsed / 1e6,
                        })
                    if b"partition=" in scope["query_string"]:
                        self.partition_ns += elapsed
            await send(message)

        try:
            await self.app(scope, inspect_connect_request if request_body is not None else receive, record)
        finally:
            if query:
                self.active_queries -= 1


def request_json(body, encoding):
    return json.loads(gzip.decompress(body) if encoding == b"gzip" else body)


def explicit_pat(body, encoding):
    try:
        data = request_json(body, encoding)["data"]
        username = data.get("LOGIN_NAME")
        return (
            isinstance(username, str) and username.casefold() == "fake"
            and data.get("AUTHENTICATOR") == "PROGRAMMATIC_ACCESS_TOKEN"
            and data.get("TOKEN") == "bench-fakesnow-pat"
            and "PASSWORD" not in data
        )
    except (AttributeError, EOFError, IndexError, KeyError, OSError, TypeError, ValueError):
        return False


def matching_connect_query(body, encoding, query_tag):
    try:
        request = request_json(body, encoding)
        return (
            request.get("sqlText") == CONNECT_SQL
            and not request.get("bindings")
            and (query_tag is None or request.get("parameters", {}).get("QUERY_TAG") == query_tag)
        )
    except (AttributeError, EOFError, OSError, TypeError, ValueError):
        return False


def connect_native_insert(settings, library):
    from adbc_driver_manager import dbapi

    port = settings["port"]
    return dbapi.connect(
        driver=library,
        uri=f"fake:fake@127.0.0.1:{port}/BENCH_DB/PUBLIC?account=fake&protocol=http",
        autocommit=True,
        db_kwargs={"adbc.snowflake.sql.client_option.request_timeout": "5s"},
    )


def verify_native_insert_version(settings, library, native_driver, *, explicit):
    from adbc_driver_manager import dbapi

    with connect_native_insert(settings, library) as connection:
        try:
            info = connection.adbc_get_info()
        except dbapi.NotSupportedError:
            info = {}

    reported = info.get("driver_version")
    declared = native_driver["version"]
    semver = r"v?(\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?)"
    reported_match = re.fullmatch(semver, reported) if isinstance(reported, str) else None
    verified = False
    if explicit and reported_match:
        declared_match = re.fullmatch(semver, declared)
        if not declared_match or declared_match.group(1) != reported_match.group(1):
            raise ValueError(
                f"Native ADBC version mismatch: --adbc-version {declared!r}; "
                f"selected library reported {reported!r} via adbc_get_info()"
            )
        verified = True
    return {
        **native_driver,
        "reportedName": info.get("driver_name"),
        "reportedVersion": reported,
        "reportedVersionSource": "ADBC GetInfo (DRIVER_VERSION)",
        "versionCheck": "verified" if verified else "unavailable" if explicit else "wheel pin",
    }


def python_adbc_insert(settings, row_count, library, native_driver, *, scalar_sql=None, exact_nullable=False):
    import pyarrow as pa

    port = settings["port"]
    metrics_url = f"http://127.0.0.1:{port}/__bench/metrics"
    table = "BENCH_INSERT_SQL"
    first = 9_007_199_254_740_993 if exact_nullable else 1
    expected = [
        (n, None if exact_nullable and index % 7 == 1 else
         f"item '{n}' {sha256(str(n).encode('ascii')).hexdigest()}")
        for index, n in enumerate(range(first, first + row_count))
    ]
    statement = f'INSERT INTO "{table}" ("ID", "PAYLOAD") VALUES (?, ?)'
    if scalar_sql is not None:
        assert scalar_sql == statement + ", (?, ?)" * (row_count - 1)

    def metrics():
        with urlopen(metrics_url, timeout=5) as response:
            return json.load(response)

    def describe(values):
        return {"max": max(values), "median": median(values), "min": min(values)}

    samples = []
    with (
        snowflake.connector.connect(
            **settings,
            database="BENCH_DB",
            schema="PUBLIC",
            enable_server_session_keep_alive_auto_detection=False,
        ) as verifier_connection,
        verifier_connection.cursor() as verifier,
        connect_native_insert(settings, library) as native_connection,
        native_connection.cursor() as native,
    ):
        for trial in range(9):
            verifier.execute(f"DELETE FROM {table}")
            before = metrics()
            start = perf_counter_ns()
            if scalar_sql is not None:
                sql = statement + ", (?, ?)" * (row_count - 1)
                if exact_nullable:
                    parameters = {}
                    for index, (record_id, payload) in enumerate(expected):
                        parameters[f"id_{index}"] = pa.array([record_id], type=pa.int64())
                        parameters[f"payload_{index}"] = pa.array([payload], type=pa.string())
                    parameters = pa.table(parameters)
                else:
                    parameters = [tuple(value for row in expected for value in row)]
            else:
                sql = statement
                batch = pa.table({
                    "ID": pa.array([row[0] for row in expected], type=pa.int64()),
                    "PAYLOAD": pa.array([row[1] for row in expected], type=pa.string()),
                })
            submit = perf_counter_ns()
            if scalar_sql is not None:
                native.executemany(sql, parameters)
            else:
                native.executemany(sql, batch)
            acknowledged = perf_counter_ns()
            if scalar_sql is not None:
                del parameters
            done = perf_counter_ns()
            wall_ms = (done - start) / 1e6
            if scalar_sql is not None:
                assert sql == scalar_sql
            affected = native.rowcount
            after = metrics()
            requests = after["requests"] - before["requests"]
            writes = after["queryRequests"] - before["queryRequests"]
            verifier.execute(f"SELECT ID, PAYLOAD FROM {table} ORDER BY ID")
            stored = verifier.fetchall()
            if affected != row_count or stored != expected or requests < 1 or (scalar_sql is not None and (requests != 1 or writes != 1)):
                raise RuntimeError(
                    f"Python ADBC insert verification failed: rowcount={affected}, "
                    f"persisted={len(stored)}, requests={requests}"
                )
            if trial > 0:
                handler_ms = after["handlerMs"] - before["handlerMs"]
                sample = {
                    "affectedRows": affected,
                    "executemanyMs": (acknowledged - submit) / 1e6,
                    "handlerSubtractedMs": wall_ms - handler_ms,
                    "httpRequests": requests,
                    "prepareParametersMs": (submit - start) / 1e6,
                    "responseBytes": after["bytes"] - before["bytes"],
                    "rowsPerSecond": row_count * 1000 / wall_ms,
                    "serverHandlerMs": handler_ms,
                    "sqlRequests": writes,
                    "wallMs": wall_ms,
                }
                if "queryBodyBytes" in after:
                    sample.update(
                        arrayBindRequests=after["arrayBindRequests"] - before["arrayBindRequests"],
                        requestBodyBytes=after["queryBodyBytes"] - before["queryBodyBytes"],
                        sqlBytes=after["querySqlBytes"] - before["querySqlBytes"],
                    )
                samples.append(sample)
        verifier.execute(f"DELETE FROM {table}")

    return {
        "label": (
            "Native Python ADBC single-statement scalar-bound VALUES reference"
            if scalar_sql is not None else "Native Python ADBC Arrow executemany reference"
        ),
        "methodology": (
            "One warmup and eight samples after the counterbalanced Node blocks, "
            "using the same temporary server, table, and records. Python and Node "
            "samples are not counterbalanced across runtimes. Parameter preparation "
            "ends before synchronous DBAPI executemany, which includes binding, "
            "execution, acknowledgement, and any internal statement handling. "
            "Wall time includes release of the temporary flattened input. "
            "Rowcount lookup, cursor acquisition and close, "
            "connection lifecycle, and persistence verification are outside timing. "
            "Handler-subtracted wall is an elapsed residual, including input, "
            "transfer, and scheduling effects. The separate Python Snowflake "
            "connector checks every persisted row outside timing. "
            + (
                "This reference runs after the Arrow executemany reference. Its one flattened parameter record uses the exact "
                "quoted SQL checked on the connector path and must produce exactly one measured write request. "
                "Timing includes placeholder and parameter record construction, bind, execute and acknowledgement."
                if scalar_sql is not None else "executemany supplies an Arrow table to the native driver. "
                "Its measured request count may exceed one."
            )
        ),
        "runtime": {
            "python": python_version(), "pyarrow": pa.__version__,
            "adbcDriverManager": importlib.metadata.version("adbc-driver-manager"),
            "nativeAdbc": native_driver,
        },
        "samples": samples,
        "summary": {key: describe([sample[key] for sample in samples]) for key in samples[0]},
    }


def node_sdk_json_result(conn, query_id, cached, metadata):
    """Return Fakesnow's executed result using the JSON format understood by both drivers."""
    rows = list(zip(*(column.to_pylist() for column in cached.table.columns), strict=True)) if cached.table else []
    return JSONResponse({
        "data": {
            "finalDatabaseName": conn.database,
            "finalSchemaName": conn.schema,
            "parameters": [{"name": "TIMEZONE", "value": "Etc/UTC"}],
            "queryId": query_id,
            "queryResultFormat": "json",
            "returned": len(rows),
            "rowset": rows,
            "rowtype": cached.rowtype(),
            "statementTypeId": metadata.type_id,
            "total": len(rows),
        },
        "success": True,
    })


def node_sdk_benchmark(args, port):
    sdk_root = args.node_sdk.resolve()
    sdk_manifest = sdk_root / "node_modules" / "snowflake-sdk" / "package.json"
    if not sdk_manifest.is_file():
        raise SystemExit(f"--node-sdk must point to an npm prefix containing snowflake-sdk@{args.sdk_version}")
    versions = {key: importlib.metadata.version(key) for key in (
        "fakesnow", "snowflake-connector-python", "duckdb"
    )}
    if versions["fakesnow"] != "0.13.2":
        raise SystemExit("--node-sdk requires fakesnow==0.13.2")
    # Fakesnow's regular query route executes the SQL for both connections.
    # Only its rendering is changed because the pinned Node SDK expects rowset.
    with patch("fakesnow.server.query_result_response", node_sdk_json_result):
        result = subprocess.run(
            [
                "node", "--expose-gc", str(Path(__file__).with_name("node-sdk.mjs")),
                str(sdk_root), args.sdk_version,
            ],
            check=True, stdout=subprocess.PIPE, text=True, timeout=300,
            env={
                **os.environ,
                "BENCH_PACKAGE_VERSIONS": json.dumps(versions),
                "BENCH_SDK_SAMPLES": str(args.sdk_samples),
                "BENCH_SDK_WARMUPS": str(args.sdk_warmups),
                "FAKESNOW_PORT": str(port),
            },
        )
    if args.output:
        args.output.write_text(result.stdout, encoding="utf-8")
    else:
        print(result.stdout, end="")


def stage_copy_benchmark(args, settings, cursor):
    import fakesnow.copy_into as fakesnow_copy

    parse_options = fakesnow_copy._params

    def parse_copy_options(expr, *options, **kwargs):
        # Fakesnow 0.13.2 treats the presence of FORCE/PURGE as true.
        # Omission means false to that emulator and keeps explicit false on the wire.
        expr = expr.copy()
        expr.set("params", [
            parameter for parameter in expr.args["params"]
            if not (
                parameter.this.name.upper() in {"FORCE", "PURGE"}
                and parameter.expression.this is False
            )
        ])
        return parse_options(expr, *options, **kwargs)

    cursor.execute("CREATE STAGE BENCH_CSV")
    cursor.execute("CREATE TABLE COPY_LOAD (ID NUMBER(19,0), PAYLOAD VARCHAR)")
    cursor.execute("CREATE TABLE ARRAY_LOAD (ID NUMBER(19,0), PAYLOAD VARCHAR)")
    row_count = 512
    sample_pairs = 6
    first_id = 9007199254740993
    rows = [(first_id + n, f'row {n}, "\u96ea"') for n in range(row_count)]
    staged = []
    with TemporaryDirectory(prefix="snowflake-copy-") as temp_dir:
        for run in range(sample_pairs + 2):
            csv_file = Path(temp_dir) / f"rows-{run}.csv"
            with csv_file.open("w", encoding="utf-8", newline="") as stream:
                csv.writer(stream).writerows(rows)
            begin = perf_counter_ns()
            cursor.execute(f"PUT 'file://{csv_file.as_posix()}' @BENCH_CSV/batches AUTO_COMPRESS=FALSE")
            uploaded = cursor.fetchall()
            assert len(uploaded) == 1 and uploaded[0][6] == "UPLOADED", uploaded
            staged.append({
                "bytes": csv_file.stat().st_size,
                "file": csv_file.name,
                "uploadMs": (perf_counter_ns() - begin) / 1e6,
            })
        with patch.object(fakesnow_copy, "_params", parse_copy_options):
            result = subprocess.run(
                ["node", str(Path(__file__).with_name("stage-copy.mjs"))],
                check=True, stdout=subprocess.PIPE, text=True, timeout=120,
                env={
                    **os.environ,
                    "FAKESNOW_PORT": str(settings["port"]),
                    "BENCH_COPY_INPUT": json.dumps({
                        "files": staged, "firstId": str(first_id), "rowCount": row_count,
                        "samplePairs": sample_pairs,
                    }),
                },
            )
    if args.output:
        args.output.write_text(result.stdout, encoding="utf-8")
    else:
        print(result.stdout, end="")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, help="save all samples as JSON")
    parser.add_argument("--node-sdk", type=Path, metavar="NPM_PREFIX",
                        help="compare the Promise connector with an installed Snowflake Node SDK")
    parser.add_argument("--stage-copy", action="store_true", help="compare staged CSV COPY with array binds")
    parser.add_argument("--sdk-version", default="2.3.1", help="exact expected SDK version for --node-sdk")
    parser.add_argument("--sdk-samples", type=int, default=10, help="measured pairs for --node-sdk")
    parser.add_argument("--sdk-warmups", type=int, default=2, help="warmup pairs for --node-sdk")
    parser.add_argument(
        "--insert", action="store_true", help="benchmark live inserts and verify persisted rows"
    )
    parser.add_argument(
        "--pool", action="store_true", help="compare fixed-width pools for concurrent reads"
    )
    parser.add_argument(
        "--connect", action="store_true", help="compare fresh connector and ADBC sessions on loopback"
    )
    parser.add_argument("--query-tag", action="store_true", help="tag the first query in --connect")
    parser.add_argument(
        "--arrow-ipc", action="store_true", help="compare public Arrow IPC streaming and direct ADBC with one Arrow JS consumer"
    )
    parser.add_argument(
        "--insert-rows", type=int, metavar="N", help="rows per insert, from 1 to 200,000 (default: 128)"
    )
    parser.add_argument("--insert-array", action="store_true",
                        help="include connector array binds with --insert --connector-arrow")
    parser.add_argument("--adbc-library", type=Path, help="native Snowflake ADBC shared library for --insert or --connect")
    parser.add_argument("--adbc-version", help="declared version of that external native library")
    parser.add_argument(
        "--wire-replay",
        action="store_true",
        help="replay warmed Fakesnow responses for direct ADBC and synchronous SQL API",
    )
    parser.add_argument(
        "--names", action="store_true", help="compare configured result name mapping on wide rows"
    )
    parser.add_argument(
        "--connector-arrow",
        action="store_true",
        help="include connector read paths, or connector literal/bound writes when combined with --insert",
    )
    parser.add_argument(
        "--export-ndjson",
        action="store_true",
        help="compare exporting ordered text columns as positional NDJSON",
    )
    args = parser.parse_args()
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", args.sdk_version):
        parser.error("--sdk-version must be an exact production version like 3.4.1")
    if not 2 <= args.sdk_samples <= 100 or not 1 <= args.sdk_warmups <= 20:
        parser.error("--sdk-samples must be 2 to 100 and --sdk-warmups 1 to 20")
    if (args.node_sdk is not None or args.stage_copy) and (
        (args.node_sdk is not None and args.stage_copy) or args.insert or args.connect or args.pool or args.wire_replay or args.export_ndjson
        or args.names or args.connector_arrow or args.arrow_ipc or args.insert_rows is not None
    ):
        parser.error("--node-sdk and --stage-copy select standalone modes")
    if args.insert_array and not (args.insert and args.connector_arrow):
        parser.error("--insert-array requires --insert --connector-arrow")
    if args.query_tag and not args.connect:
        parser.error("--query-tag requires --connect")
    query_tag = CONNECT_QUERY_TAG if args.query_tag else None
    if (args.adbc_library is None) != (args.adbc_version is None):
        parser.error("--adbc-library and --adbc-version must be supplied together")
    if args.adbc_library is not None:
        if not (args.insert or args.connect):
            parser.error("--adbc-library requires --insert or --connect")
        args.adbc_library = args.adbc_library.resolve()
        if not args.adbc_library.is_file() or not args.adbc_version.strip():
            parser.error("the external ADBC library must exist and have a nonempty declared version")
    if args.connect and (
        args.insert or args.pool or args.wire_replay or args.export_ndjson
        or args.names or args.connector_arrow or args.arrow_ipc or args.insert_rows is not None
    ):
        parser.error("--connect runs standalone and cannot be combined with other benchmark modes")
    if args.insert and (args.wire_replay or args.export_ndjson or args.names or args.arrow_ipc):
        parser.error("--insert runs live writes and cannot be combined with --wire-replay, --names, --export-ndjson, or --arrow-ipc")
    if args.pool and (args.insert or args.wire_replay or args.export_ndjson or args.names or args.connector_arrow or args.arrow_ipc):
        parser.error("--pool runs independent live concurrent reads")
    if sum((args.export_ndjson, args.names, args.connector_arrow, args.arrow_ipc)) > 1:
        parser.error("--names, --export-ndjson, --connector-arrow and --arrow-ipc select different comparisons")
    if args.insert_rows is not None:
        if not args.insert:
            parser.error("--insert-rows requires --insert")
        if not 1 <= args.insert_rows <= 200_000:
            parser.error("--insert-rows must be between 1 and 200,000")
    logging.disable(logging.INFO)
    if args.wire_replay:
        app.add_middleware(WireReplay)
    app.add_middleware(
        ServerMetrics, connect=args.connect, query_tag=query_tag,
        track_query_bodies=args.stage_copy or args.insert_array or args.node_sdk is not None,
    )
    with start_server(host="127.0.0.1") as settings:
        with snowflake.connector.connect(
            **settings,
            database="BENCH_DB",
            schema="PUBLIC",
            enable_server_session_keep_alive_auto_detection=False,
        ) as connection, connection.cursor() as cursor:
            if args.stage_copy:
                stage_copy_benchmark(args, settings, cursor)
                return
            if args.insert:
                cursor.execute("CREATE TABLE BENCH_INSERT_SQL (ID NUMBER(19,0), PAYLOAD VARCHAR)")
            elif not args.connect:
                cursor.execute("""
                    CREATE TABLE BENCH_ROWS AS
                    SELECT N, TO_VARCHAR(N) AS ID, SHA2(TO_VARCHAR(N), 256) AS PAYLOAD
                    FROM (SELECT ROW_NUMBER() OVER (ORDER BY SEQ4()) AS N
                          FROM TABLE(GENERATOR(ROWCOUNT => 20000)))
                """)
                cursor.execute("""
                    CREATE TABLE BENCH_TYPED_ROWS AS
                    SELECT N, ID,
                           (9007199254740992 + N)::NUMBER(19,0) AS EXACT_INT,
                           ('12345678901234567890.' || LPAD(TO_VARCHAR(MOD(N, 100)), 2, '0'))::NUMBER(22,2) AS EXACT_DECIMAL,
                           CASE WHEN MOD(N, 4) = 0 THEN NULL ELSE 'tag-' || ID END AS NULLABLE_TEXT,
                           TO_BINARY(SUBSTR(PAYLOAD, 1, 8), 'HEX') AS BYTES
                    FROM BENCH_ROWS
                """)
        if args.node_sdk is not None:
            node_sdk_benchmark(args, settings["port"])
            return
        # The single-connection Effect ADBC pool reads a session ID at startup.
        # Fakesnow lacks this function. Measured queries never call the macro.
        if not (args.insert or args.connect):
            shared_fs.duck_conn.execute("CREATE MACRO BENCH_DB.PUBLIC.CURRENT_SESSION() AS '1'")
        # Restrict both connections to the same loopback origin. The DLL comes
        # from the official Python wheel, loaded by the Node ADBC driver manager.
        versions = {key: importlib.metadata.version(key) for key in (
            "adbc-driver-snowflake", "fakesnow", "snowflake-connector-python", "duckdb"
        )}
        import adbc_driver_snowflake

        native_library = args.adbc_library or Path(adbc_driver_snowflake._driver_path())
        native_driver = {
            "source": "external library" if args.adbc_library else "pinned Python wheel",
            "version": args.adbc_version or versions["adbc-driver-snowflake"],
            "sha256": sha256(native_library.read_bytes()).hexdigest(),
        }
        if args.insert:
            native_driver = verify_native_insert_version(
                settings, native_library, native_driver, explicit=args.adbc_library is not None
            )
        versions["nativeAdbc"] = native_driver
        script = (
            "connection.mjs" if args.connect else "pool.mjs" if args.pool
            else "insert.mjs" if args.insert else "arrow-ipc.mjs" if args.arrow_ipc else "fakesnow.mjs"
        )
        result = subprocess.run(
            ["node", *(["--expose-gc"] if args.arrow_ipc else []), str(Path(__file__).with_name(script))],
            check=True, stdout=subprocess.PIPE, text=True, timeout=300,
            env={
                **os.environ,
                "BENCH_QUERY_TAG": query_tag or "",
                "FAKESNOW_PORT": str(settings["port"]),
                "BENCH_ADBC_LIBRARY": str(native_library),
                "BENCH_PACKAGE_VERSIONS": json.dumps(versions),
                "BENCH_CONNECTOR_ARROW": "1" if args.connector_arrow else "0",
                "BENCH_EXPORT_NDJSON": "1" if args.export_ndjson else "0",
                "BENCH_INSERT_ROWS": str(128 if args.insert_rows is None else args.insert_rows),
                "BENCH_INSERT_ARRAY": "1" if args.insert_array else "0",
                "BENCH_NAMES": "1" if args.names else "0",
                "BENCH_WIRE_REPLAY": "1" if args.wire_replay else "0",
            },
        )
        output = result.stdout
        if args.insert:
            report = json.loads(output)
            if "observations" in report:
                native_reference_key = (
                    "pythonAdbcArrowExecutemanyReference" if args.insert_array else "pythonAdbcArrayBindReference"
                )
                report[native_reference_key] = python_adbc_insert(
                    settings, report["rowCount"], native_library, native_driver,
                    exact_nullable=args.insert_array,
                )
                if args.connector_arrow:
                    report["pythonAdbcScalarBindReference"] = python_adbc_insert(
                        settings, report["rowCount"], native_library, native_driver,
                        scalar_sql=report["scalarValuesSql"],
                        exact_nullable=args.insert_array,
                    )
                output = json.dumps(report, indent=2) + "\n"
    if args.output:
        args.output.write_text(output, encoding="utf-8")
    else:
        print(output, end="")


if __name__ == "__main__":
    main()
