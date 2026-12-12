# /// script
# requires-python = ">=3.11"
# dependencies = ["fakesnow[server]==0.13.2", "snowflake-connector-python==5.3.0", "adbc-driver-manager==1.13.0", "pyarrow==26.0.1"]
# ///
"""Compare actual connector describe and Snowflake ADBC ExecuteSchema over the same loopback server."""

import argparse
import gzip
import importlib.metadata
import json
import logging
import os
import subprocess
from contextlib import ExitStack, contextmanager
from hashlib import sha256
from math import ceil
from pathlib import Path
from platform import machine, python_version
from statistics import median
from time import perf_counter_ns

import pyarrow as pa
import snowflake.connector
from adbc_driver_manager import dbapi
from fakesnow import server
from fakesnow.server import app, sessions
from starlette.requests import Request
from starlette.responses import JSONResponse


SQL = "SELECT AMOUNT, NOTE FROM BENCH_DESCRIBE"
COLUMNS = [
    {"name": "AMOUNT", "type": "fixed", "precision": 20, "scale": 4, "nullable": True},
    {"name": "NOTE", "type": "text", "precision": None, "scale": None, "nullable": True},
]
MODES = ["js", "effect", "nativeAdbcExecuteSchema"]
WARMUPS = 6


def scalar_fixture(width):
    if width == 2:
        return SQL, COLUMNS, "CREATE TABLE BENCH_DESCRIBE (AMOUNT NUMBER(20,4), NOTE VARCHAR)"
    columns = [{**COLUMNS[index % 2], "name": f"C{index:02d}"} for index in range(width)]
    names = ", ".join(column["name"] for column in columns)
    definitions = ", ".join(
        f"{column['name']} {'NUMBER(20,4)' if column['type'] == 'fixed' else 'VARCHAR'}"
        for column in columns
    )
    return f"SELECT {names} FROM BENCH_DESCRIBE", columns, f"CREATE TABLE BENCH_DESCRIBE ({definitions})"


class DescribeMetrics:
    def __init__(self, app, results, enabled, sql, replay_rowtype=None):
        self.app = app
        self.results = results
        self.enabled = enabled
        self.sql = sql
        self.replay_rowtype = replay_rowtype

    async def __call__(self, scope, receive, send):
        if not self.enabled[0] or scope["type"] != "http":
            return await self.app(scope, receive, send)
        start = perf_counter_ns()
        if scope["path"] != "/queries/v1/query-request":
            return await self.app(scope, receive, send)

        body = await Request(scope, receive).body()
        headers = dict(scope["headers"])
        request = json.loads(gzip.decompress(body) if headers.get(b"content-encoding") == b"gzip" else body)
        if (
            scope["method"] != "POST" or request.get("sqlText") != self.sql
            or request.get("describeOnly") is not True or request.get("asyncExec")
            or request.get("bindings")
        ):
            rejection = JSONResponse({"success": False, "message": "Expected the unbound describeOnly probe"},
                                     status_code=400)
            return await rejection(scope, receive, send)

        forwarded = False
        parts = []

        async def read():
            nonlocal forwarded
            if forwarded:
                return await receive()
            forwarded = True
            return {"type": "http.request", "body": body, "more_body": False}

        async def record(message):
            if message["type"] == "http.response.body":
                parts.append(message.get("body", b""))
                if not message.get("more_body", False):
                    self.results.append(((perf_counter_ns() - start) / 1e6, b"".join(parts)))
            await send(message)

        if self.replay_rowtype is None:
            return await self.app(scope, read, record)

        auth = headers.get(b"authorization", b"")
        token = auth.decode("ascii").removeprefix('Snowflake Token="').removesuffix('"')
        assert token in sessions
        response = JSONResponse({
            "success": True,
            "data": {
                "numberOfBinds": 0,
                "queryId": "00000000-0000-4000-8000-000000000001",
                "queryResultFormat": "arrow",
                "returned": 0,
                "rowsetBase64": "",
                "rowtype": self.replay_rowtype,
                "statementTypeId": 4096,
                "total": 0,
            },
        })
        return await response(scope, read, record)


@contextmanager
def connector_worker(port, sql, build=None):
    script = Path(__file__).with_name("describe.mjs")
    with subprocess.Popen(
        ["node", str(script)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, encoding="utf-8",
        env={**os.environ, "FAKESNOW_PORT": str(port), "BENCH_DESCRIBE_SQL": sql,
             "BENCH_DESCRIBE_BUILD": str(build or "")},
    ) as process:
        try:
            yield process
        finally:
            process.stdin.close()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
                raise
            if process.returncode != 0:
                raise RuntimeError(f"Public connector describe worker exited with status {process.returncode}")


def normalize(columns, recursive=False):
    normalized = []
    for column in columns:
        field = {"name": column.get("name"), "type": column["type"].lower(), "nullable": column["nullable"],
                 "precision": column.get("precision"), "scale": column.get("scale")}
        if recursive and column.get("fields") is not None:
            field["fields"] = normalize(column["fields"], recursive=True)
        normalized.append(field)
    return normalized


def worker_sample(worker, command):
    print(command, file=worker.stdin, flush=True)
    return json.loads(worker.stdout.readline())


def native_metadata(connection, args):
    info = connection.adbc_get_info()
    reported = info.get("driver_version")
    if not isinstance(reported, str) or reported.removeprefix("v") != args.adbc_version.removeprefix("v"):
        raise ValueError(f"Expected native Snowflake ADBC {args.adbc_version!r}; got {reported!r}")
    return {"name": info.get("driver_name"), "version": reported,
            "sha256": sha256(args.adbc_library.read_bytes()).hexdigest()}


def connector_build_hashes(path):
    return {
        file: sha256((path / file).read_bytes()).hexdigest()
        for file in ("session.js", "internal/result-column.js", "internal/session-transport.js")
    }


def native_sample(cursor, sql, columns):
    start = perf_counter_ns()
    schema = cursor.adbc_execute_schema(sql)
    elapsed = (perf_counter_ns() - start) / 1e6
    assert schema.names == [column["name"] for column in columns]
    for field, column in zip(schema, columns, strict=True):
        assert field.nullable == column["nullable"]
        if column["type"] == "fixed":
            assert field.type == pa.decimal128(column["precision"], column["scale"])
        else:
            assert pa.types.is_string(field.type) or pa.types.is_large_string(field.type)
    return {"clientMs": elapsed, "schema": str(schema)}


def sample(mode, worker, cursor, server_results, sql, columns, command=None):
    before = len(server_results)
    if mode == "nativeAdbcExecuteSchema":
        measured = native_sample(cursor, sql, columns)
    else:
        measured = worker_sample(worker, command or mode)
        assert measured.pop("columns") == columns
    assert len(server_results) == before + 1, "expected one describeOnly request"
    handler_ms, body = server_results[-1]
    envelope = json.loads(body)
    assert envelope["success"] is True
    response = envelope["data"]
    assert response["returned"] == response["total"] == response["numberOfBinds"] == 0
    assert response["queryResultFormat"] == "arrow" and response["rowsetBase64"] == ""
    assert normalize(response["rowtype"]) == columns
    if "queryId" in measured:
        assert measured.pop("queryId") == response["queryId"]
    return {
        **measured,
        "responseBytes": len(body),
        "serverHandlerMs": handler_ms,
        "clientMinusServerMs": measured["clientMs"] - handler_ms,
    }


def statistics(values):
    ordered = sorted(values)
    return {"min": ordered[0], "median": median(ordered), "p95": ordered[ceil(.95 * len(ordered)) - 1],
            "max": ordered[-1]}


def profile(worker, cursor, results, sql, columns):
    phases = ("publicToFetchMs", "fetchToHeadersMs", "headersToReadMs", "bodyReadMs", "bodyToResultMs")
    samples = {"trace": {"js": [], "effect": []}, "replay": {"js": [], "effect": []}}
    for block in range(16):
        modes = ("js", "effect") if block % 2 == 0 else ("effect", "js")
        for mode in modes:
            trace = sample(mode, worker, cursor, results, sql, columns, command=f"trace-{mode}")
            body = results[-1][1]
            before = len(results)
            replay = worker_sample(worker, f"replay-{mode}")
            assert len(results) == before, "replay must issue no HTTP requests"
            assert replay.pop("columns") == columns
            assert replay.pop("queryId") == json.loads(body)["data"]["queryId"]
            assert trace["phases"]["responseBytes"] == replay["phases"]["responseBytes"] == len(body)
            if block >= 4:
                samples["trace"][mode].append(trace)
                samples["replay"][mode].append({**replay, "responseSha256": sha256(body).hexdigest()})

    return {
        "methodology": (
            "Separate instrumented phase after the uninstrumented head-to-head. Twelve blocks after four warmups. "
            "Wrapped Fetch observes dispatch, headers, start of arrayBuffer read and body completion. "
            "The public operation verifies the original query ID and the same logical metadata. Replay injects "
            "the immediately preceding live response bytes into the real public driver through in-memory Fetch. "
            "The HTTP request counter must stay unchanged in replay. Phase medians are independent."
        ),
        "summaries": {
            kind: {
                mode: {
                    "clientMs": statistics([row["clientMs"] for row in entries]),
                    **{phase: statistics([row["phases"][phase] for row in entries]) for phase in phases},
                }
                for mode, entries in grouped.items()
            }
            for kind, grouped in samples.items()
        },
        "samples": samples,
    }


def run(args):
    sql, columns, ddl = scalar_fixture(48 if args.wide else 2)
    results = []
    enabled = [False]
    app.add_middleware(DescribeMetrics, results=results, enabled=enabled, sql=sql)
    with server(host="127.0.0.1") as settings:
        port = settings["port"]
        with snowflake.connector.connect(
            **settings, database="BENCH_DB", schema="PUBLIC",
            enable_server_session_keep_alive_auto_detection=False,
        ) as verifier, verifier.cursor() as fixture:
            fixture.execute(ddl)
            fields = fixture.describe(sql)
            assert [(field.name, field.precision, field.scale, field.is_nullable) for field in fields] == [
                (column["name"], column["precision"], column["scale"], column["nullable"])
                for column in columns
            ]

        with dbapi.connect(
            driver=args.adbc_library,
            uri=f"fake:fake@127.0.0.1:{port}/BENCH_DB/PUBLIC?account=fake&protocol=http",
            db_kwargs={"adbc.snowflake.sql.client_option.request_timeout": "5s"}, autocommit=True,
        ) as native, native.cursor() as cursor, connector_worker(port, sql) as worker:
            info = native_metadata(native, args)
            runtime = json.loads(worker.stdout.readline())
            enabled[0] = True
            samples = []
            for block in range(WARMUPS + args.blocks):
                offset = block // 2 % len(MODES)
                order = MODES[offset:] + MODES[:offset]
                if block % 2:
                    order.reverse()
                row = {mode: sample(mode, worker, cursor, results, sql, columns) for mode in order}
                if block >= WARMUPS:
                    samples.append({"order": order, **row})
            diagnostics = profile(worker, cursor, results, sql, columns) if args.profile else None

    metrics = ("clientMs", "serverHandlerMs", "clientMinusServerMs", "responseBytes")
    return {
        "methodology": (
            "The same unbound SELECT is described by two public Node connector APIs and the native Snowflake "
            "ADBC ExecuteSchema API exposed by Python DBAPI. Python ADBC and Node are separate runtimes. "
            "The verified version and hash identify the native DLL; the Node ADBC bridge has no ExecuteSchema call. "
            "All logical metadata match the official Python cursor.describe reference and predetermined table schema. "
            "A loopback guard rejects execution fallback and verifies one describeOnly request with an empty result per sample. "
            "Warm sessions, six warmup blocks, rotated and reversed order. Node's timer excludes interprocess communication "
            "and includes only the public operation. The DBAPI timer includes Arrow schema import. Server handler "
            "time is measured before its final response send. The wall-minus-handler residual includes loopback I/O and "
            "runtime overhead. p95 uses the nearest rank."
        ),
        "sql": sql,
        "columns": columns,
        "arrowSchema": samples[0]["nativeAdbcExecuteSchema"]["schema"],
        "warmups": WARMUPS,
        "blocks": args.blocks,
        "buildSha256": connector_build_hashes(Path(__file__).resolve().parent.parent / "dist"),
        "runtime": {
            **runtime, "python": python_version(), "architecture": machine(),
            "packages": {package: importlib.metadata.version(package) for package in (
                "adbc-driver-manager", "fakesnow", "pyarrow", "snowflake-connector-python",
            )},
            "native": info,
        },
        "results": {
            mode: {metric: statistics([row[mode][metric] for row in samples]) for metric in metrics}
            for mode in MODES
        },
        "pairedNativeMinusConnectorMs": {
            mode: statistics([row["nativeAdbcExecuteSchema"]["clientMs"] - row[mode]["clientMs"] for row in samples])
            for mode in ("js", "effect")
        },
        "samples": samples,
        **({"profile": diagnostics} if diagnostics is not None else {}),
    }


def nested(args):
    # Selected recursive wire fields match e2e/connector_structured.py's Python-verified fixture.
    fixture = json.loads(Path(__file__).with_name("describe-nested.json").read_text(encoding="utf-8"))
    sql, rowtype = fixture["sql"], fixture["rowtype"]
    expected = normalize(rowtype, recursive=True)
    flattened = normalize(rowtype)
    results = []
    enabled = [False]
    app.add_middleware(DescribeMetrics, results=results, enabled=enabled, sql=sql, replay_rowtype=rowtype)
    build = Path(__file__).resolve().parent.parent / "dist"
    builds = [("candidate", build)]
    if args.baseline is not None:
        builds.append(("baseline", args.baseline))
    samples = {name: [] for name, _ in builds}
    observed = {}
    digests = {}

    with server(host="127.0.0.1") as settings, ExitStack() as stack:
        port = settings["port"]
        native = stack.enter_context(dbapi.connect(
            driver=args.adbc_library,
            uri=f"fake:fake@127.0.0.1:{port}/BENCH_DB/PUBLIC?account=fake&protocol=http",
            db_kwargs={"adbc.snowflake.sql.client_option.request_timeout": "5s"}, autocommit=True,
        ))
        cursor = stack.enter_context(native.cursor())
        info = native_metadata(native, args)
        workers = {name: stack.enter_context(connector_worker(port, sql, path)) for name, path in builds}
        runtime = json.loads(workers["candidate"].stdout.readline())
        if "baseline" in workers:
            assert json.loads(workers["baseline"].stdout.readline()) == runtime
        enabled[0] = True
        schema = cursor.adbc_execute_schema(sql)
        assert schema.names == [field["name"] for field in expected]
        assert len(results) == 1
        native_fields = []
        for field, wanted in zip(schema, expected, strict=True):
            assert field.nullable == wanted["nullable"]
            assert pa.types.is_string(field.type) and field.type.num_fields == 0
            assert field.metadata[b"SNOWFLAKE_TYPE"].decode("ascii") == wanted["type"]
            native_fields.append({
                "name": field.name, "type": str(field.type), "nullable": field.nullable,
                "childCount": field.type.num_fields,
                "snowflakeType": field.metadata[b"SNOWFLAKE_TYPE"].decode("ascii"),
            })

        original = results[0][1]
        query_id = json.loads(original)["data"]["queryId"]
        for name, path in builds:
            before = len(results)
            wire = worker_sample(workers[name], "trace-effect")
            assert len(results) == before + 1 and results[-1][1] == original
            assert wire["queryId"] == query_id
            columns = wire["columns"]
            assert columns == expected or (name == "baseline" and columns == flattened)
            observed[name] = columns
            digests[name] = connector_build_hashes(path)

        request_count = len(results)
        for block in range(WARMUPS + args.blocks):
            order = builds if block % 2 == 0 else builds[::-1]
            for name, _ in order:
                replay = worker_sample(workers[name], "replay-effect")
                assert replay.pop("queryId") == query_id and replay.pop("columns") == observed[name]
                assert replay["phases"]["responseBytes"] == len(original)
                assert len(results) == request_count
                if block >= WARMUPS:
                    samples[name].append(replay)

    return {
        "methodology": (
            "Synthetic recursive metadata served by the same loopback Fakesnow instance on identical describeOnly SQL. "
            "The official ADBC ExecuteSchema call is an untimed capability check: it retains top-level Snowflake type labels "
            "but returns Arrow string with zero children. Connector-only replay records the baseline's recursive metadata "
            "fidelity. A baseline that drops recursive fields is a cost-only comparison. Both Effect paths replay the same "
            "response through in-memory Fetch; the post-body phase includes envelope and descriptor processing."
        ),
        "runtime": {**runtime, "python": python_version(), "native": info},
        "sql": sql, "responseBytes": len(original), "responseSha256": sha256(original).hexdigest(),
        "nativeFields": native_fields, "connectorFields": observed, "buildSha256": digests,
        "connectorFidelity": {
            name: "recursive" if columns == expected else "top-level only" for name, columns in observed.items()
        },
        "blocks": args.blocks, "warmups": WARMUPS,
        "summaries": {
            name: {"clientMs": statistics([p["clientMs"] for p in entries]),
                   "bodyToResultMs": statistics([p["phases"]["bodyToResultMs"] for p in entries])}
            for name, entries in samples.items()
        },
        "samples": samples,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--adbc-library", type=Path, required=True)
    parser.add_argument("--adbc-version", default="v1.16.0")
    parser.add_argument("--blocks", type=int, default=30)
    parser.add_argument("--profile", action="store_true", help="also trace and replay the connector response")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--wide", action="store_true", help="describe 48 scalar columns from a real Fakesnow table")
    modes.add_argument("--nested", action="store_true", help="probe native recursive schema capability and profile connector replay")
    parser.add_argument("--baseline", type=Path, help="also replay a compiled connector build in --nested")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    args.adbc_library = args.adbc_library.resolve()
    if not args.adbc_library.is_file() or not args.adbc_version.strip():
        parser.error("a native DLL and its version are required")
    if args.blocks < 6 or args.blocks % 6 != 0:
        parser.error("--blocks must be a positive multiple of six")
    if args.baseline is not None:
        args.baseline = args.baseline.resolve()
        if not args.nested or not (args.baseline / "session-js.js").is_file():
            parser.error("--baseline requires --nested and a compiled connector distribution")
    if args.profile and args.nested:
        parser.error("--nested includes replay profiling; use --profile with scalar workloads")
    logging.disable(logging.INFO)
    report = json.dumps(nested(args) if args.nested else run(args), indent=2) + "\n"
    if args.output:
        args.output.write_text(report, encoding="utf-8")
    else:
        print(report, end="")


if __name__ == "__main__":
    main()
