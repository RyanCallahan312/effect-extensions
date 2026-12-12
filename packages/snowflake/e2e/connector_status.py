"""Check real Fakesnow status and controlled nonterminal/error snapshots."""

from base64 import b64decode
import json
import os
import subprocess
from pathlib import Path
from time import perf_counter_ns
from unittest.mock import patch

import pyarrow as pa
import snowflake.connector
from fakesnow import server
from fakesnow.server import app, to_conn, to_token
from starlette.requests import Request
from starlette.responses import JSONResponse

from connector_contract import checked_server


PREFIX = "/monitoring/queries/"
RUNNING = "00000000-0000-4000-8000-000000000001"
FAILED = "00000000-0000-4000-8000-000000000002"
MISSING = "00000000-0000-4000-8000-000000000003"
SNAPSHOTS = {
    RUNNING: {"id": RUNNING, "status": "RUNNING"},
    FAILED: {
        "id": FAILED,
        "status": "FAILED_WITH_ERROR",
        "errorCode": "002003",
        "errorMessage": "fixture failure",
    },
}


class StatusFixture:
    def __init__(self, downstream, records, result_reads, *, json_setup=False):
        self.downstream = downstream
        self.records = records
        self.requests = 0
        self.result_reads = result_reads
        self.json_setup = json_setup

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.downstream(scope, receive, send)
        if scope["path"] == "/__status_metrics":
            return await JSONResponse({"statuses": self.records, "requests": self.requests})(scope, receive, send)
        self.requests += 1
        if scope["method"] == "GET" and scope["path"].startswith("/queries/") and scope["path"].endswith("/result"):
            self.result_reads.append(scope["path"])
        if self.json_setup and scope["path"] == "/queries/v1/query-request":
            return await self.setup_query(scope, receive, send)
        if not scope["path"].startswith(PREFIX):
            return await self.downstream(scope, receive, send)

        start = perf_counter_ns()
        path = scope["path"]
        query_id = path.removeprefix(PREFIX).removeprefix("/")
        assert scope["method"] == "GET"
        pieces = []

        async def observe(message):
            if message["type"] == "http.response.body":
                pieces.append(message.get("body", b""))
                if not message.get("more_body"):
                    body = b"".join(pieces)
                    payload = json.loads(body)
                    assert payload["success"] is True
                    self.records.append({
                        "path": path, "bodyBytes": len(body),
                        "handlerMs": (perf_counter_ns() - start) / 1e6,
                        "queries": payload["data"]["queries"],
                        "prepared": query_id in SNAPSHOTS,
                    })
            await send(message)

        if query_id in SNAPSHOTS:
            to_conn(to_token(Request(scope, receive)))
            return await JSONResponse({
                "success": True,
                "data": {"queries": [SNAPSHOTS[query_id]]},
            })(scope, receive, observe)
        return await self.downstream(scope, receive, observe)

    async def setup_query(self, scope, receive, send):
        """Make the untimed real SELECT readable by SDK 2.3.1, which expects JSON."""
        pieces = []

        async def rewrite(message):
            if message["type"] == "http.response.body":
                pieces.append(message.get("body", b""))

        await self.downstream(scope, receive, rewrite)
        payload = json.loads(b"".join(pieces))
        assert payload["success"] is True
        data = payload["data"]
        table = pa.ipc.open_stream(b64decode(data.pop("rowsetBase64"), validate=True)).read_all()
        assert table.to_pylist() == [{"VALUE": "status probe"}]
        data.update(queryResultFormat="json", rowset=[["status probe"]], returned=1)
        await JSONResponse(payload)(scope, receive, send)


def run(benchmark=False):
    records = []
    result_reads = []
    with patch("fakesnow.server.app", StatusFixture(app, records, result_reads, json_setup=benchmark)), server(host="127.0.0.1") as settings:
        backend = f"http://127.0.0.1:{settings['port']}"
        env = {**os.environ, "STATUS_ORIGIN": backend}
        if benchmark:
            script = Path(__file__).resolve().parents[1] / "bench" / "query-status.mjs"
            return subprocess.check_output(["node", str(script)], timeout=50, env=env, text=True)
        with checked_server(backend) as (origin, exchanges):
            subprocess.run(
                ["node", "--test", str(Path(__file__).with_name("query-status.mjs"))],
                check=True, timeout=30, env={**env, "STATUS_ORIGIN": origin},
            )
            assert exchanges["getQueryStatus"] == 8 + (3 if env.get("SNOWFLAKE_REFERENCE_NODE") else 0)
            assert exchanges["pollResult"] == 4
        before = len(records)
        with snowflake.connector.connect(
            **settings, enable_server_session_keep_alive_auto_detection=False,
        ) as connection, connection.cursor() as cursor:
            cursor.execute("SELECT 9007199254740993 AS N, '雪' AS LABEL")
            assert cursor.fetchall() == [(9007199254740993, "雪")]
            assert connection.get_query_status(cursor.sfqid).name == "SUCCESS"
            assert connection.get_query_status(MISSING).name == "NO_DATA"
            assert connection.get_query_status(RUNNING).name == "RUNNING"
            info = connection.get_query_status_info(FAILED)
            assert info.status.name == "FAILED_WITH_ERROR"
            assert info.query_id == FAILED
            assert info.error_code == 2003
            assert info.error_message == "fixture failure"
            query_id = cursor.sfqid
            with connection.cursor() as restored:
                restored.get_results_from_sfqid(query_id)
                assert restored.fetchall() == [(9007199254740993, "雪")]
        assert len(records) - before == 6
        assert records[before]["path"] == PREFIX + "/" + cursor.sfqid
        assert len(result_reads) == 5 and result_reads[-1] == f"/queries/{query_id}/result"
    print("Official Python and public connector status and cached result reads passed.", flush=True)
