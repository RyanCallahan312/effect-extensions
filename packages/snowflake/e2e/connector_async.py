"""Exercise real async DML plus a controlled detached acknowledgement."""

import json
import os
import subprocess
from collections import Counter
from pathlib import Path
from threading import Event
from urllib.parse import parse_qs, urlsplit

import snowflake.connector

from connector_chunks import Handler, serve
from connector_contract import checked_server


SQL = "INSERT INTO ASYNC_TEST.PUBLIC.ASYNC_WRITES (ID, NOTE) VALUES (?, ?)"
COMPLETE = "00000000-0000-4000-8000-000000000011"
DETACHED = "00000000-0000-4000-8000-000000000012"
DETACHED_JS = "00000000-0000-4000-8000-000000000013"
AUTH = 'Snowflake Token="async-fixture-session"'


def launch(origin, fixture):
    subprocess.run(
        ["node", "--test", str(Path(__file__).with_name("connector-async.mjs"))],
        check=True, timeout=25, env={
            **os.environ, "ASYNC_ORIGIN": origin, "ASYNC_FIXTURE": fixture,
        },
    )


def real_writes(start_server):
    with start_server(host="127.0.0.1") as settings:
        backend = f"http://127.0.0.1:{settings['port']}"
        with snowflake.connector.connect(
            **settings, database="ASYNC_TEST", schema="PUBLIC", paramstyle="qmark",
            enable_server_session_keep_alive_auto_detection=False,
        ) as connection, connection.cursor() as cursor:
            cursor.execute("CREATE TABLE ASYNC_WRITES (ID NUMBER(38,0), NOTE VARCHAR)")
            cursor.execute_async(SQL, (9007199254740993, "official Python"))
            query_id = cursor.sfqid
            assert connection.get_query_status(query_id).name == "SUCCESS"
            with connection.cursor() as results:
                results.get_results_from_sfqid(query_id)
                assert results.fetchall() == [(1,)]

            submissions = []
            acknowledgements = []

            def observe_request(operation, body, _auth):
                if operation == "submitQuery":
                    request = json.loads(body)
                    assert request["sqlText"] == SQL
                    assert request["asyncExec"] is True
                    submissions.append(request["bindings"])

            def observe_response(operation, body):
                if operation == "submitQuery":
                    response = json.loads(body)
                    assert response["success"] and response.get("code") is None
                    assert response["data"]["rowset"] == [["1"]]
                    assert response["data"]["statementTypeId"] == 12544
                    acknowledgements.append(response["data"]["queryId"])

            with checked_server(
                backend, observe_request=observe_request, observe_response=observe_response,
            ) as (origin, operations):
                launch(origin, "fakesnow")
            assert operations["submitQuery"] == operations["getQueryStatus"] == operations["pollResult"] == 2
            assert len(set(acknowledgements)) == 2 and query_id not in acknowledgements
            assert [entry["1"] for entry in submissions] == [
                {"type": "FIXED", "value": "9007199254740994"},
                {"type": "FIXED", "value": "9007199254740995"},
            ]
            cursor.execute("SELECT ID, NOTE FROM ASYNC_WRITES ORDER BY ID")
            assert cursor.fetchall() == [
                (9007199254740993, "official Python"),
                (9007199254740994, "public JS"),
                (9007199254740995, "public Effect"),
            ]
    print("Fakesnow asyncExec writes acknowledged after execution and independently verified by Python.", flush=True)


def controlled_acknowledgements():
    release = Event()
    received = Counter()

    class Pending(Handler):
        def do_POST(self):
            url = urlsplit(self.path)
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            if url.path == "/session/v1/login-request":
                self.send_json({
                    "token": "async-fixture-session", "masterToken": "async-fixture-master",
                    "masterValidityInSeconds": 14400, "validityInSeconds": 3600,
                    "sessionId": 1, "serverVersion": "9.0.0",
                })
                return
            if self.headers.get("Authorization") != AUTH:
                self.send_error(401)
                return
            if url.path == "/session" and parse_qs(url.query).get("delete") == ["true"]:
                received["logout"] += 1
                self.send_json({})
                return
            request = json.loads(body) if body else {}
            ids = {
                "SELECT COMPLETE_ASYNC": COMPLETE, "SELECT DETACHED_ASYNC": DETACHED,
                "SELECT DETACHED_JS": DETACHED_JS,
            }
            query_id = ids.get(request.get("sqlText"))
            if url.path != "/queries/v1/query-request" or not query_id or request.get("asyncExec") is not True:
                self.send_error(400)
                return
            received[query_id] += 1
            reply = {"success": True, "code": "333334", "data": {"queryId": query_id}}
            self.send_body(json.dumps(reply).encode(), "application/json")

        def do_GET(self):
            path = urlsplit(self.path).path
            if path == "/__release_async":
                release.set()
                self.send_json({})
                return
            if self.headers.get("Authorization") != AUTH:
                self.send_error(401)
                return
            if path == f"/monitoring/queries/{COMPLETE}":
                received["status"] += 1
                self.send_json({"queries": [{"status": "SUCCESS" if release.is_set() else "RUNNING"}]})
                return
            if path == f"/queries/{COMPLETE}/result":
                received["result"] += 1
                if not release.is_set():
                    self.send_error(409, "Result requested before release")
                    return
                self.send_json({
                    "queryId": COMPLETE, "queryResultFormat": "json", "statementTypeId": 4096,
                    "rowtype": [{"name": "VALUE", "type": "text", "nullable": False}],
                    "rowset": [["released"]], "returned": 1, "total": 1,
                })
                return
            self.send_error(400)

    with serve(Pending) as backend, checked_server(backend, passthrough=("/__release_async",)) as (origin, operations):
        launch(origin, "pending")
        assert operations["submitQuery"] == 3
        assert operations["cancelByRequestId"] == operations["cancelByQueryId"] == 0
    assert received == {COMPLETE: 1, DETACHED: 1, DETACHED_JS: 1, "status": 2, "result": 1, "logout": 1}, received


def run(start_server):
    real_writes(start_server)
    controlled_acknowledgements()
