"""Compare nested metadata across official Python and the connector on a synthetic HTTP fixture."""

import base64
import gzip
import json
import os
import subprocess
from collections import Counter
from contextlib import closing
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlsplit

import pyarrow as pa
import snowflake.connector
from snowflake.connector.constants import FIELD_ID_TO_NAME

from connector_chunks import Handler, serve
from connector_contract import checked_server
from structured_arrow import FIXTURE as NATIVE_FIXTURE
from structured_arrow import ROWS as NATIVE_ROWS
from structured_arrow import SQL as NATIVE_SQL
from structured_arrow import native_structured_ipc, native_structured_result


# Shared with the describe benchmark. ARRAY carries one type descriptor.
# MAP carries key then value. The array element and map key are unnamed here.
FIXTURE = json.loads((Path(__file__).resolve().parents[1] / "bench" / "describe-nested.json").read_text(encoding="utf-8"))
SQL = FIXTURE["sql"]
ROWTYPE = FIXTURE["rowtype"]
ARROW_SQL = SQL + " /* Arrow UTF8 */"
ROWS = [
    [r'{"Quoted \"Label\"":[1.2500,null]}', '{"a":2.5000}', "{}", "{}", "{}"],
    [None, None, None, None, None],
]


def wire_tree(column):
    return {
        "name": column.get("name"),
        "nullable": column["nullable"],
        "type": column["type"],
        "precision": column.get("precision"),
        "scale": column.get("scale"),
        "fields": [wire_tree(field) for field in column["fields"]] if column.get("fields") else None,
    }


def python_tree(column):
    return {
        "name": column.name,
        "nullable": column.is_nullable,
        "type": FIELD_ID_TO_NAME[column.type_code].lower(),
        "precision": column.precision,
        "scale": column.scale,
        "fields": [python_tree(field) for field in column.fields] if column.fields else None,
    }


def arrow_rows():
    schema = pa.schema([
        pa.field(column["name"], pa.string(), metadata={"logicalType": column["type"].upper()})
        for column in ROWTYPE
    ])
    table = pa.Table.from_arrays(list(zip(*ROWS, strict=True)), schema=schema)
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, schema) as writer:
        writer.write_table(table)
    return base64.b64encode(sink.getvalue().to_pybytes()).decode("ascii")


def run():
    assert json.loads(ROWS[0][0], parse_float=Decimal) == {'Quoted "Label"': [Decimal("1.2500"), None]}
    assert json.loads(ROWS[0][1], parse_float=Decimal) == {"a": Decimal("2.5000")}
    requests = []
    encoded = arrow_rows()
    native_reply = json.loads(NATIVE_FIXTURE.read_text(encoding="utf-8"))
    assert native_structured_result() == native_reply

    class Structured(Handler):
        def do_POST(self):
            path = urlsplit(self.path).path
            wire = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            if self.headers.get("Content-Encoding") == "gzip":
                wire = gzip.decompress(wire)
            body = json.loads(wire) if wire else {}
            if path == "/session/v1/login-request":
                self.send_json({
                    "token": "fixture-session-token", "masterToken": "fixture-master-token",
                    "validityInSeconds": 3600, "masterValidityInSeconds": 14400,
                    "sessionId": 1, "serverVersion": "9.0.0",
                })
                return
            if self.headers.get("Authorization") != 'Snowflake Token="fixture-session-token"':
                self.send_error(401)
                return
            if path in ("/session", "/telemetry/send"):
                self.send_json({})
                return
            sql = body.get("sqlText")
            if path == "/queries/v1/query-request" and sql == NATIVE_SQL and not body.get("bindings"):
                assert not body.get("describeOnly")
                requests.append(("native", False))
                self.send_json(native_reply["data"])
                return
            if path != "/queries/v1/query-request" or sql not in (SQL, ARROW_SQL) or body.get("bindings"):
                self.send_error(400)
                return
            describing = body.get("describeOnly") is True
            arrow = sql == ARROW_SQL
            requests.append((arrow, describing))
            rows = [] if describing else ROWS
            cells = {"rowsetBase64": "" if describing else encoded} if arrow else {"rowset": rows}
            self.send_json({
                "queryId": "00000000-0000-4000-8000-000000000001",
                "queryResultFormat": "arrow" if arrow else "json", "statementTypeId": 4096, "numberOfBinds": 0,
                "rowtype": ROWTYPE, **cells, "returned": len(rows), "total": len(rows),
            })

    with serve(Structured) as backend, checked_server(
        backend, passthrough=("/telemetry/send",),
    ) as (origin, exchanges):
        address = urlsplit(origin)
        expected = [wire_tree(column) for column in ROWTYPE]
        with closing(snowflake.connector.connect(
            account="structured-fixture", user="fixture", protocol=address.scheme,
            host=address.hostname, port=address.port,
            authenticator="OAUTH", token="local-test", network_timeout=5, login_timeout=5,
            enable_server_session_keep_alive_auto_detection=False,
        )) as connection, connection.cursor() as cursor:
            described = [python_tree(column) for column in cursor._describe_internal(SQL)]
            assert described == expected, described
            cursor.execute(SQL)
            executed = [python_tree(column) for column in cursor._description_internal]
            assert executed == expected, executed
            assert cursor.fetchall() == [tuple(row) for row in ROWS]
            cursor.execute(ARROW_SQL)
            arrow = [python_tree(column) for column in cursor._description_internal]
            assert arrow == expected, arrow
            assert cursor.fetchall() == [tuple(row) for row in ROWS]
            cursor.execute(NATIVE_SQL)
            native_metadata = [python_tree(column) for column in cursor._description_internal]
            assert native_metadata == [wire_tree(column) for column in native_reply["data"]["rowtype"]]
            assert cursor.fetchall() == [
                (array, obj, None if entries is None else dict(entries))
                for array, obj, entries in NATIVE_ROWS
            ]
            cursor.execute(NATIVE_SQL)
            native_table = cursor.fetch_arrow_all()
            with pa.ipc.open_stream(native_structured_ipc()) as ipc:
                assert native_table.schema.equals(ipc.schema)
            assert list(zip(*[column.to_pylist() for column in native_table.columns], strict=True)) == NATIVE_ROWS
        ordinary = [(False, True), (False, False), (True, False)]
        assert requests == ordinary + [("native", False)] * 2
        print("Official Python recursive describe and execute metadata reference passed", flush=True)

        subprocess.run(
            ["node", "--test", str(Path(__file__).with_name("connector-structured.mjs"))],
            check=True, timeout=30,
            env={
                **os.environ, "STRUCTURED_FIXTURE_ORIGIN": origin, "STRUCTURED_FIXTURE_SQL": SQL,
                "STRUCTURED_FIXTURE_ARROW_SQL": ARROW_SQL,
                "STRUCTURED_FIXTURE_NATIVE_SQL": NATIVE_SQL,
                "STRUCTURED_FIXTURE_NATIVE_PYTHON": json.dumps(native_metadata),
                "STRUCTURED_FIXTURE_PYTHON": json.dumps(described), "STRUCTURED_FIXTURE_ROWS": json.dumps(ROWS),
            },
        )
        assert requests == ordinary + [("native", False)] * 2 + (ordinary + [("native", False)]) * 2
        assert exchanges == Counter(login=3, submitQuery=13, logout=3), exchanges
