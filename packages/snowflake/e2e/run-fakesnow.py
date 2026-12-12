# /// script
# requires-python = ">=3.11"
# dependencies = ["fakesnow[server]==0.13.2", "snowflake-connector-python==5.3.0", "openapi-core[requests]==0.19.5"]
# ///
"""Run the built JS client and official Python connector against one local server."""

import argparse
import json
import os
import subprocess
import warnings
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

import pyarrow as pa
import snowflake.connector
from fakesnow import server as start_fakesnow

from array_bind_types import observe_typed_array_insert, verify_array_bind_types
from connector_async import run as run_connector_async
from connector_chunks import run as run_connector_chunks
from connector_contract import check_rejections, checked_server
from connector_dictionary import run as run_connector_dictionary
from connector_pending import run as run_connector_pending
from connector_status import run as run_connector_status
from connector_structured import run as run_connector_structured


UUID_VALUE = "550e8400-e29b-41d4-a716-446655440000"
NIL_UUID = "00000000-0000-0000-0000-000000000000"
# Fakesnow stores UUIDs but its response metadata cannot describe them directly.
UUID_TEXT_SELECT = "SELECT N, CAST(VALUE AS VARCHAR) AS VALUE FROM UUID_ROWS ORDER BY N"
TAG_QUERY = "SELECT 'tag probe' AS VALUE"
TAG_DEFAULT = "e2e:session-default"
QUERY_TAGS = ["e2e:O'Reilly 雪", "e2e:second"]
NO_QUERY_TAG = object()
DESCRIBE_CASES = {
    "select": {"sql": 'SELECT ?::NUMBER(20,4) AS "DUP", ?::VARCHAR AS "DUP"', "binds": ["1.5000", "description"]},
    "insert": {"sql": "INSERT INTO CONNECTOR_DESCRIBE_ROWS VALUES (?, ?)", "binds": [41, "1.1250"]},
}


def check_tag_requests(records):
    assert [operation for operation, _, _, _ in records] == [
        "login", "submitQuery", "submitQuery", "submitQuery", "logout",
    ]
    assert records[0][2] == TAG_DEFAULT
    assert [sql for _, sql, _, _ in records[1:4]] == [TAG_QUERY] * 3
    assert sorted(record[2] for record in records[1:3]) == sorted(QUERY_TAGS)
    assert records[3][2] is NO_QUERY_TAG
    assert records[1][3] and len({record[3] for record in records[1:]}) == 1


def verify_query_tags(settings, origin, records):
    address = urlsplit(origin)
    local = {
        **settings, "host": address.hostname, "port": address.port,
        "session_parameters": {**settings.get("session_parameters", {}), "QUERY_TAG": TAG_DEFAULT},
    }
    local.pop("password", None)
    with snowflake.connector.connect(
        **local,
        database="DRIVER_TEST", schema="PUBLIC", authenticator="OAUTH", token="local-test",
        enable_server_session_keep_alive_auto_detection=False,
    ) as connection, connection.cursor() as cursor:
        for tag in QUERY_TAGS:
            with warnings.catch_warnings():
                warnings.filterwarnings("ignore", message=".*_statement_params.*")
                cursor.execute(TAG_QUERY, _statement_params={"QUERY_TAG": tag})
            assert cursor.fetchall() == [("tag probe",)]
        cursor.execute(TAG_QUERY)
        assert cursor.fetchall() == [("tag probe",)]
    check_tag_requests(records)
    print("Official Python statement QUERY_TAG wire reference passed", flush=True)
    records.clear()

    subprocess.run(
        ["node", "--test", str(Path(__file__).with_name("query-tags.mjs"))],
        check=True, timeout=30, env={**os.environ, "FAKESNOW_PORT": str(address.port)},
    )
    check_tag_requests(records[:5])
    check_tag_requests(records[5:])


def prepare_uuid_rows(cursor):
    cursor.execute("CREATE TABLE UUID_ROWS (N NUMBER(38,0), VALUE UUID)")
    cursor.execute(
        "INSERT INTO UUID_ROWS VALUES (1, CAST(? AS UUID)), "
        "(2, CAST(? AS UUID)), (3, CAST(NULL AS UUID))",
        (UUID_VALUE.upper(), NIL_UUID),
    )
    cursor.execute(UUID_TEXT_SELECT)
    table = cursor.fetch_arrow_all()
    assert table.schema.field("VALUE").type == pa.string()
    assert table.column("VALUE").to_pylist() == [UUID_VALUE, NIL_UUID, None]


def verify_descriptions(settings, origin):
    address = urlsplit(origin)
    local = {**settings, "host": address.hostname, "port": address.port}
    local.pop("password", None)
    with snowflake.connector.connect(
        **local, database="DRIVER_TEST", schema="PUBLIC", paramstyle="qmark",
        authenticator="OAUTH", token="local-test", enable_server_session_keep_alive_auto_detection=False,
    ) as connection, connection.cursor() as cursor:
        expected = {
            key: {**case, "metadata": [
                {
                    "name": field.name,
                    "nullable": field.is_nullable,
                    "type": snowflake.connector.constants.FIELD_ID_TO_NAME[field.type_code].lower(),
                    "precision": field.precision,
                    "scale": field.scale,
                }
                for field in cursor.describe(case["sql"], case["binds"])
            ]}
            for key, case in DESCRIBE_CASES.items()
        }
    assert expected["select"]["metadata"] == [
        {"name": "DUP", "nullable": True, "type": "fixed", "precision": 20, "scale": 4},
        {"name": "DUP", "nullable": True, "type": "text", "precision": None, "scale": None},
    ]
    assert expected["insert"]["metadata"] == [
        {"name": "number of rows inserted", "nullable": True, "type": "fixed", "precision": 38, "scale": 0},
    ]
    print("Official Python bound describeOnly reference passed", flush=True)
    subprocess.run(
        ["node", "--test", str(Path(__file__).with_name("describe.mjs"))],
        check=True, timeout=30,
        env={**os.environ, "FAKESNOW_PORT": str(address.port), "FAKESNOW_DESCRIBE_CASES": json.dumps(expected)},
    )


ARRAY_REFERENCE_SQL = 'INSERT INTO ARRAY_BIND_REFERENCE (ID, NOTE, BYTES) VALUES (?, ?, ?)'


def verify_python_array_bind(settings, origin, submissions):
    address = urlsplit(origin)
    local = {**settings, "host": address.hostname, "port": address.port}
    local.pop("password", None)
    with snowflake.connector.connect(
        **local, database="DRIVER_TEST", schema="PUBLIC", paramstyle="qmark",
        authenticator="OAUTH", token="local-test", enable_server_session_keep_alive_auto_detection=False,
    ) as connection, connection.cursor() as cursor:
        cursor.execute("CREATE TEMPORARY TABLE ARRAY_BIND_REFERENCE (ID NUMBER(38,0), NOTE VARCHAR, BYTES BINARY)")
        expected = [(-9007199254740993, "Python array 雪", b"\x00\xff"), (2, None, None)]
        cursor.executemany(ARRAY_REFERENCE_SQL, expected)
        assert cursor.rowcount == len(expected)
        cursor.execute("SELECT ID, NOTE, BYTES FROM ARRAY_BIND_REFERENCE ORDER BY ID")
        assert cursor.fetchall() == expected
    describe, insert = submissions
    assert describe["describeOnly"] and "bindings" not in describe
    assert not insert.get("describeOnly")
    assert insert["bindings"] == {
        "1": {"type": "FIXED", "value": ["-9007199254740993", "2"]},
        "2": {"type": "TEXT", "value": ["Python array 雪", None]},
        "3": {"type": "BINARY", "value": ["00ff", None]},
    }
    print("Official Python qmark executemany persisted exact rows through one array-bound write", flush=True)


def main():
    tags_active = False
    tag_records = []
    describe_active = False
    descriptions = []
    description_responses = []
    array_reference_submissions = []
    typed_array_submissions = []

    def observe_request(operation, body, auth):
        if operation == "submitQuery":
            payload = json.loads(body)
            if payload["sqlText"] == ARRAY_REFERENCE_SQL:
                array_reference_submissions.append(payload)
            observe_typed_array_insert(payload, typed_array_submissions)
        if describe_active and operation == "submitQuery":
            assert payload.get("describeOnly") is True and payload.get("asyncExec") is False
            matches = [case for case in DESCRIBE_CASES.values() if case["sql"] == payload["sqlText"]]
            assert len(matches) == 1, "block unexpected SQL during the describeOnly test"
            values = payload["bindings"]
            assert list(values) == ["1", "2"]
            assert [values[index]["value"] for index in ("1", "2")] == [
                str(value) for value in matches[0]["binds"]
            ]
            assert [values[index]["type"] for index in ("1", "2")] == [
                "FIXED" if isinstance(value, int) else "TEXT" for value in matches[0]["binds"]
            ]
            descriptions.append(payload["sqlText"])
        if not tags_active:
            return
        sql = None
        tag = None
        payload = json.loads(body) if body else {}
        if operation == "login":
            tag = payload["data"].get("SESSION_PARAMETERS", {}).get("QUERY_TAG")
        if operation == "submitQuery":
            sql = payload["sqlText"]
            tag = payload.get("parameters", {}).get("QUERY_TAG", NO_QUERY_TAG)
        credential = sha256(auth.encode()).digest() if auth else None
        tag_records.append((operation, sql, tag, credential))

    def observe_response(operation, body):
        if describe_active and operation == "submitQuery":
            payload = json.loads(body)
            assert payload["success"] is True
            result = payload["data"]
            assert result["returned"] == result["total"] == 0
            assert result["numberOfBinds"] == 2
            if result["queryResultFormat"] == "arrow":
                assert result["rowsetBase64"] == "" and result["arrayBindSupported"] is False
            elif result["queryResultFormat"] == "json":
                assert result["rowset"] == [] and result["arrayBindSupported"] is True
            else:
                raise AssertionError("unexpected describeOnly result format")
            description_responses.append(result["statementTypeId"])

    with start_fakesnow(host="127.0.0.1") as settings, checked_server(
        f"http://127.0.0.1:{settings['port']}", passthrough=("/api/v2/statements", "/telemetry/send"),
        observe_request=observe_request, observe_response=observe_response,
    ) as (origin, exchanges):
        with snowflake.connector.connect(
            **settings,
            database="DRIVER_TEST",
            schema="PUBLIC",
            paramstyle="qmark",
            enable_server_session_keep_alive_auto_detection=False,
        ) as connection, connection.cursor() as cursor:
            cursor.execute("CREATE SCHEMA POOL_OTHER")
            cursor.execute("USE SCHEMA PUBLIC")
            cursor.execute(
                "CREATE TABLE ORDERS (ID NUMBER(38,0), NOTE VARCHAR, AMOUNT NUMBER(30,4))"
            )
            cursor.execute(
                "INSERT INTO ORDERS VALUES (?, ?, ?)",
                (9007199254740993, "from Python", Decimal("1234567890123456789.1234")),
            )
            cursor.execute(
                'CREATE TABLE "Write ""Batch" ('
                '"row id" NUMBER(38,0), "NOTE ""value" VARCHAR, '
                '"Amount" NUMBER(38,4), "Bytes" BINARY)'
            )
            prepare_uuid_rows(cursor)
            cursor.execute("CREATE TABLE ABORTED_WRITE (ID NUMBER(38,0), NOTE VARCHAR)")
            cursor.execute('CREATE TABLE "Connector Bulk" (ID NUMBER(38,0), NOTE VARCHAR, BYTES BINARY)')
            verify_python_array_bind(settings, origin, array_reference_submissions)
            verify_array_bind_types(settings, origin, typed_array_submissions)
            cursor.execute("CREATE TABLE CONNECTOR_DESCRIBE_ROWS (N INTEGER, AMOUNT NUMBER(20,4))")
            cursor.execute("SELECT COUNT(*) FROM CONNECTOR_DESCRIBE_ROWS")
            assert cursor.fetchone() == (0,)
            describe_active = True
            try:
                verify_descriptions(settings, origin)
            finally:
                describe_active = False
            assert descriptions == [case["sql"] for case in DESCRIBE_CASES.values()] * 3
            assert description_responses == [4096, 12544] * 3
            cursor.execute("SELECT COUNT(*) FROM CONNECTOR_DESCRIBE_ROWS")
            assert cursor.fetchone() == (0,)

            tags_active = True
            try:
                verify_query_tags(settings, origin, tag_records)
            finally:
                tags_active = False
                tag_records.clear()

            subprocess.run(
                ["node", "--test", "--test-concurrency=1", str(Path(__file__).with_name("emulator.mjs")),
                 str(Path(__file__).with_name("connect-timeout.mjs"))],
                check=True,
                timeout=90,
                env={**os.environ, "FAKESNOW_PORT": str(urlsplit(origin).port)},
            )
            assert exchanges.keys() >= {"login", "submitQuery", "logout"}
            assert exchanges["cancelByRequestId"] == 1
            cursor.execute("SELECT ID, NOTE FROM ABORTED_WRITE")
            assert cursor.fetchall() == [(9007199254740993, "committed before abort")]
            cursor.execute('SELECT ID, NOTE, BYTES FROM "Connector Bulk" ORDER BY ID')
            assert cursor.fetchall() == [
                (-9007199254740993, "JS: O'Reilly ?", b"\x00\xff"),
                (2, None, None),
                (3, "JS pool 雪", b"\x80\x01"),
                (4, "", b""),
                (7, "Effect direct", b"\x07"),
                (8, None, b""),
                (9, "Effect commit", b"\x09"),
                (10, "", None),
            ]

            cursor.execute("SELECT ID, NOTE, AMOUNT FROM ORDERS ORDER BY ID")
            assert cursor.fetchall() == [
                (42, "from JS", None),
                (9007199254740993, "from Python", Decimal("1234567890123456789.1234")),
            ]

            cursor.execute(
                'SELECT "row id", "NOTE ""value", "Amount", "Bytes" '
                'FROM "Write ""Batch" ORDER BY "row id"'
            )
            inserted = cursor.fetchall()
            assert inserted == [
                (
                    -9007199254740993,
                    "Effect: O'Reilly ?",
                    Decimal("123456789012345678901234567890.1234"),
                    b"\x00\xff",
                ),
                (2, None, None, None),
                (9007199254740993, "JS: 雪", None, b"\x80\x01"),
                (9223372036854775807, "", Decimal("-0.1200"), b""),
            ]
            decimal_scales = [
                row[2].as_tuple().exponent for row in inserted if row[2] is not None
            ]
            assert decimal_scales == [-4, -4]

            cursor.execute("SELECT ID, NOTE FROM CONNECTOR_WRITES ORDER BY ID")
            assert cursor.fetchall() == [
                (2, "Effect committed"),
                (4, "JS committed"),
                (9007199254740993, "Effect updated"),
            ]

            cursor.execute("SELECT ID, NOTE FROM POOL_WRITES ORDER BY ID")
            assert cursor.fetchall() == [(1, "Effect commit"), (3, "JS commit")]

            cursor.execute(UUID_TEXT_SELECT)
            assert cursor.fetchall() == [
                (1, UUID_VALUE), (2, NIL_UUID), (3, None),
                (4, UUID_VALUE), (5, NIL_UUID), (6, None),
            ]


def run_api_checks():
    suite = Path(__file__).resolve().parent
    with start_fakesnow(host="127.0.0.1") as settings:
        with TemporaryDirectory(prefix="snowflake-api-csv-") as work_dir:
            source = Path(work_dir) / "root.csv"
            source.write_text("9007199254740993,stage root\n", encoding="utf-8")
            with snowflake.connector.connect(
                **settings, database="API_CSV", schema="PUBLIC",
                enable_server_session_keep_alive_auto_detection=False,
            ) as connection, connection.cursor() as cursor:
                cursor.execute("CREATE STAGE INTAKE")
                cursor.execute("CREATE TABLE CSV_LOAD (ID NUMBER(38,0), NOTE VARCHAR)")
                cursor.execute(f"PUT 'file://{source.as_posix()}' @INTAKE AUTO_COMPRESS=FALSE")
                assert cursor.fetchone()[6] == "UPLOADED"
        subprocess.run(
            ["node", "--test", str(suite / "api-migrator.mjs"),
             str(suite / "api-pool.mjs"), str(suite / "api-results.mjs")],
            check=True, timeout=45,
            env={**os.environ, "FAKESNOW_PORT": str(settings["port"])},
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--example", action="store_true", help="Run the first-query example only")
    selection.add_argument("--adapter", action="store_true", help="Run the Promise adapter fixture only")
    selection.add_argument("--api", action="store_true", help="Run the public API workflows on Fakesnow")
    selection.add_argument(
        "--drizzle", type=Path, metavar="ARCHIVE",
        help="Run the packed Drizzle 0.45.4 fragment fixture on Fakesnow",
    )
    args = parser.parse_args()
    if args.api:
        run_api_checks()
    elif args.drizzle:
        with start_fakesnow(host="127.0.0.1") as settings:
            subprocess.run(
                ["node", str(Path(__file__).resolve().parents[1] / "scripts" / "check-packed.mjs")],
                check=True, timeout=120, env={
                    **os.environ,
                    "SNOWFLAKE_PACKED_DRIZZLE": str(args.drizzle.resolve(strict=True)),
                    "SNOWFLAKE_PACKED_FAKESNOW_PORT": str(settings["port"]),
                },
            )
    elif args.example or args.adapter:
        pattern = "external Promise adapter against Fakesnow" if args.adapter else "first query through Effect SQL and JavaScript"
        with start_fakesnow(host="127.0.0.1") as settings:
            subprocess.run(
                ["node", "--test", f"--test-name-pattern={pattern}",
                 str(Path(__file__).with_name("emulator.mjs"))],
                check=True, timeout=30, env={**os.environ, "FAKESNOW_PORT": str(settings["port"])},
            )
    else:
        check_rejections()
        main()
        run_api_checks()
        run_connector_chunks(check_server=checked_server)
        run_connector_dictionary()
        run_connector_pending()
        run_connector_structured()
        run_connector_status()
        run_connector_async(start_fakesnow)
