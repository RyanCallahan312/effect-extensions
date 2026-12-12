"""Compare connector results with Python and exercise pending queries on loopback."""

import base64
import gzip
import json
import os
import struct
import subprocess
from collections import Counter
from contextlib import closing
from datetime import timedelta
from decimal import Decimal, localcontext
from pathlib import Path
from threading import Event
from urllib.parse import parse_qs, urlparse

import pyarrow as pa
import snowflake.connector

from connector_chunks import Handler, numeric, serve
from connector_contract import checked_server
from connector_reference import run_references


REFERENCE_ID = "01234567-89ab-4cde-8123-0123456789ab"
REFERENCE_CANCEL_ID = "01234567-89ab-4cde-8123-0123456789ac"
NUMBERS = [
    (-1, 1123456789, (-1, 999999999), (1, 123456789), (-1, 999999999, 1770)),
    (0, 86399999999999, (1672531200, 987654321), (-2, 5), (0, 12, 1020)),
    (None, None, None, None, None),
]
TYPES = ["DATE", "TIME", "TIMESTAMP_NTZ", "TIMESTAMP_LTZ", "TIMESTAMP_TZ"]
NAMES = ["D", "T", "NTZ", "LTZ", "TZ"]
JSON_ROWS = [
    ["9007199254740993", "inline", "1", "FALSE"],
    ["-9007199254740997", "雪, [brackets] and \"quotes\"", "0", "TRUE"],
    [None, None, None, None],
    ["0", "last\nline", "1", "FALSE"],
]
JSON_CHUNKS = [
    ",".join(json.dumps(row, ensure_ascii=False) for row in chunk).encode()
    for chunk in (JSON_ROWS[1:3], JSON_ROWS[3:])
]
JSON_WIRE = [gzip.compress(JSON_CHUNKS[0], mtime=0), JSON_CHUNKS[1]]
JSON_ROWTYPE = [
    {"name": "N", "type": "fixed", "precision": 38, "scale": 0, "nullable": True},
    {"name": "LABEL", "type": "text", "nullable": True},
    {"name": "NUMERIC_FLAG", "type": "boolean", "nullable": True},
    {"name": "TEXT_FLAG", "type": "boolean", "nullable": True},
]
PARTS = [pa.field("epoch", pa.int64(), nullable=False), pa.field("fraction", pa.int32(), nullable=False)]
TZ_PARTS = [*PARTS, pa.field("timezone", pa.int32(), nullable=False)]
PHYSICAL = [pa.date32(), pa.int64(), pa.struct(PARTS), pa.struct(PARTS), pa.struct(TZ_PARTS)]
ROWTYPE = [
    {"name": name, "nullable": True, "type": type_.lower(), "scale": 0 if type_ == "DATE" else 9}
    for name, type_ in zip(NAMES, TYPES, strict=True)
]
SCHEMA = pa.schema([
    pa.field(c["name"], physical, metadata={
        "logicalType": logical, "scale": str(c["scale"]), "precision": "38", "charLength": "0"
    })
    for c, physical, logical in zip(ROWTYPE, PHYSICAL, TYPES, strict=True)
])

DECFLOAT_CASES = [
    (127, 0, "127"),
    (128, 0, "128"),
    (-128, 0, "-128"),
    (-129, 0, "-129"),
    (-12300, -4, "-1.2300"),
    (332, 3, "332000"),
    (-(10 ** 38 - 1), -40, "-99999999999999999999999999999999999999e-40"),
    (10 ** 38 - 1, 7000, "99999999999999999999999999999999999999e7000"),
    (1, -16383, "1e-16383"),
    (-1, 16384, "-1e16384"),
    (0, -3, "0"),
    None,
]


def signed_bytes(value):
    width = 1
    while not -(1 << (8 * width - 1)) <= value < (1 << (8 * width - 1)):
        width += 1
    return value.to_bytes(width, "big", signed=True)


def decfloat_reference_result():
    field = pa.field("DYNAMIC", pa.struct([
        pa.field("exponent", pa.int16(), nullable=False),
        pa.field("significand", pa.binary(), nullable=False),
    ]), metadata={"logicalType": "DECFLOAT", "precision": "38", "scale": "0", "charLength": "0"})
    physical = [
        None if case is None else {"significand": signed_bytes(case[0]), "exponent": case[1]}
        for case in DECFLOAT_CASES
    ]
    assert [entry["significand"].hex() for entry in physical[:4]] == ["7f", "0080", "80", "ff7f"]
    table = pa.Table.from_arrays([pa.array(physical, type=field.type)], schema=pa.schema([field]))
    arrow = encode_arrow(table)
    assert pa.ipc.open_stream(arrow).read_all().column(0).to_pylist() == physical
    with localcontext() as context:
        context.prec = 50
        expected = [None if case is None else Decimal(case[2]) for case in DECFLOAT_CASES]
        reconstructed = [
            None if entry is None else Decimal(
                int.from_bytes(entry["significand"], "big", signed=True)
            ).scaleb(entry["exponent"])
            for entry in physical
        ]
        assert reconstructed == expected
    return {
        "queryId": "decfloat-reference",
        "queryResultFormat": "arrow",
        "statementTypeId": 4096,
        "rowsetBase64": base64.b64encode(arrow).decode("ascii"),
        "rowtype": [{"name": "DYNAMIC", "type": "decfloat", "nullable": True, "precision": 38, "scale": 0}],
        "returned": table.num_rows,
        "total": table.num_rows,
    }, expected


def scientific_text(number):
    if number is None:
        return None
    if not number:
        return "0"
    sign, digits, exponent = number.as_tuple()
    coefficient = "".join(map(str, digits))
    mantissa = coefficient[0] + ("." + coefficient[1:] if len(coefficient) > 1 else "")
    exponent += len(coefficient) - 1
    return ("-" if sign else "") + mantissa + (f"e{exponent}" if exponent else "")


def build_arrow():
    columns = []
    for field, values in zip(SCHEMA, zip(*NUMBERS, strict=True), strict=True):
        if pa.types.is_struct(field.type):
            values = [
                None if value is None else dict(zip(
                    (child.name for child in field.type), value, strict=True
                )) for value in values
            ]
        columns.append(pa.array(values, type=field.type))
    table = pa.Table.from_arrays(columns, schema=SCHEMA)
    decoded = [
        pa.ipc.open_stream(encode_arrow(table.slice(i, 1))).read_all()
        for i in range(table.num_rows)
    ]
    for arrow, expected in zip(decoded, NUMBERS, strict=True):
        actual = [arrow.column(0).cast(pa.int32())[0].as_py(), arrow.column(1)[0].as_py()]
        for column in range(2, len(NAMES)):
            struct = arrow.column(column)[0].as_py()
            actual.append(None if struct is None else tuple(struct.values()))
        assert tuple(actual) == expected
    return encode_arrow(table)


def encode_arrow(table):
    buffer = pa.BufferOutputStream()
    with pa.ipc.new_stream(buffer, table.schema) as writer:
        writer.write_table(table, max_chunksize=1)
    return buffer.getvalue().to_pybytes()


def fixed_reference_result():
    # The server can store scaled FIXED values in signed integer buffers.
    # Specify the expected logical values independently of their IPC encoding.
    columns = [
        ("S8", pa.int8(), 3, 2, ["-1.28", "1.27", "0.00", None]),
        ("S16", pa.int16(), 5, 3, ["32.767", "-32.768", "0.001", None]),
        ("S32", pa.int32(), 10, 4, ["-214748.3648", "214748.3647", "-0.0001", None]),
        ("S64", pa.int64(), 19, 5, ["92233720368547.75807", "-92233720368547.75808", "-0.12000", None]),
        ("D128", pa.decimal128(38, 8), 38, 8, [
            "999999999999999999999999999999.99999999",
            "-999999999999999999999999999999.99999999", "0.00000000", None,
        ]),
    ]
    octets = [b"", b"\xff\x00", bytes(range(256)) * 4, None]
    fields = [numeric(name, physical, precision, scale) for name, physical, precision, scale, _ in columns]
    fields.append(pa.field("OCTETS", pa.binary(), metadata={"logicalType": "BINARY"}))
    arrays = []
    logical_columns = []
    with localcontext() as ctx:
        ctx.prec = 38
        for _, physical, _, scale, values in columns:
            decimals = [None if x is None else Decimal(x) for x in values]
            logical_columns.append(decimals)
            wire = decimals if pa.types.is_decimal(physical) else [
                None if x is None else int(x.scaleb(scale)) for x in decimals
            ]
            arrays.append(pa.array(wire, type=physical))
    arrays.append(pa.array(octets, type=pa.binary()))
    logical_columns.append(octets)
    table = pa.Table.from_arrays(arrays, schema=pa.schema(fields))
    rowtype = [
        {"name": name, "type": "fixed", "scale": scale, "precision": precision, "nullable": True}
        for name, _, precision, scale, _ in columns
    ]
    rowtype.append({"name": "OCTETS", "type": "binary", "nullable": True})
    result = {
        "queryId": "fixed-reference", "queryResultFormat": "arrow", "statementTypeId": 4096,
        "rowsetBase64": base64.b64encode(encode_arrow(table)).decode("ascii"), "rowtype": rowtype,
        "returned": table.num_rows, "total": table.num_rows,
    }
    return result, list(zip(*logical_columns, strict=True))


def vector_reference_result():
    columns = [
        ("INT2", pa.int32(), 2, [[-2147483648, 2147483647], None, [-1, 0], None]),
        ("INT3", pa.int32(), 3, [None, [12, -34, 56], [0, -1, 2], None]),
        ("FLOAT4", pa.float32(), 4, [[0.1, -0.2, 1.5, -3.25], None, [1.25, 0, -8, 2], None]),
    ]
    schema = pa.schema([
        pa.field(name, pa.list_(value_type, width), metadata={"logicalType": "VECTOR"})
        for name, value_type, width, _ in columns
    ])
    table = pa.Table.from_arrays([values for _, _, _, values in columns], schema=schema)
    expected = list(zip(*[column.to_pylist() for column in table.columns], strict=True))
    result = {
        "queryId": "vector-reference", "queryResultFormat": "arrow", "statementTypeId": 4096,
        "rowtype": [
            {
                "name": name, "nullable": True, "type": "vector", "vectorDimension": width,
                "fields": [{
                    "name": "item", "nullable": False,
                    "type": "fixed" if value_type == pa.int32() else "real", "scale": 0,
                }],
            }
            for name, value_type, width, _ in columns
        ],
        "rowsetBase64": base64.b64encode(encode_arrow(table)).decode("ascii"),
        "returned": len(expected), "total": len(expected),
    }
    return result, expected


UUID_ROWS = [
    ("550e8400-e29b-41d4-a716-446655440000",),
    ("00000000-0000-0000-0000-000000000000",),
    (None,),
]


def uuid_reference_result():
    # Snowflake's ADBC driver identifies UUID TEXT by rowtype length 0
    # and Arrow's UTF8 field byteLength 16 (which may also be omitted).
    field = pa.field("VALUE", pa.string(), metadata={"logicalType": "TEXT", "byteLength": "16"})
    table = pa.Table.from_arrays([[row[0] for row in UUID_ROWS]], schema=pa.schema([field]))
    return {
        "queryId": "uuid-reference", "queryResultFormat": "arrow", "statementTypeId": 4096,
        "rowtype": [{"name": "VALUE", "type": "text", "length": 0, "nullable": True}],
        "rowsetBase64": base64.b64encode(encode_arrow(table)).decode("ascii"),
        "returned": len(UUID_ROWS), "total": len(UUID_ROWS),
    }


def geo_reference_results():
    # The Rust driver's prepared fixture pairs TEXT rowtype with Utf8 and
    # logicalType=TEXT. Its rowtype tests specify BINARY for WKB/EWKB and
    # OBJECT for GeoJSON. The combined OBJECT/Arrow TEXT case is synthetic.
    point = '{"type":"Point","coordinates":[1,2]}'
    cases = {
        "GEO_TEXT_REFERENCE": ("text", pa.string(), ["POINT(1 2)", "SRID=3857;POINT(3 4)"]),
        "GEO_BINARY_REFERENCE": ("binary", pa.binary(), [
            struct.pack("<BIdd", 1, 1, 1, 2),
            struct.pack("<BIIdd", 1, 0x20000001, 3857, 3, 4),
        ]),
        "GEO_OBJECT_TEXT_COMPATIBILITY": ("object", pa.string(), [point, point]),
    }
    results = {}
    for query, (underlying, physical, values) in cases.items():
        names = ["GEOG", "GEOM"]
        logical = "BINARY" if underlying == "binary" else "TEXT"
        schema = pa.schema([
            pa.field(name, physical, metadata={"logicalType": logical})
            for name in names
        ])
        table = pa.Table.from_arrays([[value, None] for value in values], schema=schema)
        results[query] = ({
            "queryId": query.lower(), "queryResultFormat": "arrow", "statementTypeId": 4096,
            "rowtype": [
                {"name": name, "type": underlying, "extTypeName": domain, "length": None,
                 "precision": None, "scale": None, "nullable": True}
                for name, domain in zip(names, ["GEOGRAPHY", "GEOMETRY"], strict=True)
            ],
            "rowsetBase64": base64.b64encode(encode_arrow(table)).decode("ascii"),
            "returned": 2, "total": 2,
        }, tuple(values))
    return results


INTERVAL_NAMES = ["MONTHS", "NANOS", "WIDE_NANOS"]
FIXTURE_PAT = "loopback-pat"
PAT_ACCOUNTS = {"pat-python": "fixture", "pat-js": "pending-fixture", "pat-effect": "pending-fixture"}
INTERVAL_ROWS = [
    (20, 9_007_199_254_740_993, 10_000_000_000_000_000_123_456),
    (-529, -1, -10_000_000_000_000_000_123_456),
    (0, 1_234_567_891, 42),
    (None, None, None),
]


def interval_reference_result():
    logical = ["INTERVAL_YEAR_MONTH", "INTERVAL_DAY_TIME", "INTERVAL_DAY_TIME"]
    physical = [pa.int64(), pa.int64(), pa.decimal128(23, 0)]
    schema = pa.schema([
        pa.field(name, arrow, metadata={
            "logicalType": kind, "scale": "0", "precision": "9",
        })
        for name, arrow, kind in zip(INTERVAL_NAMES, physical, logical, strict=True)
    ])
    table = pa.Table.from_arrays(list(zip(*INTERVAL_ROWS, strict=True)), schema=schema)
    raw = encode_arrow(table)
    assert pa.ipc.open_stream(raw).read_all().equals(table)
    return {
        "queryId": "interval-reference", "queryResultFormat": "arrow", "statementTypeId": 4096,
        "rowtype": [
            {"name": name, "type": kind.lower(), "scale": 0, "precision": 9, "nullable": True}
            for name, kind in zip(INTERVAL_NAMES, logical, strict=True)
        ],
        "rowsetBase64": base64.b64encode(raw).decode("ascii"),
        "returned": len(INTERVAL_ROWS), "total": len(INTERVAL_ROWS),
    }


def verify_python_reference(origin, expected_fixed, expected_decfloat, expected_vector, geo_results):
    address = urlparse(origin)
    with closing(snowflake.connector.connect(
        account="fixture", user="fixture", password="local-test",
        protocol=address.scheme, host=address.hostname, port=address.port,
        login_timeout=5, network_timeout=5, socket_timeout=5,
        enable_server_session_keep_alive_auto_detection=False,
    )) as connection, connection.cursor() as cursor:
        cursor.execute("SELECT PYTHON_REFERENCE")
        table = cursor.fetch_arrow_all()
        assert table.column_names == NAMES
        # Python's public Arrow result normalizes TIME to microseconds and
        # presents timestamp values as instants. The raw IPC check retains offsets.
        assert table.schema.field("T").type == pa.time64("us")
        observed = [table.column(0).cast(pa.int32()).to_pylist()]
        for index in range(1, len(NAMES)):
            observed.append(table.column(index).cast(pa.int64()).to_pylist())
        assert observed == [
            [-1, 0, None],
            [1123456, 86399999999, None],
            [-1, 1672531200987654321, None],
            [1123456789, -1999999995, None],
            [-1, 12, None],
        ], (table.schema, observed)
        with localcontext() as ctx:
            ctx.prec = 38
            cursor.execute("SELECT FIXED_REFERENCE")
            rows = cursor.fetchall()
        assert rows == expected_fixed
        with localcontext() as ctx:
            ctx.prec = 50
            cursor.execute("SELECT DECFLOAT_REFERENCE")
            decfloat = [row[0] for row in cursor.fetchall()]
        assert decfloat == expected_decfloat, decfloat
        cursor.execute("SELECT VECTOR_REFERENCE")
        vectors = cursor.fetchall()
        assert vectors == expected_vector, vectors
        cursor.execute("SELECT VECTOR_REFERENCE")
        vector_table = cursor.fetch_arrow_all()
        assert vector_table.column_names == ["INT2", "INT3", "FLOAT4"]
        assert [field.type for field in vector_table.schema] == [
            pa.list_(pa.int32(), 2), pa.list_(pa.int32(), 3), pa.list_(pa.float32(), 4),
        ]
        assert list(zip(*[column.to_pylist() for column in vector_table.columns], strict=True)) == vectors
        cursor.execute("SELECT REMOTE_JSON_REFERENCE")
        json_rows = cursor.fetchall()
        assert json_rows == [
            (9007199254740993, "inline", True, False),
            (-9007199254740997, '雪, [brackets] and "quotes"', False, True),
            (None, None, None, None),
            (0, "last\nline", True, False),
        ], json_rows
        cursor.execute("SELECT UUID_REFERENCE")
        uuid_rows = cursor.fetchall()
        assert uuid_rows == UUID_ROWS, uuid_rows
        assert cursor.description[0].type_code == 2
        cursor.execute("SELECT UUID_REFERENCE")
        uuid_table = cursor.fetch_arrow_all()
        assert uuid_table.schema.field("VALUE").type == pa.string()
        assert uuid_table.column("VALUE").to_pylist() == [row[0] for row in UUID_ROWS]
        for query, (_, expected) in geo_results.items():
            cursor.execute(f"SELECT {query}")
            seen = cursor.fetchall()
            assert seen == [expected, (None, None)], (query, seen)
            if query == "GEO_BINARY_REFERENCE":
                assert all(isinstance(cell, (bytes, bytearray)) for cell in seen[0]), seen
        cursor.execute("SELECT INTERVAL_REFERENCE")
        interval_rows = cursor.fetchall()
        assert interval_rows == [
            (
                months,
                None if nanos is None else timedelta(microseconds=nanos // 1000),
                None if wide is None else timedelta(microseconds=wide // 1000),
            )
            for months, (_, nanos, wide) in zip(["+1-08", "-44-01", "+0-00", None], INTERVAL_ROWS, strict=True)
        ], interval_rows
        cursor.execute("SELECT INTERVAL_JSON")
        assert cursor.fetchall() == interval_rows
        return (
            [[None if x is None else format(x, "f") for x in row[:-1]]
             + [None if row[-1] is None else row[-1].hex()] for row in rows],
            [scientific_text(value) for value in decfloat],
            vectors,
        )


def run():
    arrow = build_arrow()
    fixed_result, expected_fixed = fixed_reference_result()
    decfloat_result, expected_decfloat = decfloat_reference_result()
    vector_result, expected_vector = vector_reference_result()
    interval_result = interval_reference_result()
    geo_results = geo_reference_results()
    uuid_result = uuid_reference_result()
    encoded = base64.b64encode(arrow).decode("ascii")
    pending = {}
    aborts = []
    object_gets = []
    json_gets = []
    json_logins = []
    pat_events = []
    expired_requests = {}
    renewals = 0
    ambiguous_submissions = []
    reference_in_flight = Event()
    reference_cancel = Event()
    reference_request_id = None
    cancelled = {"abort-js": Event(), "abort-effect": Event()}
    polling = {query_id: Event() for query_id in cancelled}
    early_queries = {"SELECT CANCEL_EARLY_JS": Event(), "SELECT CANCEL_EARLY_EFFECT": Event()}
    early_submissions = {}
    late_submissions = {}
    early_cancels = []
    cancelled_requests = set()

    class Storage(Handler):
        def do_GET(self):
            if self.path.startswith("/json/"):
                path = urlparse(self.path)
                parts = path.path.split("/")
                if len(parts) != 4 or parts[3] not in ("0", "1") or path.query != "signature=test" or any(
                    self.headers.get(header) for header in ("Authorization", "Cookie")
                ):
                    self.send_error(400)
                    return
                sample, index = parts[2], int(parts[3])
                json_gets.append((sample, index))
                self.send_body(JSON_WIRE[index], "application/json; charset=utf-8", "gzip" if index == 0 else None)
                return
            if self.path != "/temporal?signature=test" or any(
                self.headers.get(header) for header in ("Cookie", "Authorization")
            ):
                self.send_error(400)
                return
            object_gets.append(self.path)
            self.send_body(arrow, "application/octet-stream")

    class Snowflake(Handler):
        def send_cancelled(self, query_id=None, *, caller_interrupted=False):
            # Only the request released by a matching, authenticated abort
            # may have a disconnected downstream caller. Include the URL's
            # original request UUID for pre-acknowledgement cancellations.
            if caller_interrupted:
                cancelled_requests.add((self.command, self.path))
            data = {"sqlState": "57014"}
            if query_id is not None:
                data["queryId"] = query_id
            self.send_body(json.dumps({"success": False, "code": "000604", "message": "Cancelled",
                                       "data": data}).encode(), "application/json")

        def await_reference_cancel(self):
            reference_in_flight.set()
            if not reference_cancel.wait(5):
                self.send_error(408)
                return
            self.send_cancelled(REFERENCE_CANCEL_ID)

        def expire_session(self):
            self.send_body(json.dumps({
                "success": False, "code": "390112", "message": "Session token expired", "data": {}
            }).encode(), "application/json")

        def authorized(self):
            if self.headers.get("Authorization") in (
                'Snowflake Token="fixture-session-token"', 'Snowflake Token="fixture-renewed-token"'
            ):
                return True
            self.send_error(401)
            return False

        def do_POST(self):
            nonlocal renewals, reference_request_id
            url = urlparse(self.path)
            size = int(self.headers.get("Content-Length", 0))
            raw = self.rfile.read(size) if size else b""
            if self.headers.get("Content-Encoding") == "gzip":
                raw = gzip.decompress(raw)
            body = json.loads(raw) if raw else {}
            auth = self.headers.get("Authorization")
            if url.path == "/session/v1/login-request":
                data = body.get("data", {})
                username = data.get("LOGIN_NAME")
                if username in PAT_ACCOUNTS:
                    expected_auth = 'Snowflake Token="None"' if username == "pat-python" else None
                    if (
                        data.get("ACCOUNT_NAME") != PAT_ACCOUNTS[username]
                        or data.get("AUTHENTICATOR") != "PROGRAMMATIC_ACCESS_TOKEN"
                        or data.get("TOKEN") != FIXTURE_PAT
                        or "PASSWORD" in data
                        or auth != expected_auth
                        or self.headers.get("X-Snowflake-Authorization-Token-Type") is not None
                    ):
                        self.send_error(400)
                        return
                    pat_events.append((username, "login"))
                    self.send_json({
                        "token": f"session-{username}", "masterToken": f"master-{username}",
                        "masterValidityInSeconds": 14400, "validityInSeconds": 3600,
                        "sessionId": 2, "serverVersion": "9.0.0",
                    })
                    return
                if data.get("SESSION_PARAMETERS", {}).get(
                    "PYTHON_CONNECTOR_QUERY_RESULT_FORMAT"
                ) == "JSON":
                    json_logins.append(True)
                self.send_json({
                    "token": "fixture-session-token",
                    "masterToken": "fixture-master-token",
                    "masterValidityInSeconds": 14400,
                    "validityInSeconds": 3600,
                    "sessionId": 1,
                    "serverVersion": "9.0.0",
                    "parameters": [{"name": "TIMEZONE", "value": "Etc/UTC"}],
                })
                return
            for username in PAT_ACCOUNTS:
                if auth != f'Snowflake Token="session-{username}"':
                    continue
                if self.headers.get("X-Snowflake-Authorization-Token-Type") is not None:
                    self.send_error(400)
                elif url.path == "/queries/v1/query-request" and body.get("sqlText") == "SELECT PAT_REFERENCE":
                    pat_events.append((username, "query"))
                    self.send_json({
                        "queryId": "pat-reference", "queryResultFormat": "json", "statementTypeId": 4096,
                        "rowtype": [{"name": "RESULT", "type": "text", "nullable": False}],
                        "rowset": [["ok"]], "returned": 1, "total": 1,
                    })
                elif url.path == "/session" and parse_qs(url.query).get("delete") == ["true"]:
                    pat_events.append((username, "logout"))
                    self.send_json({})
                elif username == "pat-python" and url.path == "/telemetry/send":
                    self.send_json({})
                else:
                    self.send_error(400)
                return
            if url.path == "/session/token-request":
                if (
                    self.headers.get("Authorization") != 'Snowflake Token="fixture-master-token"'
                    or body.get("oldSessionToken") != "fixture-session-token"
                    or body.get("requestType", body.get("REQUEST_TYPE")) != "RENEW"
                ):
                    self.send_error(400)
                    return
                renewals += 1
                self.send_json({
                    "sessionToken": "fixture-renewed-token",
                    "masterToken": "fixture-new-master",
                    "masterValidityInSeconds": 14400,
                    "validityInSeconds": 3600,
                    "sessionId": 1,
                })
                return
            if not self.authorized():
                return
            if url.path == "/queries/v1/abort-request":
                for query, (request_id, session_auth, accepted) in early_submissions.items():
                    if body == {"requestId": request_id}:
                        if auth != session_auth or query in early_cancels:
                            self.send_error(400)
                            return
                        early_cancels.append(query)
                        self.send_json({})
                        accepted.set()
                        return
            if url.path in ("/queries/v1/abort-request", f"/queries/{REFERENCE_CANCEL_ID}/abort-request"):
                if reference_request_id is None or auth != 'Snowflake Token="fixture-renewed-token"':
                    self.send_error(400)
                    return
                if url.path == "/queries/v1/abort-request" and body.get("requestId") != reference_request_id:
                    self.send_error(400)
                    return
                reference_request_id = None
                reference_cancel.set()
                self.send_json({})
                return
            if url.path == "/session" and parse_qs(url.query).get("delete") == ["true"]:
                self.send_json({})
                return
            abort_id = url.path.removeprefix("/queries/").removesuffix("/abort-request")
            if abort_id in cancelled and url.path == f"/queries/{abort_id}/abort-request":
                if raw or late_submissions.get(abort_id) != auth or not polling[abort_id].is_set() or abort_id in aborts:
                    self.send_error(400)
                    return
                aborts.append(abort_id)
                self.send_json({})
                cancelled[abort_id].set()
                return
            query = body.get("sqlText", "")
            if url.path == "/queries/v1/query-request" and query in early_queries:
                if query in early_submissions:
                    self.send_error(409, "duplicate submission")
                    return
                request_id, = parse_qs(url.query)["requestId"]
                accepted = Event()
                # The statement reached the backend and may have started. Withhold
                # acknowledgement until an abort carrying its original UUID arrives.
                early_submissions[query] = (request_id, auth, accepted)
                early_queries[query].set()
                if not accepted.wait(5):
                    self.send_error(408)
                    return
                self.send_cancelled(caller_interrupted=True)
                return
            if url.path == "/queries/v1/query-request" and query in (
                "SELECT DRIVER_CANCEL", "SELECT DRIVER_CANCEL_EARLY",
            ):
                if reference_request_id is not None:
                    self.send_error(409, "duplicate submission")
                    return
                reference_request_id = parse_qs(url.query)["requestId"][0]
                reference_cancel.clear()
                if query != "SELECT DRIVER_CANCEL":
                    self.await_reference_cancel()
                    return
                self.send_body(json.dumps({"success": True, "code": "333333", "data": {
                    "queryId": REFERENCE_CANCEL_ID, "getResultUrl": f"/queries/{REFERENCE_CANCEL_ID}/result",
                }}).encode(), "application/json")
                return
            if url.path == "/queries/v1/query-request" and query == "SELECT AMBIGUOUS":
                ambiguous_submissions.append(True)
                self.send_body(json.dumps({"success": False, "code": "390112",
                                           "data": {"queryId": "already-accepted"}}).encode(), "application/json")
                return
            if url.path == "/queries/v1/query-request" and query == "SELECT DRIVER_REFERENCE":
                self.send_body(json.dumps({"success": True, "code": "333334", "data": {
                    "queryId": REFERENCE_ID, "getResultUrl": f"/queries/{REFERENCE_ID}/result",
                }}).encode(), "application/json")
                return
            if url.path == "/queries/v1/query-request" and query in (
                "SELECT REMOTE_JSON_REFERENCE", "SELECT REMOTE_JSON", "SELECT REMOTE_JSON_SHORT",
            ):
                sample = query.split()[-1].lower()
                storage_origin = storage if sample.endswith("reference") else "https://temporal-storage.example.test"
                self.send_json({
                    "queryId": sample, "queryResultFormat": "json", "statementTypeId": 4096,
                    "rowtype": JSON_ROWTYPE, "rowset": JSON_ROWS[:1], "returned": 1,
                    "total": len(JSON_ROWS) + (1 if sample.endswith("short") else 0),
                    "chunks": [{
                        "url": f"{storage_origin}/json/{sample}/{index}?signature=test",
                        "rowCount": count, "compressedSize": len(wire), "uncompressedSize": len(chunk),
                    } for index, (count, chunk, wire) in enumerate(zip(
                        [2, 2 if sample.endswith("short") else 1], JSON_CHUNKS, JSON_WIRE, strict=True,
                    ))],
                })
                return
            if url.path == "/queries/v1/query-request" and query == "SELECT FIXED_REFERENCE":
                self.send_json(fixed_result)
                return
            if url.path == "/queries/v1/query-request" and query == "SELECT DECFLOAT_REFERENCE":
                self.send_json(decfloat_result)
                return
            if url.path == "/queries/v1/query-request" and query == "SELECT VECTOR_REFERENCE":
                self.send_json(vector_result)
                return
            if url.path == "/queries/v1/query-request" and query == "SELECT UUID_REFERENCE":
                self.send_json(uuid_result)
                return
            if url.path == "/queries/v1/query-request" and query.removeprefix("SELECT ") in geo_results:
                self.send_json(geo_results[query.removeprefix("SELECT ")][0])
                return
            if url.path == "/queries/v1/query-request" and query == "SELECT INTERVAL_REFERENCE":
                self.send_json(interval_result)
                return
            if url.path == "/queries/v1/query-request" and query == "SELECT INTERVAL_JSON":
                self.send_json({
                    "queryId": "interval-json", "queryResultFormat": "json", "statementTypeId": 4096,
                    "rowtype": interval_result["rowtype"],
                    "rowset": [[None if value is None else str(value) for value in row] for row in INTERVAL_ROWS],
                    "returned": len(INTERVAL_ROWS), "total": len(INTERVAL_ROWS),
                })
                return
            if url.path == "/queries/v1/query-request" and query in (
                "SELECT PYTHON_REFERENCE", "SELECT DELAYED_INLINE"
            ):
                identity = (parse_qs(url.query)["requestId"][0], body["sequenceId"])
                if query == "SELECT DELAYED_INLINE":
                    identity += (body,)
                if query not in expired_requests:
                    expired_requests[query] = identity
                    self.expire_session()
                    return
                if (
                    identity != expired_requests[query]
                    or self.headers.get("Authorization") != 'Snowflake Token="fixture-renewed-token"'
                ):
                    self.send_error(400)
                    return
            if url.path == "/telemetry/send":
                self.send_json({})
                return
            if url.path == "/queries/v1/query-request" and query == "SELECT PYTHON_REFERENCE":
                self.send_json({
                    "queryId": "reference",
                    "queryResultFormat": "arrow",
                    "returned": len(NUMBERS),
                    "rowsetBase64": encoded,
                    "rowtype": ROWTYPE,
                    "statementTypeId": 4096,
                    "total": len(NUMBERS),
                })
                return
            expected = {
                "SELECT DELAYED_INLINE": "inline",
                "SELECT DELAYED_EXTERNAL": "external",
                "SELECT CANCEL_JS": "abort-js",
                "SELECT CANCEL_EFFECT": "abort-effect",
            }
            if url.path != "/queries/v1/query-request" or query not in expected:
                self.send_error(400)
                return
            query_id = expected[query]
            if query_id in pending:
                self.send_error(409, "duplicate submission")
                return
            pending[query_id] = 0
            if query_id in cancelled:
                late_submissions[query_id] = auth
            data = {"queryId": query_id}
            if query_id != "external":
                data["getResultUrl"] = f"/queries/{query_id}/result"
            envelope = {"success": True, "code": "333333", "data": data}
            self.send_body(json.dumps(envelope).encode(), "application/json")

        def do_GET(self):
            url = urlparse(self.path)
            if url.path == "/__reference_in_flight":
                if not reference_in_flight.wait(5):
                    self.send_error(408)
                    return
                reference_in_flight.clear()
                self.send_json({})
                return
            if url.path == "/__polling":
                query_id = parse_qs(url.query).get("query", [""])[0]
                self.send_json({"polling": polling[query_id].is_set()})
                return
            if url.path == "/__submission":
                query = parse_qs(url.query).get("query", [""])[0]
                self.send_json({"polling": early_queries[query].is_set()})
                return
            if not self.authorized():
                return
            if url.path == f"/queries/{REFERENCE_CANCEL_ID}/result":
                self.await_reference_cancel()
                return
            if url.path == f"/queries/{REFERENCE_ID}/result":
                if self.headers.get("Authorization") != 'Snowflake Token="fixture-renewed-token"':
                    self.expire_session()
                    return
                self.send_json({
                    "queryId": REFERENCE_ID, "queryResultFormat": "json", "statementTypeId": 4096,
                    "rowtype": [{"name": "RESULT", "type": "text", "nullable": False}],
                    "rowset": [["ok"]], "returned": 1, "total": 1,
                })
                return
            query_id = url.path.removeprefix("/queries/").removesuffix("/result")
            if query_id not in pending or url.path != f"/queries/{query_id}/result":
                self.send_error(400)
                return
            pending[query_id] += 1
            if query_id == "external" and pending[query_id] == 1:
                self.expire_session()
                return
            if query_id in ("inline", "external") and self.headers.get("Authorization") != 'Snowflake Token="fixture-renewed-token"':
                self.send_error(401)
                return
            if query_id in cancelled:
                polling[query_id].set()
                if not cancelled[query_id].wait(5):
                    self.send_error(408)
                    return
                self.send_cancelled(query_id, caller_interrupted=True)
                return
            if pending[query_id] == (2 if query_id == "external" else 1):
                body = json.dumps({"success": True, "data": {"queryId": query_id}}).encode()
                self.send_response(202)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            result = {
                "queryId": query_id,
                "queryResultFormat": "arrow",
                "returned": len(NUMBERS) if query_id == "inline" else 0,
                "rowtype": ROWTYPE,
                "statementTypeId": 4096,
                "total": len(NUMBERS),
            }
            if query_id == "inline":
                result["rowsetBase64"] = encoded
            else:
                result["chunks"] = [{
                    "url": "https://temporal-storage.example.test/temporal?signature=test",
                    "rowCount": len(NUMBERS),
                    "compressedSize": len(arrow),
                    "uncompressedSize": len(arrow),
                }]
            self.send_json(result)

    with serve(Storage) as storage, serve(Snowflake) as backend, checked_server(
        backend, passthrough=("/__polling", "/__submission", "/__reference_in_flight", "/telemetry/send"),
        cancelled_requests=cancelled_requests,
    ) as (snowflake_origin, exchanges):
        address = urlparse(snowflake_origin)
        with closing(snowflake.connector.connect(
            account="fixture", user="pat-python", authenticator="PROGRAMMATIC_ACCESS_TOKEN",
            token=FIXTURE_PAT, protocol=address.scheme, host=address.hostname, port=address.port,
            login_timeout=5, network_timeout=5, socket_timeout=5,
            enable_server_session_keep_alive_auto_detection=False,
        )) as connection, connection.cursor() as cursor:
            cursor.execute("SELECT PAT_REFERENCE")
            assert cursor.fetchall() == [("ok",)]
        fixed_rows, decfloat_rows, vector_rows = verify_python_reference(
            backend, expected_fixed, expected_decfloat, expected_vector, geo_results
        )
        subprocess.run(
            ["node", "--test", str(Path(__file__).with_name("connector-pending.mjs"))],
            check=True,
            timeout=25,
            env={
                **os.environ, "PENDING_SNOWFLAKE_ORIGIN": snowflake_origin, "PENDING_STORAGE_ORIGIN": storage,
                "FIXED_REFERENCE_ROWS": json.dumps(fixed_rows),
                "DECFLOAT_REFERENCE_ROWS": json.dumps(decfloat_rows),
                "VECTOR_REFERENCE_ROWS": json.dumps(vector_rows),
            },
        )
        assert pending == {"inline": 2, "external": 3, "abort-js": 1, "abort-effect": 1}
        assert pat_events == [
            (username, event) for username in PAT_ACCOUNTS for event in ("login", "query", "logout")
        ], pat_events
        assert Counter(json_gets) == {
            ("remote_json_reference", 0): 1, ("remote_json_reference", 1): 1,
            ("remote_json", 0): 5, ("remote_json", 1): 4,
            ("remote_json_short", 0): 1, ("remote_json_short", 1): 1,
        }, json_gets
        assert len(json_logins) >= 2
        assert sorted(aborts) == ["abort-effect", "abort-js"]
        assert set(early_submissions) == set(early_queries)
        assert len({entry[0] for entry in early_submissions.values()}) == len(early_queries)
        assert Counter(early_cancels) == Counter({query: 1 for query in early_queries})
        assert Counter(method for method, _ in cancelled_requests) == {"POST": 2, "GET": 2}
        assert object_gets == ["/temporal?signature=test"]
        assert set(expired_requests) == {"SELECT PYTHON_REFERENCE", "SELECT DELAYED_INLINE"}
        assert renewals == 3
        assert ambiguous_submissions == [True]
        assert exchanges.keys() >= {"login", "submitQuery", "pollResult", "renewSession", "cancelByQueryId", "logout"}
        assert exchanges["cancelByRequestId"] == exchanges["cancelByQueryId"] == 2
        run_references(snowflake_origin, exchanges)


if __name__ == "__main__":
    run()
