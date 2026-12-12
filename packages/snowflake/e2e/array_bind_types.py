# /// script
# requires-python = ">=3.11"
# dependencies = ["fakesnow[server]==0.13.2", "snowflake-connector-python==5.3.0", "openapi-core[requests]==0.19.5"]
# ///
"""Verify array binding encodings and committed values on local Fakesnow."""

import json
import logging
import os
import subprocess
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlsplit

import snowflake.connector
from fakesnow import server

from connector_contract import checked_server


TABLE = "ARRAY_TYPED_VALUES"
NAMES = ("ID", "AMOUNT", "FRACTION", "FLAG", "ON_DATE", "AT_TIME", "NTZ", "LTZ", "TZ")
TYPES = ("FIXED", "FIXED", "REAL", "BOOLEAN", "DATE", "TIME", "TIMESTAMP_NTZ", "TIMESTAMP_LTZ", "TIMESTAMP_TZ")
VALUES = [
    # Windows Fakesnow uses datetime.fromtimestamp for binds, which can reject
    # negative Unix timestamps. Keep these UTC instants after the epoch.
    (
        Decimal("9007199254740993.1250"), 1.25, True,
        date(1970, 1, 2), time(12, 34, 56, 123456),
        datetime(1970, 1, 1, 0, 0, 0, 875000),
        datetime(1970, 1, 1, 0, 0, 0, 250000, timezone.utc),
        datetime(1970, 1, 1, 5, 30, 0, 250000, timezone(timedelta(hours=5, minutes=30))),
    ),
    (
        Decimal("-0.0001"), -0.625, False,
        date(2000, 2, 29), time(1, 2, 3, 250000),
        datetime(2000, 2, 29, 1, 2, 3, 250000),
        datetime(1970, 1, 1, 0, 0, 1, 875000, timezone.utc),
        datetime(1969, 12, 31, 19, 0, 1, 875000, timezone(-timedelta(hours=5))),
    ),
    (None,) * 8,
]


def observe_typed_array_insert(payload, requests):
    sql = payload["sqlText"]
    if sql.startswith("INSERT INTO") and TABLE in sql:
        requests.append(payload)


def connect(settings, origin):
    address = urlsplit(origin)
    local = {**settings, "host": address.hostname, "port": address.port}
    local.pop("password", None)
    return snowflake.connector.connect(
        **{**local, "session_parameters": {**settings["session_parameters"], "TIMEZONE": "UTC"}},
        database="ARRAY_BIND_TYPES_DB", schema="PUBLIC", paramstyle="qmark",
        authenticator="OAUTH", token="local-test", enable_server_session_keep_alive_auto_detection=False,
    )


def verify_values(cursor):
    cursor.execute(f"SELECT {', '.join(NAMES)} FROM {TABLE} ORDER BY ID")
    assert cursor.description[1].scale == 4
    actual = cursor.fetchall()
    expected = [(index + 1, *VALUES[index % len(VALUES)]) for index in range(6)]
    # DuckDB preserves the TIMESTAMP_TZ instant but Fakesnow can normalize its offset.
    # Aware Python datetime equality tests the instant independently of representation.
    assert actual == expected, (actual, expected)
    assert all(row[1].as_tuple().exponent == -4 for row in actual if row[1] is not None)


def verify_array_bind_types(settings, origin, requests):
    with connect(settings, origin) as connection, connection.cursor() as cursor:
        cursor.execute(f"""CREATE TABLE {TABLE} (
            ID NUMBER(38,0), AMOUNT NUMBER(24,4), FRACTION DOUBLE, FLAG BOOLEAN,
            ON_DATE DATE, AT_TIME TIME(6), NTZ TIMESTAMP_NTZ(6), LTZ TIMESTAMP_LTZ(6), TZ TIMESTAMP_TZ(6)
        )""")
        placeholders = ", ".join("?" for _ in NAMES)
        cursor.executemany(
            f"INSERT INTO {TABLE} ({', '.join(NAMES)}) VALUES ({placeholders})",
            [(index + 1, *zip(TYPES[1:], row, strict=True)) for index, row in enumerate(VALUES)],
        )
        assert cursor.rowcount == 3
        connection.commit()

    subprocess.run(
        ["node", str(Path(__file__).with_name("array-bind-types.mjs"))],
        check=True, timeout=15,
        env={**os.environ, "ARRAY_BIND_TYPES_ORIGIN": origin},
    )
    with connect(settings, origin) as connection, connection.cursor() as cursor:
        verify_values(cursor)

    describe, python, javascript = requests
    assert describe["describeOnly"] is True and "bindings" not in describe
    assert not python.get("describeOnly") and not javascript.get("describeOnly")
    expected = {
        "2": {"type": "FIXED", "value": ["9007199254740993.1250", "-0.0001", None]},
        "3": {"type": "REAL", "value": ["1.25", "-0.625", None]},
        "4": {"type": "BOOLEAN", "value": ["true", "false", None]},
        "5": {"type": "DATE", "value": ["86400000", "951782400000", None]},
        "6": {"type": "TIME", "value": ["45296123456000", "3723250000000", None]},
        "7": {"type": "TIMESTAMP_NTZ", "value": ["875000000", "951786123250000000", None]},
        "8": {"type": "TIMESTAMP_LTZ", "value": ["250000000", "1875000000", None]},
        "9": {"type": "TIMESTAMP_TZ", "value": ["250000000 1770", "1875000000 1140", None]},
    }
    # Python 5.3 pads sub-second epochs and omits the TIMESTAMP_TZ offset here.
    # The JS bindings use the optional offset encoding emitted by Snowflake's
    # Go connector (epoch nanoseconds followed by zone minutes plus 1440).
    python_expected = {
        **expected,
        "7": {"type": "TIMESTAMP_NTZ", "value": ["0875000000", "951786123250000000", None]},
        "8": {"type": "TIMESTAMP_LTZ", "value": ["0250000000", "1875000000", None]},
        "9": {"type": "TIMESTAMP_TZ", "value": ["0250000000", "1875000000", None]},
    }
    for request, ids, encoded in (
        (python, ["1", "2", "3"], python_expected),
        (javascript, ["4", "5", "6"], expected),
    ):
        assert request["bindings"] == {"1": {"type": "FIXED", "value": ids}, **encoded}, request["bindings"]
        assert request["sqlText"].endswith("VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)")
    print("Python and JS array binds preserved decimal scale, booleans, UTC instants and typed NULLs")


def run():
    logging.disable(logging.INFO)
    requests = []

    def observe(operation, body, _auth):
        if operation == "submitQuery":
            observe_typed_array_insert(json.loads(body), requests)

    with server(host="127.0.0.1") as settings, checked_server(
        f"http://127.0.0.1:{settings['port']}", passthrough=("/telemetry/send",),
        observe_request=observe,
    ) as (origin, _):
        verify_array_bind_types(settings, origin, requests)


if __name__ == "__main__":
    run()
