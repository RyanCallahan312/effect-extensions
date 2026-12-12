"""Exercise typed Arrow dictionaries using independently generated PyArrow IPC."""
import base64
import gzip
import json
import os
import struct
import subprocess
import sys
from collections import Counter
from contextlib import closing
from hashlib import sha256
from pathlib import Path
from urllib.parse import urlsplit

import pyarrow as pa
import snowflake.connector

from connector_chunks import Handler, serve
from connector_contract import checked_server

FIXTURE = Path(__file__).with_name("fixtures") / "dictionary.json"
SQL = "SELECT D, N, B, L FROM FIXTURE_DICTIONARY"
TEXT = pa.dictionary(pa.int8(), pa.string())
SCHEMA = pa.schema([
    pa.field("D", TEXT, metadata={"logicalType": "TEXT"}),
    pa.field("N", pa.dictionary(pa.int16(), pa.int64()), metadata={"logicalType": "FIXED", "scale": "0", "precision": "38"}),
    pa.field("B", pa.dictionary(pa.int32(), pa.binary()), metadata={"logicalType": "BINARY"}),
    pa.field("L", pa.list_(pa.field("item", TEXT, metadata={"logicalType": "TEXT"})), metadata={"logicalType": "ARRAY"}),
])
ROWTYPE = [
    {"name": "D", "type": "text", "length": 256, "byteLength": 1024, "nullable": True},
    {"name": "N", "type": "fixed", "scale": 0, "precision": 38, "nullable": True},
    {"name": "B", "type": "binary", "nullable": True},
    {"name": "L", "type": "array", "nullable": True, "fields": [{"type": "text", "nullable": True}]},
]
STRINGS = [(["雪", "old", None], [0, None, 2]), (["replacement", None], [0, 1, 0]), (["replacement", None, "delta"], [2, 0, 1])]
GOLDEN = ["雪", None, None, "replacement", None, "replacement", "delta", "replacement", None]


def dictionary(dtype, values, indices, safe=True):
    return pa.DictionaryArray.from_arrays(
        pa.array(indices, type=dtype.index_type), pa.array(values, type=dtype.value_type), safe=safe,
    )


def stream(parts, malformed=False):
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, SCHEMA, options=pa.ipc.IpcWriteOptions(emit_dictionary_deltas=True)) as writer:
        for i, (texts, indices) in enumerate(parts):
            child = dictionary(TEXT, ["nested", None], [0, 1, None])
            writer.write_batch(pa.RecordBatch.from_arrays([
                dictionary(TEXT, texts, [2, 1, 0] if malformed and i == 1 else indices, safe=not malformed),
                dictionary(SCHEMA[1].type, [9007199254740993, -9007199254740993], [0, 1, None]),
                dictionary(SCHEMA[2].type, [b"\x00\xff", None], [0, 0, 1]),
                pa.ListArray.from_arrays([0, 3, 3, 3], child, type=SCHEMA[3].type, mask=pa.array([False, False, True])),
            ], schema=SCHEMA))
    return sink.getvalue().to_pybytes()


def envelope():
    wire = stream(STRINGS)
    with pa.ipc.open_stream(wire) as reader:
        table = reader.read_all()
        assert table["D"].to_pylist() == GOLDEN
        assert table["N"].to_pylist() == [9007199254740993, -9007199254740993, None] * 3
        assert table["B"].to_pylist() == [b"\x00\xff", b"\x00\xff", None] * 3
        assert table["L"].to_pylist() == [["nested", None, None], [], None] * 3

    def field(metadata, table, index):
        vtable = table - struct.unpack_from("<i", metadata, table)[0]
        entry = 4 + 2 * index
        length = struct.unpack_from("<H", metadata, vtable)[0]
        offset = struct.unpack_from("<H", metadata, vtable + entry)[0] if entry < length else 0
        return table + offset if offset else None

    updates = []
    for message in pa.ipc.MessageReader.open_stream(wire):
        if message.type != "dictionary":
            continue
        metadata = message.metadata
        root = struct.unpack_from("<I", metadata, 0)[0]
        header = field(metadata, root, 2)
        batch = header + struct.unpack_from("<I", metadata, header)[0]
        id_field = field(metadata, batch, 0)
        dictionary_id = struct.unpack_from("<q", metadata, id_field)[0] if id_field else 0
        delta = field(metadata, batch, 2)
        if dictionary_id == 0:
            updates.append(bool(delta and metadata[delta]))
    assert updates == [False, False, True], updates
    return {"success": True, "data": {
        "queryId": "00000000-0000-4000-8000-000000000001", "queryResultFormat": "arrow",
        "statementTypeId": 4096, "rowtype": ROWTYPE, "total": 9, "returned": 9,
        "rowsetBase64": base64.b64encode(wire).decode("ascii"),
    }}


def sliced_stream(source, compression=None):
    # Begin and end inside record batches, including validity bits and nested offsets.
    table = pa.ipc.open_stream(source).read_all().slice(1, 7)
    assert table["D"].chunk(0).offset == 1
    sink = pa.BufferOutputStream()
    options = pa.ipc.IpcWriteOptions(compression=compression, emit_dictionary_deltas=True)
    with pa.ipc.new_stream(sink, SCHEMA, options=options) as writer:
        writer.write_table(table)
    wire = sink.getvalue().to_pybytes()
    assert pa.ipc.open_stream(wire).read_all().to_pylist() == table.to_pylist()
    return wire


def run():
    data = envelope()["data"]
    assert json.loads(FIXTURE.read_text(encoding="utf-8"))["data"] == data
    chunk = stream([(["chunk-reset"], [0, None, 0])])
    bad = base64.b64encode(stream(STRINGS, malformed=True)).decode("ascii")

    source = base64.b64decode(data["rowsetBase64"])
    slices = {
        SQL + " /* sliced */": sliced_stream(source),
        SQL + " /* compressed */": sliced_stream(source, "zstd"),
    }

    class Dictionary(Handler):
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
            assert self.headers.get("Authorization") == 'Snowflake Token="fixture-session-token"'
            if path in ("/session", "/telemetry/send"):
                self.send_json({})
                return
            assert path == "/queries/v1/query-request"
            sql = body["sqlText"]
            if sql == SQL + " /* chunk */":
                self.send_json({**data, "total": 12, "chunks": [{
                    "url": "https://dictionary-storage.example.test/tail", "rowCount": 3,
                    "uncompressedSize": len(chunk), "compressedSize": len(chunk),
                }]})
            elif sql in slices:
                self.send_json({**data, "returned": 7, "total": 7,
                                "rowsetBase64": base64.b64encode(slices[sql]).decode("ascii")})
            elif sql == SQL + " /* malformed */":
                self.send_json({**data, "rowsetBase64": bad})
            else:
                assert sql == SQL
                self.send_json(data)

        def do_GET(self):
            assert self.path == "/tail"
            assert self.headers.get("Authorization") is None
            assert self.headers.get("Cookie") is None
            self.send_body(chunk, "application/octet-stream")

    with serve(Dictionary) as backend, checked_server(backend, passthrough=("/telemetry/send", "/tail")) as (origin, exchanges):
        address = urlsplit(origin)
        with closing(snowflake.connector.connect(
            account="dictionary-fixture", user="fixture", protocol=address.scheme,
            host=address.hostname, port=address.port, authenticator="OAUTH", token="local-test",
            network_timeout=5, login_timeout=5,
            enable_server_session_keep_alive_auto_detection=False,
        )) as connection, connection.cursor() as cursor:
            cursor.execute(SQL)
            result = cursor.fetch_arrow_all()
            assert result.schema.equals(SCHEMA)
            assert result["D"].to_pylist() == GOLDEN
            assert result["N"].to_pylist() == [9007199254740993, -9007199254740993, None] * 3
            assert result["B"].to_pylist() == [b"\x00\xff", b"\x00\xff", None] * 3
            assert result["L"].to_pylist() == [["nested", None, None], [], None] * 3

        subprocess.run(
            ["node", "--test", str(Path(__file__).with_name("connector-dictionary.mjs"))],
            check=True, timeout=30,
            env={
                **os.environ, "DICTIONARY_FIXTURE_ORIGIN": origin,
                "DICTIONARY_SLICE_HASH": sha256(slices[SQL + " /* sliced */"]).hexdigest(),
                "DICTIONARY_COMPRESSED_HASH": sha256(slices[SQL + " /* compressed */"]).hexdigest(),
            },
        )
        assert exchanges == Counter(login=4, submitQuery=12, logout=4), exchanges


if __name__ == "__main__":
    if "--write-fixture" in sys.argv:
        FIXTURE.write_text(json.dumps(envelope(), ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    else:
        run()
