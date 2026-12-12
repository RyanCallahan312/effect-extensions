"""Exercise Node connector chunk reads with independently generated Arrow result streams."""

import base64
import gzip
import hashlib
import json
import os
import subprocess
from contextlib import contextmanager, nullcontext
from copy import deepcopy
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock, Thread
from time import perf_counter_ns, sleep
from urllib.parse import parse_qs, urlparse
from urllib.request import urlopen

import duckdb
import pyarrow as pa

RESTORE_IDS = tuple(f"00000000-0000-4000-8000-00000000000{index}" for index in range(1, 5))


def numeric(name, physical, precision, scale):
    return pa.field(name, physical, metadata={
        "logicalType": "FIXED", "precision": str(precision), "scale": str(scale)
    })


SCHEMA = pa.schema([
    numeric("ID", pa.int64(), 38, 0),
    numeric("AMOUNT", pa.decimal128(30, 4), 30, 4),
    pa.field("NOTE", pa.string(), metadata={"logicalType": "TEXT"}),
    pa.field("BYTES", pa.binary(), metadata={"logicalType": "BINARY"}),
])
ROWS = [
    (9007199254740993, Decimal("-123456789012345678901.1200"), "雪", b"\x00\xff"),
    (9007199254740994, None, None, None),
    (9007199254740995, Decimal("0.0001"), "", b""),
    (9007199254740996, Decimal("12.3400"), "last", b"\x80"),
]
COLUMNS = [
    {"name": "ID", "type": "fixed", "precision": 38, "scale": 0},
    {"name": "AMOUNT", "type": "fixed", "precision": 30, "scale": 4},
    {"name": "NOTE", "type": "text"},
    {"name": "BYTES", "type": "binary"},
]


def arrow_stream(rows, batch_size):
    buffer = pa.BufferOutputStream()
    with pa.ipc.new_stream(buffer, SCHEMA) as writer:
        for start in range(0, len(rows), batch_size):
            batch = rows[start:start + batch_size]
            writer.write_batch(pa.RecordBatch.from_arrays(
                [pa.array(column, type=field.type) for field, column in zip(SCHEMA, zip(*batch))],
                schema=SCHEMA,
            ))
    return buffer.getvalue().to_pybytes()


def analytics_manifest():
    # Two physical types an Arrow consumer can read directly, preserving
    # the distinction between a NULL list, an empty list and a nullable item.
    table = pa.table({
        "CATEGORY": pa.array(["雪", "blue", "雪", None]).dictionary_encode(),
        "READINGS": pa.array([[1, None, 3], [], None, [-1]], type=pa.list_(pa.int32())),
    })
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table, max_chunksize=2)
    return {
        "queryId": "analytics-types",
        "queryResultFormat": "arrow",
        "rowtype": [{"name": "CATEGORY", "type": "text"}, {"name": "READINGS", "type": "array"}],
        "rowsetBase64": base64.b64encode(sink.getvalue()).decode("ascii"),
        "statementTypeId": 4096,
        "total": table.num_rows,
    }


@contextmanager
def serve(handler):
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            worker.join()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_args):
        pass

    def send_body(self, body, content_type, encoding=None, status=200):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        if encoding:
            self.send_header("Content-Encoding", encoding)
        self.end_headers()
        self.wfile.write(body)

    def send_json(self, data):
        self.send_body(json.dumps({"success": True, "data": data}).encode(), "application/json")


def benchmark_rows():
    from hashlib import sha256

    return [
        (
            9007199254740992 + n,
            Decimal(f"-123456789012345678901.{n % 10000:04}"),
            None if n % 4 == 0 else f"note-{n}-雪",
            sha256(str(n).encode()).digest()[:8],
        )
        for n in range(1, 20001)
    ]


def run(benchmark=False, storage_latency_ms=0, check_server=None):
    rows = benchmark_rows() if benchmark else ROWS
    chunk_size = 5000 if benchmark else 2
    bodies = [
        arrow_stream(rows[start:start + chunk_size], chunk_size // 2)
        for start in range(0, len(rows), chunk_size)
    ]
    wire = [gzip.compress(body, mtime=0) if i % 2 == 0 else body for i, body in enumerate(bodies)]
    downloads = []
    manifests = []
    timelines = {}
    restores = {}
    lock = Lock()

    def elapsed(start):
        return (perf_counter_ns() - start) / 1e6

    def chunk_manifest(query_id, signature):
        return {
            "queryId": query_id,
            "queryResultFormat": "arrow",
            "statementTypeId": 4096,
            "returned": 0,
            "total": len(rows),
            "rowtype": COLUMNS,
            "chunks": [{
                "url": f"{snowflake if benchmark else 'https://chunks.example.test'}/chunk/{index}?{signature}",
                "rowCount": chunk_size,
                "compressedSize": len(payload),
                "uncompressedSize": len(bodies[index]),
            } for index, payload in enumerate(wire)],
        }

    class Storage(Handler):
        def do_GET(self):
            arrival = perf_counter_ns()
            url = urlparse(self.path)
            index = url.path.removeprefix("/chunk/")
            params = parse_qs(url.query)
            if not url.path.startswith("/chunk/") or not index.isdecimal() or int(index) >= len(wire) or params.get("signature") != ["fixture"]:
                self.send_error(404)
                return
            if self.headers.get("Authorization") or self.headers.get("Cookie"):
                self.send_error(400)
                return
            index = int(index)
            with lock:
                downloads.append(index)
                sample = timelines.get(params.get("sample", [None])[0])
                if sample is not None:
                    start = sample["start"]
                    event = {"index": index, "arrivalMs": (arrival - start) / 1e6}
                    sample["chunks"].append(event)
                    sample["active"] += 1
                    sample["peak"] = max(sample["peak"], sample["active"])
            if sample is None:
                self.send_body(wire[index], "application/octet-stream", "gzip" if index % 2 == 0 else None)
                return
            try:
                if storage_latency_ms:
                    sleep(storage_latency_ms / 1000)
                send_start = elapsed(start)
                with lock:
                    event["sendStartMs"] = send_start
                self.send_body(wire[index], "application/octet-stream", "gzip" if index % 2 == 0 else None)
            finally:
                sent = elapsed(start)
                with lock:
                    event["sendEndMs"] = sent
                    sample["active"] -= 1

    class Snowflake(Handler):
        def do_GET(self):
            query_id = urlparse(self.path).path.removeprefix("/queries/").removesuffix("/result")
            if not benchmark and query_id in RESTORE_IDS:
                if self.headers.get("Authorization") != 'Snowflake Token="fixture-session-token"':
                    self.send_error(401)
                    return
                with lock:
                    calls = restores.get(query_id, 0) + 1
                    restores[query_id] = calls
                if calls == 1 or query_id in RESTORE_IDS[2:]:
                    pending = {"success": True, "data": {"queryId": query_id}}
                    self.send_body(json.dumps(pending).encode(), "application/json", status=202)
                    return
                self.send_json(chunk_manifest(query_id, "signature=fixture"))
                return
            if benchmark and self.path == "/__metrics":
                with lock:
                    snapshot = {
                        "downloads": downloads.copy(),
                        "lastQuery": deepcopy(timelines.get(f"{len(timelines):05d}")),
                        "manifestBytes": sum(manifests),
                        "queries": len(manifests),
                        "storageBytes": sum(len(wire[index]) for index in downloads),
                    }
                if snapshot["lastQuery"] is not None:
                    del snapshot["lastQuery"]["start"]
                self.send_json(snapshot)
                return
            Storage.do_GET(self)

        def do_POST(self):
            arrival = perf_counter_ns()
            url = urlparse(self.path)
            length = int(self.headers.get("Content-Length", 0))
            body = self.rfile.read(length) if length else b""
            if self.headers.get("Content-Encoding") == "gzip":
                body = gzip.decompress(body)
            request = json.loads(body) if body else {}
            if url.path == "/session/v1/login-request":
                self.send_json({
                    "token": "fixture-session-token",
                    "masterToken": "fixture-session-token",
                    "masterValidityInSeconds": 14400,
                    "validityInSeconds": 3600,
                    "sessionId": 1,
                    "serverVersion": "9.0.0",
                    "parameters": [{"name": "AUTOCOMMIT", "value": True}],
                })
                return
            if self.headers.get("Authorization") != 'Snowflake Token="fixture-session-token"':
                self.send_error(401)
                return
            if url.path == "/session" and parse_qs(url.query).get("delete") == ["true"]:
                self.send_json({})
                return
            sql = request.get("sqlText")
            if not benchmark and url.path == "/queries/v1/query-request" and sql == "SELECT ANALYTICS_TYPES":
                self.send_json(analytics_manifest())
                return
            statements = {"SELECT TYPED_CHUNKS"} if benchmark else {
                "SELECT EMPTY_INLINE", "SELECT OMITTED_INLINE"
            }
            if url.path != "/queries/v1/query-request" or sql not in statements:
                self.send_error(400)
                return
            storage_query = "signature=fixture"
            if benchmark:
                with lock:
                    sample_id = f"{len(timelines) + 1:05d}"
                    sample = {"id": sample_id, "start": arrival, "active": 0, "peak": 0, "chunks": []}
                    timelines[sample_id] = sample
                storage_query += f"&sample={sample_id}"
            data = chunk_manifest("chunked-fixture", storage_query)
            if sql != "SELECT OMITTED_INLINE":
                data["rowsetBase64"] = ""
            payload = json.dumps({"success": True, "data": data}).encode()
            with lock:
                manifests.append(len(payload))
                if benchmark:
                    sample["manifestSendStartMs"] = elapsed(arrival)
            self.send_body(payload, "application/json")
            if benchmark:
                with lock:
                    sample["manifestSendEndMs"] = elapsed(arrival)

    with serve(Storage) as storage, serve(Snowflake) as backend, (
        check_server(backend) if check_server else nullcontext((backend, None))
    ) as (snowflake, _):
        observed = []
        for index in range(len(wire)):
            with urlopen(f"{storage}/chunk/{index}?signature=fixture", timeout=5) as response:
                data = response.read()
                if response.headers.get("Content-Encoding") == "gzip":
                    data = gzip.decompress(data)
            batches = list(pa.ipc.open_stream(data))
            assert len(batches) == 2
            for batch in batches:
                observed.extend(tuple(row.values()) for row in batch.to_pylist())
        assert observed == rows
        downloads.clear()
        if benchmark:
            root = Path(__file__).resolve().parent.parent
            return subprocess.check_output(
                ["node", str(root / "bench" / "connector-chunks.mjs")],
                timeout=90,
                env={
                    **os.environ,
                    "CHUNKS_SNOWFLAKE_ORIGIN": snowflake,
                    "CHUNKS_STORAGE_LATENCY_MS": str(storage_latency_ms),
                },
                text=True,
            )
        with TemporaryDirectory(prefix="snowflake-ipc-") as output:
            subprocess.run(
                ["node", "--test", str(Path(__file__).with_name("connector-chunks.mjs"))],
                check=True,
                timeout=45,
                env={
                    **os.environ,
                    "CHUNKS_STORAGE_ORIGIN": storage,
                    "CHUNKS_SNOWFLAKE_ORIGIN": snowflake,
                    "CHUNKS_SHA256": json.dumps([hashlib.sha256(body).hexdigest() for body in bodies]),
                    "CHUNKS_OUTPUT": output,
                },
            )
            parts = sorted(Path(output).glob("part-*.arrow"))
            assert len(parts) == len(bodies)
            tables = []
            for part in parts:
                with part.open("rb") as source:
                    tables.append(pa.ipc.open_stream(source).read_all())
            with duckdb.connect() as db:
                db.register("exported", pa.concat_tables(tables))
                assert db.execute("SELECT ID, AMOUNT, NOTE, BYTES FROM exported ORDER BY ID").fetchall() == rows
        serial_downloads = [0, 1] * 6 + [0]
        assert downloads[:len(serial_downloads)] == serial_downloads
        assert sorted(downloads[len(serial_downloads):]) == [0] * 9 + [1] * 8
        assert restores == dict.fromkeys(RESTORE_IDS, 2)


if __name__ == "__main__":
    run()

