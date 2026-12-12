"""Generate independently verified VECTOR IPC and replay its prepared responses."""

import base64
import gzip
import json
from hashlib import sha256

import pyarrow as pa


def compact(value):
    return json.dumps(value, separators=(",", ":"), allow_nan=False)


def vector_values(row, dimension, floating):
    if row % 17 == 0:
        return None
    if floating:
        # Multiples of 1/8 stay exact in Float32. Keep integral values as ints for JSON.
        values = [((row * 73 + index * 313) % 65537) - 32768 for index in range(dimension)]
        return [value // 8 if value % 8 == 0 else value / 8 for value in values]
    return [
        ((row * 2_654_435_761 + index * 2_246_822_519) % (1 << 32)) - (1 << 31)
        for index in range(dimension)
    ]


def prepare(directory):
    directory.mkdir(parents=True, exist_ok=True)
    workloads = []
    responses = {}
    for element, count, dimension in (("int32", 4096, 32), ("float32", 512, 768)):
        name = f"vector-{element}"
        query = f"SELECT ID, EMBEDDING FROM BENCH_VECTOR_{element.upper()} ORDER BY N"
        physical = pa.float32() if element == "float32" else pa.int32()
        ids = [str(row) for row in range(1, count + 1)]
        values = [vector_values(row, dimension, element == "float32") for row in range(1, count + 1)]
        schema = pa.schema([
            pa.field("ID", pa.string(), nullable=False, metadata={"logicalType": "TEXT"}),
            pa.field("EMBEDDING", pa.list_(physical, dimension), metadata={"logicalType": "VECTOR"}),
        ])
        table = pa.Table.from_arrays([ids, values], schema=schema)
        buffer = pa.BufferOutputStream()
        with pa.ipc.new_stream(buffer, schema) as writer:
            writer.write_table(table, max_chunksize=256)
        ipc = buffer.getvalue().to_pybytes()
        stored = pa.ipc.open_stream(ipc).read_all()
        assert stored.schema == schema and stored.column(0).to_pylist() == ids
        assert stored.column(1).to_pylist() == values

        rowtype = [
            {"name": "ID", "type": "text", "nullable": False},
            {
                "name": "EMBEDDING", "type": "vector", "nullable": True, "vectorDimension": dimension,
                "fields": [{
                    "name": "item", "type": "real" if element == "float32" else "fixed",
                    "nullable": False, "scale": 0,
                }],
            },
        ]
        response = compact({"success": True, "data": {
            "queryId": name, "queryResultFormat": "arrow", "statementTypeId": 4096,
            "rowtype": rowtype, "returned": count, "total": count,
            "rowsetBase64": base64.b64encode(ipc).decode("ascii"),
        }}).encode("ascii")
        ordered = sha256()
        for row in zip(ids, values, strict=True):
            ordered.update((compact(row) + "\n").encode("ascii"))
        file = f"{name}.arrow"
        (directory / file).write_bytes(ipc)
        workloads.append({
            "name": name, "query": query, "names": ["ID", "EMBEDDING"], "rowtype": rowtype,
            "rows": count, "dimension": dimension, "elementType": element,
            "orderedSha256": ordered.hexdigest(), "responseBytes": len(response),
            "file": file, "ipcSha256": sha256(ipc).hexdigest(),
        })
        responses[query] = response
    (directory / "manifest.json").write_text(compact({
        "execution": "precomputed PyArrow wire replay; vector SELECTs were never executed",
        "pyarrow": pa.__version__, "workloads": workloads,
    }), encoding="utf-8")
    return responses


class PreparedResponses:
    def __init__(self, app, responses, objects=None):
        self.app = app
        self.responses = responses
        self.objects = objects if objects is not None else {}

    async def __call__(self, scope, receive, send):
        from starlette.requests import Request
        from starlette.responses import Response

        if scope["type"] == "http" and scope["method"] == "GET":
            stored = self.objects.get((scope["path"], scope["query_string"]))
            if stored is not None:
                request_headers = dict(scope["headers"])
                if b"authorization" in request_headers or b"cookie" in request_headers:
                    return await Response(status_code=400)(scope, receive, send)
                content, encoding = stored
                headers = {"content-encoding": encoding} if encoding else None
                scope["bench_wire_replay"] = True
                response = Response(content, media_type="application/json", headers=headers)
                return await response(scope, receive, send)

        if (
            scope["type"] != "http" or scope["method"] != "POST"
            or scope["path"] != "/queries/v1/query-request"
        ):
            return await self.app(scope, receive, send)

        body = await Request(scope, receive).body()
        compressed = dict(scope["headers"]).get(b"content-encoding") == b"gzip"
        query = json.loads(gzip.decompress(body) if compressed else body).get("sqlText")
        if query in self.responses:
            scope["bench_wire_replay"] = True
            response = Response(self.responses[query], media_type="application/json")
            return await response(scope, receive, send)

        forwarded = False

        async def forward():
            nonlocal forwarded
            if forwarded:
                return await receive()
            forwarded = True
            return {"type": "http.request", "body": body, "more_body": False}

        return await self.app(scope, forward, send)
