"""Prepare Snowflake's UTF-8 UUID wire representation for local replay."""

import base64
from hashlib import sha256
from uuid import UUID

import pyarrow as pa

from vector_fixture import compact


def prepare_uuids(directory, count=20_000):
    names = ["ID", "UUID_VALUE"]
    ids = [str(index) for index in range(1, count + 1)]
    values = [
        None if index % 19 == 0 else str(UUID(bytes=sha256(f"snowflake-uuid:{index}".encode()).digest()[:16]))
        for index in range(1, count + 1)
    ]
    values[:3] = [str(UUID(int=0)), str(UUID(int=(1 << 128) - 1)), None]
    schema = pa.schema([
        pa.field("ID", pa.string(), nullable=False, metadata={
            "logicalType": "TEXT", "byteLength": "32", "charLength": "32",
        }),
        pa.field("UUID_VALUE", pa.string(), metadata={
            "logicalType": "TEXT", "byteLength": "16", "charLength": "0",
        }),
    ])
    table = pa.Table.from_arrays([ids, values], schema=schema)
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, schema) as writer:
        writer.write_table(table, max_chunksize=2500)
    data = sink.getvalue().to_pybytes()
    recovered = pa.ipc.open_stream(data).read_all()
    assert recovered.column(0).to_pylist() == ids and recovered.column(1).to_pylist() == values
    file = "uuids.arrow"
    (directory / file).write_bytes(data)

    rowtype = [
        {"name": "ID", "type": "text", "length": 32, "byteLength": 32, "nullable": False},
        {"name": "UUID_VALUE", "type": "text", "length": 0, "byteLength": 16, "nullable": True},
    ]
    response = compact({"success": True, "data": {
        "queryId": "bench-uuids", "queryResultFormat": "arrow",
        "statementTypeId": 4096, "rowtype": rowtype, "returned": count, "total": count,
        "rowsetBase64": base64.b64encode(data).decode("ascii"),
    }}).encode("ascii")
    digest = sha256()
    for row in zip(ids, values, strict=True):
        digest.update((compact(row) + "\n").encode("ascii"))
    query = "SELECT ID, UUID_VALUE FROM BENCH_UUIDS ORDER BY N"
    (directory / "manifest.json").write_text(compact({
        "execution": "precomputed PyArrow wire replay; UUID SELECT was never executed",
        "pyarrow": pa.__version__,
        "workloads": [{
            "name": "uuids", "query": query, "names": names, "rowtype": rowtype, "rows": count,
            "file": file, "ipcSha256": sha256(data).hexdigest(),
            "orderedSha256": digest.hexdigest(), "responseBytes": len(response),
            "wireUuid": {"type": "Utf8", "resultType": "text", "length": 0, "byteLength": 16},
        }],
    }), encoding="utf-8")
    return {query: response}
