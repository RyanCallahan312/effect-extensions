"""Serve the varied mixed workload as connector JSON plus four storage objects."""

import gzip
import json
from decimal import Decimal
from hashlib import sha256

import pyarrow as pa


def wire_cell(value):
    if isinstance(value, Decimal):
        return format(value, ".4f")
    if isinstance(value, (bytes, bytearray)):
        return value.hex()
    return value


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()


def prepare_json_chunks(directory, port):
    path = directory / "manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    mixed = next(workload for workload in manifest["workloads"] if workload["name"] == "mixed")
    ipc = (directory / mixed["file"]).read_bytes()
    assert sha256(ipc).hexdigest() == mixed["ipcSha256"]
    table = pa.ipc.open_stream(ipc).read_all()
    names = [column["name"] for column in mixed["rowtype"]]
    assert table.column_names == names
    rows = [[wire_cell(row[name]) for name in names] for row in table.to_pylist()]
    assert len(rows) == mixed["rows"] and len(rows) >= 5
    lines = [encode(row) for row in rows]
    digest = sha256()
    for line in lines:
        digest.update(line + b"\n")
    assert digest.hexdigest() == mixed["orderedSha256"]

    rowtype = [{**column, "nullable": column["name"] != "ID"} for column in mixed["rowtype"]]
    for column in rowtype:
        if column["type"] == "binary":
            size = max(manifest["distribution"]["binaryLengths"])
            column.update(length=size, byteLength=size)
    query = f"SELECT {', '.join(names)} FROM BENCH_VARIED ORDER BY N"
    objects = {}
    chunks = []
    profile_files = ["json-inline.json"]
    (directory / profile_files[0]).write_bytes(encode(rows[:1]))
    for index in range(4):
        start = 1 + index * (len(rows) - 1) // 4
        end = 1 + (index + 1) * (len(rows) - 1) // 4
        raw = b",".join(lines[start:end])
        profile_files.append(f"json-object-{index}.fragment")
        (directory / profile_files[-1]).write_bytes(raw)
        encoding = "gzip" if index % 2 == 0 else None
        body = gzip.compress(raw, mtime=0) if encoding else raw
        object_path = f"/__bench/json-chunks/{index}"
        signature = f"signature={sha256(body).hexdigest()[:32]}"
        objects[(object_path, signature.encode("ascii"))] = (body, encoding)
        chunks.append({
            "url": f"http://127.0.0.1:{port}{object_path}?{signature}",
            "rowCount": end - start, "compressedSize": len(body), "uncompressedSize": len(raw),
        })
    response = encode({"success": True, "data": {
        "queryId": "json-chunks-mixed", "queryResultFormat": "json", "statementTypeId": 4096,
        "rowtype": rowtype, "rowset": rows[:1], "returned": 1, "total": len(rows), "chunks": chunks,
    }})
    manifest["execution"] = "precomputed connector JSON wire replay; SELECT was never executed"
    manifest["workloads"] = [{
        **mixed, "names": names, "query": query, "rowtype": rowtype, "remoteChunks": len(chunks),
        "jsonProfileFiles": profile_files,
        "responseBytes": len(response) + sum(len(body) for body, _ in objects.values()),
    }]
    path.write_bytes(encode(manifest))
    return {query: response}, objects
