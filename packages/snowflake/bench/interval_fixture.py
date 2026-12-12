"""Prepare exact Snowflake interval count rows for local wire replay."""

import base64
from hashlib import sha256

import pyarrow as pa

from vector_fixture import compact


def prepare_intervals(directory, count=20_000):
    names = ["ID", "MONTHS", "NANOS", "WIDE_NANOS"]
    logical = ["TEXT", "INTERVAL_YEAR_MONTH", "INTERVAL_DAY_TIME", "INTERVAL_DAY_TIME"]
    physical = [pa.string(), pa.int64(), pa.int64(), pa.decimal128(23, 0)]
    schema = pa.schema([
        pa.field(name, arrow, nullable=name != "ID", metadata={
            "logicalType": kind, "scale": "0", "precision": "9",
        })
        for name, arrow, kind in zip(names, physical, logical, strict=True)
    ])
    month_values = (0, 1, 12, 529, 11_999_999_999)
    nano_values = (0, 1, 1001, 9007199254740993, 9223372036854000000)
    wide_values = (0, 42, 9007199254740999, 9223372036854776001, 86399999999999999999999)
    rows = []
    for index in range(1, count + 1):
        sign = -1 if index % 2 else 1
        rows.append((
            str(index),
            None if index % 11 == 0 else sign * month_values[index % len(month_values)],
            None if index % 13 == 0 else sign * nano_values[index % len(nano_values)],
            None if index % 17 == 0 else sign * wide_values[index % len(wide_values)],
        ))

    table = pa.Table.from_arrays(list(zip(*rows, strict=True)), schema=schema)
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, schema) as writer:
        writer.write_table(table, max_chunksize=2500)
    data = sink.getvalue().to_pybytes()
    recovered = pa.ipc.open_stream(data).read_all()
    assert list(zip(*[column.to_pylist() for column in recovered.columns], strict=True)) == rows
    file = "intervals.arrow"
    (directory / file).write_bytes(data)
    rowtype = [
        {"name": name, "type": kind.lower(), "scale": 0, "precision": 9, "nullable": name != "ID"}
        for name, kind in zip(names, logical, strict=True)
    ]
    response = compact({"success": True, "data": {
        "queryId": "bench-intervals", "queryResultFormat": "arrow",
        "statementTypeId": 4096, "rowtype": rowtype, "returned": count, "total": count,
        "rowsetBase64": base64.b64encode(data).decode("ascii"),
    }}).encode("ascii")
    digest = sha256()
    for row in rows:
        digest.update((compact([None if value is None else str(value) for value in row]) + "\n").encode("ascii"))
    query = f"SELECT {', '.join(names)} FROM BENCH_INTERVALS ORDER BY N"
    (directory / "manifest.json").write_text(compact({
        "execution": "precomputed PyArrow wire replay; interval SELECT was never executed",
        "pyarrow": pa.__version__,
        "workloads": [{
            "name": "intervals", "query": query, "names": names, "rowtype": rowtype, "rows": count,
            "file": file, "ipcSha256": sha256(data).hexdigest(),
            "orderedSha256": digest.hexdigest(), "responseBytes": len(response),
        }],
    }), encoding="utf-8")
    return {query: response}
