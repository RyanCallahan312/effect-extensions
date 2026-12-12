# /// script
# requires-python = ">=3.11"
# dependencies = ["pyarrow==26.0.1"]
# ///
"""Generate one varied Arrow fixture and compare two built connector packages."""

import argparse
import hashlib
import json
import subprocess
from decimal import Decimal
from pathlib import Path

import pyarrow as pa

from decfloat_fixture import prepare_decfloat
from vector_fixture import prepare as prepare_vectors

MAGNITUDES = [0, 1, 79, 6721, 795401, 123456789, 9007199254740993,
              9223372036854775808, 1234567891234567891234567891234567]
BINARY_LENGTHS = [0, 1, 2, 5, 8, 16, 31, 63, 128, 511, 1024]
MODES = [
    ("decimal", ["ID", "AMOUNT"]),
    ("binary", ["ID", "BYTES"]),
    ("mixed", ["ID", "AMOUNT", "BYTES", "NOTE"]),
]


def records(count):
    for index in range(1, count + 1):
        whole = MAGNITUDES[index % len(MAGNITUDES)]
        if whole > 1:
            whole += index % 1301
        fraction = (index * 4919) % 10000
        sign = "-" if index % 2 == 0 and (whole or fraction) else ""
        decimal = None if index % 17 == 0 else Decimal(f"{sign}{whole}.{fraction:04}")
        size = BINARY_LENGTHS[index % len(BINARY_LENGTHS)]
        binary = None if index % 13 == 0 else bytes(
            (index * 29 + position * 31 + (position >> 3)) & 255
            for position in range(size)
        )
        note = None if index % 19 == 0 else f"tag-{index}-{'雪' if index % 5 == 0 else 'a'}"
        yield {"ID": str(index), "AMOUNT": decimal, "BYTES": binary, "NOTE": note}


def field(name, physical, logical, scale=0, precision=38):
    return pa.field(name, physical, metadata={
        "logicalType": logical, "precision": str(precision), "scale": str(scale),
        "charLength": "0",
    })


def canonical(value):
    if isinstance(value, Decimal):
        return format(value, ".4f")
    if isinstance(value, bytes):
        return value.hex()
    return value


def prepare(directory, count):
    directory.mkdir(parents=True, exist_ok=True)
    rows = list(records(count))
    schema = pa.schema([
        field("ID", pa.string(), "TEXT"),
        field("AMOUNT", pa.decimal128(38, 4), "FIXED", scale=4),
        field("BYTES", pa.binary(), "BINARY"),
        field("NOTE", pa.string(), "TEXT"),
    ])
    table = pa.Table.from_pylist(rows, schema=schema)
    workloads = []
    for name, columns in MODES:
        subset = table.select(columns)
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, subset.schema) as writer:
            writer.write_table(subset, max_chunksize=5000)
        data = sink.getvalue().to_pybytes()
        path = directory / f"{name}.arrow"
        path.write_bytes(data)
        expected = hashlib.sha256()
        for row in rows:
            values = [canonical(row[key]) for key in columns]
            expected.update(json.dumps(values, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
            expected.update(b"\n")
        rowtype = [
            {
                "name": column.name,
                "type": column.metadata[b"logicalType"].decode().lower(),
                "scale": int(column.metadata[b"scale"]),
                "precision": int(column.metadata[b"precision"]),
            } for column in subset.schema
        ]
        workloads.append({
            "file": path.name,
            "ipcSha256": hashlib.sha256(data).hexdigest(),
            "name": name,
            "orderedSha256": expected.hexdigest(),
            "rowtype": rowtype,
            "rows": count,
        })

    distribution = {
        "binaryLengths": sorted({len(row["BYTES"]) for row in rows if row["BYTES"] is not None}),
        "binaryNulls": sum(row["BYTES"] is None for row in rows),
        "decimalNulls": sum(row["AMOUNT"] is None for row in rows),
        "decimalNegative": sum(row["AMOUNT"] is not None and row["AMOUNT"] < 0 for row in rows),
        "decimalPositive": sum(row["AMOUNT"] is not None and row["AMOUNT"] > 0 for row in rows),
        "decimalMaxMagnitude": str(max(row["AMOUNT"].copy_abs() for row in rows if row["AMOUNT"] is not None)),
        "textNulls": sum(row["NOTE"] is None for row in rows),
    }
    (directory / "manifest.json").write_text(
        json.dumps({"distribution": distribution, "pyarrow": pa.__version__, "workloads": workloads}, indent=2),
        encoding="utf-8",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture", type=Path, required=True)
    shapes = parser.add_mutually_exclusive_group()
    shapes.add_argument("--decfloat", action="store_true", help="generate native DECFLOAT workloads for offline comparison")
    shapes.add_argument("--vectors", action="store_true", help="generate the fixed INT32 and FLOAT32 vector projections")
    parser.add_argument("--rows", type=int)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--candidate", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()

    if args.vectors and args.rows is not None:
        parser.error("--vectors uses fixed row counts for each dimension")
    rows = 20_000 if args.rows is None else args.rows
    if not 100 <= rows <= 50_000:
        parser.error("--rows must be in [100, 50000]")
    if bool(args.baseline) != bool(args.candidate):
        parser.error("--baseline and --candidate must be supplied together")
    if args.baseline is None:
        if args.vectors:
            prepare_vectors(args.fixture)
        elif args.decfloat:
            prepare_decfloat(args.fixture, rows)
        else:
            prepare(args.fixture, rows)
        return
    if args.decfloat or args.vectors:
        parser.error("select a fixture shape only for generation; a comparison reads its manifest")

    script = Path(__file__).with_name("typed-decode.mjs")
    output = subprocess.check_output(
        ["node", "--expose-gc", str(script), str(args.fixture), str(args.baseline), str(args.candidate)],
        text=True,
        timeout=220,
    )
    if args.output:
        args.output.write_text(output, encoding="utf-8")
    else:
        print(output, end="")


if __name__ == "__main__":
    main()
