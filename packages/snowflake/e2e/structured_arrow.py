"""Independent, deterministic PyArrow fixture for native Snowflake container results."""

import argparse
import base64
import json
from decimal import Decimal
from pathlib import Path

import pyarrow as pa


SQL = "SELECT ARRAY_VALUE, OBJECT_VALUE, MAP_VALUE FROM FIXTURE_NATIVE_STRUCTURED"
FIXTURE = Path(__file__).with_name("fixtures") / "native-structured.json"
LABEL = 'Quoted "Label"'
EXACT = 9007199254740993
FIXED_FIELD = {"type": "fixed", "precision": 20, "scale": 4, "nullable": True}
INTEGER_FIELD = {"type": "fixed", "precision": 19, "scale": 0, "nullable": True}
TEXT_FIELD = {"type": "text", "length": 64, "byteLength": 256, "nullable": True}
ROWTYPE = [
    {"name": "ARRAY_VALUE", "type": "array", "nullable": True, "fields": [FIXED_FIELD]},
    {"name": "OBJECT_VALUE", "type": "object", "nullable": True, "fields": [
        {"name": LABEL, "type": "array", "nullable": True, "fields": [FIXED_FIELD]},
        {**INTEGER_FIELD, "name": "SIGNED"},
        {**TEXT_FIELD, "name": "__proto__"},
    ]},
    {"name": "MAP_VALUE", "type": "map", "nullable": True, "fields": [
        {**TEXT_FIELD, "nullable": False}, INTEGER_FIELD,
    ]},
]
ROWS = [
    (
        [Decimal("9007199254740993.1250"), None, Decimal("-0.0010")],
        {LABEL: [Decimal("1.2500"), None], "SIGNED": -EXACT, "__proto__": "safe data"},
        [("雪", EXACT), ("__proto__", None), (" spaced ", -42)],
    ),
    ([], {LABEL: [], "SIGNED": 0, "__proto__": None}, []),
    (None, None, None),
]


def field(name, physical, logical, nullable=True, **metadata):
    return pa.field(name, physical, nullable=nullable, metadata={"logicalType": logical, **metadata})


def native_structured_ipc():
    decimal = field("item", pa.decimal128(20, 4), "FIXED", precision="20", scale="4")
    array = pa.list_(decimal)
    object_type = pa.struct([
        field(LABEL, array, "ARRAY"),
        field("SIGNED", pa.int64(), "FIXED", precision="19", scale="0"),
        field("__proto__", pa.string(), "TEXT"),
    ])
    map_type = pa.map_(
        field("key", pa.string(), "TEXT", nullable=False),
        field("value", pa.int64(), "FIXED", precision="19", scale="0"),
    )
    schema = pa.schema([
        field("ARRAY_VALUE", array, "ARRAY"),
        field("OBJECT_VALUE", object_type, "OBJECT"),
        field("MAP_VALUE", map_type, "MAP"),
    ])
    table = pa.Table.from_arrays(list(zip(*ROWS, strict=True)), schema=schema)
    buffer = pa.BufferOutputStream()
    with pa.ipc.new_stream(buffer, schema) as writer:
        writer.write_table(table, max_chunksize=2)
    payload = buffer.getvalue().to_pybytes()
    with pa.ipc.open_stream(payload) as reader:
        batches = list(reader)
        assert [batch.num_rows for batch in batches] == [2, 1]
        read = pa.Table.from_batches(batches)
        assert read.schema == schema
        assert list(zip(*[column.to_pylist() for column in read.columns], strict=True)) == ROWS
    return payload


def native_structured_result():
    return {"success": True, "data": {
        "queryId": "00000000-0000-4000-8000-000000000003", "statementTypeId": 4096,
        "queryResultFormat": "arrow", "returned": len(ROWS), "total": len(ROWS), "rowtype": ROWTYPE,
        "rowsetBase64": base64.b64encode(native_structured_ipc()).decode("ascii"),
    }}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write-fixture", action="store_true", help="regenerate the checked-in response with PyArrow")
    args = parser.parse_args()
    observed = native_structured_result()
    if args.write_fixture:
        FIXTURE.parent.mkdir(exist_ok=True)
        FIXTURE.write_text(json.dumps(observed, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    else:
        assert json.loads(FIXTURE.read_text(encoding="utf-8")) == observed, "native Arrow fixture differs from its generator"


if __name__ == "__main__":
    main()
