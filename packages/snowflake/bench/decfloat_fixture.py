"""Generate native DECFLOAT structs and independent exact result digests."""

import hashlib
import json
from collections import Counter
from decimal import Decimal, localcontext
from random import Random

import pyarrow as pa


def decfloat_workload(directory, rows, random, name, padded_percent):
    ids, exponents, significands, nulls = [], [], [], []
    widths = Counter()
    digest = hashlib.sha256()
    with localcontext() as context:
        context.prec = 50
        for index in range(1, rows + 1):
            bucket = random.randrange(100)
            if bucket < 45:
                digits = random.randrange(1, 8)
            elif bucket < 80:
                digits = random.randrange(8, 20)
            else:
                digits = random.randrange(20, 39)
            coefficient = random.randrange(10 ** (digits - 1), 10 ** digits)
            if random.getrandbits(1):
                coefficient = -coefficient
            if index % 53 == 0:
                coefficient = 0
            exponent = random.randrange(-9, 7) if index % 10 else random.randrange(-16383, 16347)
            is_null = index % 71 == 0
            # Include a sign bit before rounding to the minimum whole-byte length.
            magnitude_bits = (coefficient if coefficient >= 0 else ~coefficient).bit_length()
            width = 16 if random.randrange(100) < padded_percent else (magnitude_bits + 8) // 8
            widths[width] += 1
            ids.append(str(index))
            exponents.append(exponent)
            significands.append(coefficient.to_bytes(width, "big", signed=True))
            nulls.append(is_null)
            expected = None
            if not is_null:
                number = Decimal(coefficient).scaleb(exponent)
                expected = format(number, "E").replace("E+", "e").replace("E", "e").removesuffix("e0") if number else "0"
            digest.update(json.dumps([str(index), expected], separators=(",", ":")).encode())
            digest.update(b"\n")

    children = [pa.field("exponent", pa.int16(), nullable=False), pa.field("significand", pa.binary(), nullable=False)]
    values = pa.StructArray.from_arrays(
        [pa.array(exponents, type=pa.int16()), pa.array(significands, type=pa.binary())],
        fields=children, mask=pa.array(nulls),
    )
    schema = pa.schema([
        pa.field("ID", pa.string(), metadata={"logicalType": "TEXT"}),
        pa.field("V", values.type, metadata={"logicalType": "DECFLOAT"}),
    ])
    table = pa.Table.from_arrays([pa.array(ids), values], schema=schema)
    path = directory / f"{name}.arrow"
    with pa.ipc.new_stream(path, schema) as writer:
        writer.write_table(table, max_chunksize=4096)
    entry = {
        "name": name, "rows": rows, "file": path.name,
        "rowtype": [{"name": "ID", "type": "text"}, {"name": "V", "type": "decfloat"}],
        "ipcSha256": hashlib.sha256(path.read_bytes()).hexdigest(), "orderedSha256": digest.hexdigest(),
    }
    counts = {"workload": name, "paddedProbabilityPercent": padded_percent, "widthCounts": widths, "nulls": sum(nulls)}
    return entry, counts


def prepare_decfloat(directory, rows):
    directory.mkdir(parents=True, exist_ok=True)
    random = Random(20261208)
    profiles = [("mixed_minimal", 20), ("mixed_padded", 80)]
    workloads, distribution = zip(*(
        decfloat_workload(directory, rows, random, name, percent) for name, percent in profiles
    ))
    (directory / "manifest.json").write_text(json.dumps({
        "distribution": distribution, "pyarrow": pa.__version__, "workloads": workloads,
    }, indent=2), encoding="utf-8")
