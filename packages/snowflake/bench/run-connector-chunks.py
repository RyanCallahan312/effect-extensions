# /// script
# requires-python = ">=3.11"
# dependencies = ["fakesnow[server]==0.13.2", "snowflake-connector-python==5.3.0", "adbc-driver-snowflake==1.11.0"]
# ///
"""Benchmark Node clients against the independent PyArrow chunk fixture."""

import argparse
import os
import sys
from pathlib import Path

import adbc_driver_snowflake

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "e2e"))
from connector_chunks import run

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--connector-chunks", action="store_true", required=True)
    parser.add_argument("--storage-latency-ms", type=int, default=0, help="delay each storage GET before sending headers (0–1000 ms)")
    parser.add_argument("--output", type=Path)
    settings = parser.parse_args()
    if not 0 <= settings.storage_latency_ms <= 1000:
        parser.error("--storage-latency-ms must be between 0 and 1000")
    os.environ["BENCH_ADBC_LIBRARY"] = adbc_driver_snowflake._driver_path()
    report = run(benchmark=True, storage_latency_ms=settings.storage_latency_ms)
    if settings.output:
        settings.output.write_text(report, encoding="utf-8")
    else:
        print(report, end="")
