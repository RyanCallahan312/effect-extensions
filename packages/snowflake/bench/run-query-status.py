# /// script
# requires-python = ">=3.11"
# dependencies = ["fakesnow[server]==0.13.2", "snowflake-connector-python==5.3.0", "openapi-core[requests]==0.19.5"]
# ///
"""Compare warmed single-query status snapshots with the installed official Node driver."""

import argparse
import logging
import os
import sys
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--node-reference", type=Path, required=True,
                        help="local package directory containing snowflake-sdk 2.3.1")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    reference = args.node_reference.resolve()
    if not (reference / "node_modules" / "snowflake-sdk" / "package.json").is_file():
        parser.error("install the pinned official SDK in the specified directory")
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "e2e"))
    from connector_status import run

    os.environ["SNOWFLAKE_REFERENCE_NODE"] = str(reference)
    logging.disable(logging.INFO)
    args.output.write_text(run(benchmark=True), encoding="utf-8")


if __name__ == "__main__":
    main()
