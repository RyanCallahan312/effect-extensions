# /// script
# requires-python = ">=3.11"
# dependencies = ["fakesnow[server]==0.13.2", "snowflake-connector-python==5.3.0", "adbc-driver-snowflake==1.11.0"]
# ///
"""Check migration interop after building both workspace drivers."""

import os
import subprocess
from pathlib import Path

import adbc_driver_snowflake
import snowflake.connector
from fakesnow import server as start_server
from fakesnow.server import shared_fs


def run():
    with start_server(host="127.0.0.1") as settings:
        with snowflake.connector.connect(
            **settings, database="MIGRATIONS", schema="PUBLIC",
            enable_server_session_keep_alive_auto_detection=False,
        ):
            # The predecessor's single-connection pool probes this missing
            # function at startup. All ledger and lock SQL runs unchanged.
            shared_fs.duck_conn.execute("CREATE MACRO MIGRATIONS.PUBLIC.CURRENT_SESSION() AS '1'")
        subprocess.run(
            ["node", "--test", str(Path(__file__).with_suffix(".mjs"))],
            check=True, timeout=60,
            env={
                **os.environ, "FAKESNOW_PORT": str(settings["port"]),
                "MIGRATION_ADBC_LIBRARY": adbc_driver_snowflake._driver_path(),
            },
        )


if __name__ == "__main__":
    run()
