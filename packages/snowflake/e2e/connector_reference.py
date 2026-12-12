"""Optional pinned upstream clients, each using the same checked fixture as the package."""

import os
import subprocess
from collections import Counter
from pathlib import Path
from urllib.parse import urlsplit


HERE = Path(__file__).resolve().parent
GO_COMMIT = "c9cc609f0ec5734bbba5cf82a17306062494359e"


def run_references(origin, exchanges):
    port = str(urlsplit(origin).port)
    for driver, setting in (("Go", "SNOWFLAKE_REFERENCE_GO"), ("Node", "SNOWFLAKE_REFERENCE_NODE")):
        location = os.environ.get(setting)
        if not location:
            print(f"Official {driver} reference skipped ({setting} unset)", flush=True)
            continue

        root = Path(location).resolve()
        if driver == "Go":
            revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
            assert revision == GO_COMMIT, "Go reference checkout must match the spec"
            command = ["go", "run", str(HERE / "reference.go"), port]
        else:
            command = ["node", str(HERE / "reference.mjs"), port, str(root)]
        before = exchanges.copy()
        # Drivers may log authorization headers on failure. Keep only the stage and operation counts.
        proc = subprocess.run(command, cwd=root, timeout=120, capture_output=True)
        actual = exchanges - before
        assert proc.returncode == 0, f"Official {driver} client failed (exit {proc.returncode}, exchanges {actual})"
        expected = Counter(login=1, submitQuery=1, pollResult=2, renewSession=1, logout=1)
        if driver == "Node":
            expected.update(submitQuery=2, pollResult=1, cancelByQueryId=1, cancelByRequestId=1)
        assert actual == expected, (driver, actual)
        print(f"Official {driver} reference passed: {dict(actual)}", flush=True)

