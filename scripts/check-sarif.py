"""Fail the producing job on findings or incomplete SARIF 2.1.0 analysis."""

import json
import sys
from pathlib import Path


def check_run(run: dict, expected: str) -> None:
    if run["tool"]["driver"]["name"].lower().split()[0] != expected:
        raise ValueError("unexpected producer")
    if run["results"] != []:
        raise ValueError("findings or invalid results")
    invocations = run["invocations"]
    if not isinstance(invocations, list) or not invocations:
        raise ValueError("missing invocation")
    for invocation in invocations:
        if invocation["executionSuccessful"] is not True:
            raise ValueError("failed invocation")
        for field in ("toolExecutionNotifications", "toolConfigurationNotifications"):
            notices = invocation.get(field, [])
            if not isinstance(notices, list) or any(
                not isinstance(item, dict) or item.get("level", "warning") not in
                ("none", "note", "warning") for item in notices
            ):
                raise ValueError(f"error or invalid entry in {field}")


def check_report(path: Path, expected: str) -> None:
    data = json.loads(path.read_bytes())
    runs = data["runs"]
    if data["version"] != "2.1.0" or not isinstance(runs, list) or not runs:
        raise ValueError("missing runs or unsupported report version")
    for run in runs:
        check_run(run, expected)


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[1] not in ("semgrep", "zizmor"):
        sys.exit("usage: check-sarif.py {semgrep|zizmor} REPORT")
    try:
        check_report(Path(sys.argv[2]), sys.argv[1])
    except (OSError, ValueError, LookupError, TypeError, AttributeError) as error:
        sys.exit(f"{sys.argv[1]} SARIF rejected: {error}")
