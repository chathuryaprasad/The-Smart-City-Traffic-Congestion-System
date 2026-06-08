
from __future__ import annotations

import json
import sys
from typing import Any, Dict, List, Optional, Union


JsonValue = Union[Dict[str, Any], List[Any]]


def read_message() -> Optional[JsonValue]:
    """Read one JSON message (terminated by 'end').

    Returns None on EOF.
    """

    lines: list[str] = []
    while True:
        line = sys.stdin.readline()
        if line == "":
            return None
        line = line.rstrip("\n")
        if line == "end":
            break
        lines.append(line)

    raw = "\n".join(lines).strip()
    if not raw:
        return None
    return json.loads(raw)


def write_message(obj: Dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.write("end\n")
    sys.stdout.flush()


def write_sync() -> None:
    write_message({"command": "sync"})


def write_log(msg: str) -> None:
    write_message({"command": "log", "msg": msg})
