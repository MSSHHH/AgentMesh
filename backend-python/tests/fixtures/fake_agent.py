"""Deterministic executable used by the Agent harness compatibility suite."""

from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path


def main() -> int:
    mode = sys.argv[1]
    if mode == "stream":
        sys.stdout.write("stdout-one\n")
        sys.stdout.flush()
        sys.stderr.write("stderr-one\n")
        sys.stderr.flush()
        secret = os.environ.get("FIXTURE_SECRET", "")
        for piece in (secret[:3], secret[3:]):
            sys.stdout.write(piece)
            sys.stdout.flush()
        sys.stdout.write("\n")
        sys.stdout.flush()
        return 0
    if mode == "failure":
        sys.stderr.write("fixture failed\n")
        sys.stderr.flush()
        return 7
    if mode == "large":
        sys.stdout.write("x" * int(sys.argv[2]) + "\n")
        sys.stdout.flush()
        return 0
    if mode == "hang":
        if "--descendant" in sys.argv:
            subprocess.Popen(
                [sys.executable, "-c", "import time; time.sleep(600)"],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        time.sleep(600)
        return 0
    if mode == "partial":
        output = Path(sys.argv[2])
        with output.open("a", encoding="utf-8") as handle:
            handle.write("durable-partial-effect\n")
        return 9
    raise ValueError(f"unsupported fixture mode: {mode}")


if __name__ == "__main__":
    raise SystemExit(main())
