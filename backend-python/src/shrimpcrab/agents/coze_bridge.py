"""Minimal Coze subprocess bridge with secrets accepted only through environment."""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from urllib.parse import urlsplit


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--message", required=True)
    args = parser.parse_args()
    token = os.environ.get("COZE_API_KEY")
    base_url = os.environ.get("COZE_BASE_URL")
    if not token or not base_url:
        sys.stderr.write("Coze provider configuration is unavailable\n")
        return 2
    if urlsplit(base_url).scheme not in {"http", "https"}:
        sys.stderr.write("Coze base URL must use HTTP or HTTPS\n")
        return 2
    request = urllib.request.Request(  # noqa: S310 - scheme is allowlisted above.
        base_url.rstrip("/") + "/v1/chat",
        data=json.dumps({"message": args.message}).encode(),
        headers={
            "Authorization": "Bearer " + token,
            "Content-Type": "application/json",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(  # noqa: S310 - request URL was validated above.
            request, timeout=120
        ) as response:
            sys.stdout.buffer.write(response.read())
        return 0
    except (urllib.error.URLError, TimeoutError) as exc:
        sys.stderr.write(f"Coze request failed: {type(exc).__name__}\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
