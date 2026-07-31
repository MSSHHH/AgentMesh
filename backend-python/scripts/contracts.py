#!/usr/bin/env python3
"""Generate or verify reviewed product contract artifacts."""

from __future__ import annotations

import argparse
from pathlib import Path

from shrimpcrab.api.schema_generation import (
    generate_contract_artifacts,
    verify_contract_artifacts,
)

BACKEND_ROOT = Path(__file__).resolve().parents[1]
PROJECT_ROOT = BACKEND_ROOT.parent
OUTPUT_ROOT = BACKEND_ROOT / "generated/contracts"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("generate", "verify"))
    arguments = parser.parse_args()
    if arguments.action == "generate":
        generate_contract_artifacts(PROJECT_ROOT, OUTPUT_ROOT)
    else:
        verify_contract_artifacts(PROJECT_ROOT, OUTPUT_ROOT)


if __name__ == "__main__":
    main()
