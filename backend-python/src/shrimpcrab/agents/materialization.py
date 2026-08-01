"""Recoverable runtime configuration materialization for stateful Agent CLIs."""

from __future__ import annotations

import json
from pathlib import Path

from shrimpcrab.agents.adapters import ProviderRuntime


def materialize_openclaw_config(
    *,
    workspace: Path,
    invocation_id: str,
    provider: ProviderRuntime,
) -> Path:
    """Write an invocation-versioned config without replacing user-owned config."""
    safe_characters = frozenset("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_")
    if not invocation_id or set(invocation_id) - safe_characters:
        raise ValueError("invocation_id is not safe for a runtime filename")
    state_dir = provider.state_dir or workspace / ".openclaw"
    generated_dir = state_dir / "generated"
    generated_dir.mkdir(parents=True, exist_ok=True)
    config_path = generated_dir / f"{invocation_id}.json"
    document = {
        "agents": {
            "defaults": {
                "workspace": str(workspace),
                "model": {"primary": f"openclaw_proxy/{provider.model or 'default'}"},
            }
        },
        "tools": {"profile": "coding"},
        "models": {
            "mode": "merge",
            "providers": {
                "openclaw_proxy": {
                    "baseUrl": provider.base_url,
                    "apiKey": {
                        "source": "env",
                        "provider": "default",
                        "id": "OPENAI_API_KEY",
                    },
                    "models": [
                        {
                            "id": provider.model or "default",
                            "name": provider.model or "default",
                        }
                    ],
                }
            },
        },
    }
    config_path.write_text(
        json.dumps(document, sort_keys=True, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    return config_path
