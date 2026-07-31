"""Read-only profile asset compatibility routes."""

import html
import re
from pathlib import Path
from typing import Any

from fastapi import APIRouter, HTTPException, status
from fastapi.responses import FileResponse, Response

_PROFILE_NAME = re.compile(r"^[A-Za-z0-9._-]+\.(?:png|jpe?g)$", re.IGNORECASE)


def create_profile_router(repository_root: Path) -> APIRouter:
    router = APIRouter(prefix="/api/profile", tags=["profile"])
    roots = (
        repository_root / "claw_profile",
        repository_root / "next-lobster-platform" / "public" / "claw_profile",
        repository_root / "backend" / "data" / "claw_profile",
    )

    @router.get("")
    async def list_profiles() -> dict[str, Any]:
        names = sorted(
            {
                path.name
                for root in roots
                if root.is_dir()
                for path in root.iterdir()
                if path.is_file() and _PROFILE_NAME.fullmatch(path.name)
            }
        )
        return {
            "files": [
                {
                    "filename": name,
                    "label": Path(name).stem,
                    "url": f"/api/profile/{name}",
                }
                for name in names
            ]
        }

    @router.get("/default/{profile_type}")
    async def default_profile(profile_type: str) -> Response:
        safe_type = html.escape(profile_type[:32])
        colors = ("#3b82f6", "#8b5cf6", "#ec4899", "#f59e0b", "#10b981")
        color = colors[sum(map(ord, profile_type)) % len(colors)]
        label = html.escape(profile_type[:2].upper())
        svg = (
            '<svg width="200" height="200" xmlns="http://www.w3.org/2000/svg">'
            f'<rect width="200" height="200" fill="{color}"/>'
            '<circle cx="100" cy="70" r="40" fill="white" opacity="0.9"/>'
            '<text x="100" y="150" font-family="Arial" font-size="24" '
            f'fill="white" text-anchor="middle" aria-label="{safe_type}">{label}</text>'
            "</svg>"
        )
        return Response(
            svg,
            media_type="image/svg+xml",
            headers={"Cache-Control": "public, max-age=86400"},
        )

    @router.get("/{filename}")
    async def profile(filename: str) -> FileResponse:
        if not _PROFILE_NAME.fullmatch(filename):
            raise HTTPException(status.HTTP_400_BAD_REQUEST, "无效的文件名")
        for root in roots:
            candidate = root / filename
            if (
                candidate.is_file()
                and not candidate.is_symlink()
                and candidate.parent.resolve() == root.resolve()
            ):
                return FileResponse(
                    candidate,
                    media_type=(
                        "image/jpeg"
                        if candidate.suffix.lower() in {".jpg", ".jpeg"}
                        else "image/png"
                    ),
                    headers={"Cache-Control": "public, max-age=86400"},
                )
        raise HTTPException(status.HTTP_404_NOT_FOUND, "图片不存在")

    return router
