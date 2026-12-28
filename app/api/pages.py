"""前端单页工作台 HTML 入口与服务健康检查接口。"""
from __future__ import annotations

import hashlib
import os

from fastapi import APIRouter, Request
from fastapi.responses import FileResponse, HTMLResponse, Response

from app import runtime as app_runtime

router = APIRouter()

_VERSIONED_ASSETS: tuple[str, ...] = (
    "app.js",
    "submissions.js",
    "appearance.js",
    "appearance.css",
    "workspace-ui.js",
    "workbench.js",
    "workbench.css",
    "agent.css",
    "favicon.svg",
    "favicon.ico",
)
_INDEX_CACHE: dict[str, object] = {"sig": None, "html": "", "etag": ""}


def _render_cached_index() -> tuple[str, str]:
    web_dir = app_runtime.WEB_DIR
    desktop_flag = os.environ.get("CREATORHUB_DESKTOP") == "1"
    index_path = web_dir / "index.html"
    mtimes: list[int] = [int(index_path.stat().st_mtime_ns)]
    asset_vers: list[tuple[str, int]] = []
    for asset in _VERSIONED_ASSETS:
        try:
            st = (web_dir / asset).stat()
            mtimes.append(int(st.st_mtime_ns))
            asset_vers.append((asset, int(st.st_mtime)))
        except OSError:
            mtimes.append(0)
    sig = (str(web_dir), desktop_flag, tuple(mtimes))
    if _INDEX_CACHE.get("sig") == sig:
        return str(_INDEX_CACHE["html"]), str(_INDEX_CACHE["etag"])

    html = index_path.read_text(encoding="utf-8")
    if desktop_flag:
        html = html.replace(
            'data-guide-base="https://3441293738.github.io/creatorhub/guide/"',
            'data-guide-base="/guide/"',
        )
    for asset, ver in asset_vers:
        html = html.replace(f"/static/{asset}", f"/static/{asset}?v={ver}")
    etag = f'W/"{hashlib.sha1(repr(sig).encode("utf-8")).hexdigest()[:16]}"'
    _INDEX_CACHE["sig"] = sig
    _INDEX_CACHE["html"] = html
    _INDEX_CACHE["etag"] = etag
    return html, etag


# ─────────── 前端 ───────────
@router.get("/", response_class=HTMLResponse)
def index(request: Request):
    html, etag = _render_cached_index()
    headers = {
        "Cache-Control": "no-cache, must-revalidate",
        "ETag": etag,
    }
    inm = request.headers.get("if-none-match", "")
    if etag and inm and etag in {item.strip() for item in inm.split(",")}:
        return Response(status_code=304, headers=headers)
    return HTMLResponse(html, headers=headers)


@router.get("/favicon.ico", include_in_schema=False)
def favicon_ico():
    path = app_runtime.WEB_DIR / "favicon.ico"
    if path.is_file():
        return FileResponse(path, media_type="image/x-icon")
    return Response(status_code=404)


@router.get("/favicon.svg", include_in_schema=False)
def favicon_svg():
    path = app_runtime.WEB_DIR / "favicon.svg"
    if path.is_file():
        return FileResponse(path, media_type="image/svg+xml")
    return Response(status_code=404)


@router.get("/health")
def health():
    return {"status": "ok"}
