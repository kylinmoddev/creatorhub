"""Resolve the usable Douyin publish channel from settings and authorization."""
from __future__ import annotations

from pathlib import Path
from typing import NamedTuple

from app.transport_matrix import resolve_transport

from .open_cli import read_account_cli_meta


class DouyinPublishAccess(NamedTuple):
    channel: str = ""
    reason: str = ""
    browser_fallback: bool = False


def resolve_douyin_publish_access(cfg, account, media_type: str,
                                  publish_action: str) -> DouyinPublishAccess:
    if not account or account.platform != "douyin" or account.status != "active":
        return DouyinPublishAccess(reason="抖音账号不存在或登录态已失效")
    if str(account.account_role or "hybrid").strip().lower() == "crawler":
        return DouyinPublishAccess(reason="仅采集账号不可发布")

    transport = resolve_transport(cfg, "douyin", "publish", account)
    mode = transport["effective_mode"]
    if mode == "unavailable":
        return DouyinPublishAccess(reason=transport["reason"])
    has_browser = bool(account.creator_storage_state or account.storage_state)
    cli_supports_media = media_type == "video" and publish_action == "publish"
    cli_enabled = bool(getattr(cfg.engine, "douyin_open_cli_use_for_publish", True))

    if mode == "cli" and not cli_supports_media:
        return DouyinPublishAccess(reason="抖音官方 CLI 仅支持视频直发，图文或平台草稿需要浏览器通道")
    if mode == "cli" and not cli_enabled:
        return DouyinPublishAccess(reason="请在设置中开启抖音官方 CLI 的视频发布功能")
    if mode in {"cli", "hybrid"} and cli_supports_media and cli_enabled:
        meta = read_account_cli_meta(Path(cfg.db_path).expanduser().resolve().parent, account.id)
        capabilities = meta.get("capabilities")
        authorized = (meta.get("logged_in") and not meta.get("token_expired")
                      and not meta.get("reauthorization_required")
                      and isinstance(capabilities, dict) and capabilities.get("publish"))
        if authorized:
            return DouyinPublishAccess(channel="cli", browser_fallback=(mode == "hybrid" and has_browser))
        if mode == "cli":
            return DouyinPublishAccess(reason="请重新授权抖音官方 CLI 并授予视频投稿权限")

    if has_browser and mode in {"browser", "hybrid"}:
        return DouyinPublishAccess(channel="browser")
    return DouyinPublishAccess(reason="请完成抖音创作中心登录，或为视频直发启用并授权官方 CLI")
