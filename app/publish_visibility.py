"""Resolve platform audience settings before a task can be submitted."""
from __future__ import annotations

from collections.abc import Mapping


def validate_visibility(platform: str, visibility: str) -> str:
    allowed = {
        "youtube": ("public", "unlisted", "private"),
        "bilibili": ("public", "private"),
        "xhs": ("public", "private"),
        "twitter": ("public",),
        "instagram": ("public",),
        "shipinhao": ("public",),
    }.get(platform, ("public", "friends", "private"))
    if visibility not in allowed:
        raise ValueError(f"{platform} 可见范围无效，可选值：{', '.join(allowed)}")
    return visibility


def youtube_visibility(options: Mapping, visibility: str | None, default: str = "public") -> str:
    legacy = "private" if options.get("publish_as_private") else options.get("visibility")
    if legacy is not None:
        validate_visibility("youtube", legacy)
    if visibility is not None and legacy is not None and visibility != legacy:
        raise ValueError("YouTube 可见范围与扩展参数冲突，请确认最终发布权限")
    selected = visibility if visibility is not None else legacy
    return validate_visibility("youtube", default if selected is None else selected)


def facebook_visibility(visibility: str | None, options: Mapping, default: str = "public") -> str:
    audience = options.get("privacy")
    if audience in ("only_me", "self"):
        audience = "private"
    if visibility is not None and audience is not None and visibility != audience:
        raise ValueError("Facebook 可见范围与扩展参数冲突，请确认最终发布权限")
    selected = visibility if visibility is not None else audience
    selected = validate_visibility("facebook", default if selected is None else selected)
    if selected != "public" and (
            options.get("target_type", "profile") != "profile"
            or options.get("group_url") or options.get("page_id")):
        raise ValueError("仅 Facebook 个人主页可指定好友或仅自己可见")
    return selected
