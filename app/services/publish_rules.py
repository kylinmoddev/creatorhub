"""Local publishing capabilities shared by authoring, preflight and enqueue."""
from __future__ import annotations

VISIBILITIES = {
    "youtube": ("public", "unlisted", "private"),
    **dict.fromkeys(("xhs", "rednote", "bilibili"), ("public", "private")),
    **dict.fromkeys(("douyin", "kuaishou", "tiktok", "facebook"), ("public", "friends", "private")),
    **dict.fromkeys(("twitter", "instagram", "shipinhao"), ("public",)),
}


def uses_default_visibility(platform, options):
    if platform != "facebook":
        return len(VISIBILITIES.get(platform, ())) == 1
    fb = (getattr(options, "fb_options", None) if options else None) or {}
    return (str(fb.get("target_type") or "profile").strip().lower() != "profile"
            or bool(fb.get("page_id") or fb.get("group_url")))


def resolve_visibility(
    platform: str,
    visibility: str | None,
    options=None,
    *,
    explicit_visibility: bool = True,
    default: str = "public",
) -> str:
    allowed = VISIBILITIES.get(platform, ("public",))
    nested = None
    if options is not None:
        if platform == "youtube":
            yt = getattr(options, "yt_options", None) or {}
            nested = "private" if yt.get("publish_as_private") else yt.get("visibility")
        elif platform == "facebook":
            fb = getattr(options, "fb_options", None) or {}
            nested = fb.get("privacy")
            if nested in ("only_me", "self"):
                nested = "private"
        elif platform == "bilibili":
            bili = getattr(options, "bili_options", None) or {}
            if bili.get("is_only_self"):
                nested = "private"
    if nested is not None and nested not in allowed:
        raise ValueError(f"{platform} 不支持所选可见范围，请按平台单独选择")
    req_vis = visibility if explicit_visibility else None
    if req_vis is not None and req_vis not in allowed:
        raise ValueError(f"{platform} 不支持所选可见范围，请按平台单独选择")
    if req_vis is not None and nested is not None and req_vis != nested:
        raise ValueError(f"{platform} 扩展参数与确认卡的可见范围冲突，请仅通过 visibility 设置")
    selected = req_vis if req_vis is not None else (nested if nested is not None else default)
    if selected not in allowed:
        raise ValueError(f"{platform} 不支持所选可见范围，请按平台单独选择")
    if platform == "facebook" and options is not None and uses_default_visibility(platform, options) and selected != "public":
        raise ValueError("Facebook 仅个人动态支持单独设置可见范围，其他目标沿用平台设置")
    return selected


def check_visibility(platform, visibility, options):
    return resolve_visibility(platform, visibility, options, explicit_visibility=True)
