"""Resolve browser publishing authorization for Douyin queue entry points."""
from __future__ import annotations

from typing import NamedTuple

from app.transport_matrix import resolve_transport


class DouyinPublishAccess(NamedTuple):
    channel: str = ""
    reason: str = ""


def resolve_douyin_publish_access(cfg, account) -> DouyinPublishAccess:
    if not account or account.platform != "douyin" or account.status != "active":
        return DouyinPublishAccess(reason="抖音账号不存在或登录态已失效")
    if str(account.account_role or "hybrid").strip().lower() == "crawler":
        return DouyinPublishAccess(reason="仅采集账号不可发布")
    transport = resolve_transport(cfg, "douyin", "publish", account)
    if transport["effective_mode"] == "unavailable":
        return DouyinPublishAccess(reason=transport["reason"])
    if not (account.creator_storage_state or account.storage_state):
        return DouyinPublishAccess(reason="请完成抖音创作中心登录")
    return DouyinPublishAccess(channel=transport["effective_mode"])
