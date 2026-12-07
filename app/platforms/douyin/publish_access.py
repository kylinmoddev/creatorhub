"""Resolve browser publishing authorization for Douyin queue entry points."""
from __future__ import annotations

from typing import NamedTuple


class DouyinPublishAccess(NamedTuple):
    channel: str = ""
    reason: str = ""


def resolve_douyin_publish_access(account) -> DouyinPublishAccess:
    if not account or account.platform != "douyin" or account.status != "active":
        return DouyinPublishAccess(reason="抖音账号不存在或登录态已失效")
    if str(account.account_role or "hybrid").strip().lower() == "crawler":
        return DouyinPublishAccess(reason="仅采集账号不可发布")
    if not (account.creator_storage_state or account.storage_state):
        return DouyinPublishAccess(reason="请完成抖音创作中心登录")
    return DouyinPublishAccess(channel="browser")
