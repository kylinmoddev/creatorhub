"""总览统计、工作台聚合视图、聚合私信收件箱与浏览器会话网格接口。"""
from __future__ import annotations

from datetime import datetime
import json
import time
from typing import Any

from fastapi import APIRouter, HTTPException
from sqlalchemy import func
from sqlmodel import select

from app import runtime as app_runtime
from app.db import get_db_change_seq, get_session
from app.models import (
    AccountActionTask,
    AccountOperationLog,
    AccountWork,
    CommentRecord,
    CommentRule,
    CommentTask,
    CommentWatch,
    ContentRecord,
    DanmakuWatch,
    DmConversation,
    DouyinAccount,
    FeedCollectionTask,
    FollowEdge,
    KeywordCollectionJob,
    MonitorTarget,
    PublishTask,
    WorkGrowthWatch,
)
from app.services import login_sessions as login_sessions_service
from app.services import metadata as metadata_service

router = APIRouter()

_NAV_BADGES_CACHE: dict[str, tuple[tuple[Any, ...], float, dict[str, Any]]] = {}


@router.get("/api/overview/summary")
def overview_summary(platform: str = "douyin"):
    if platform not in {"douyin", "xhs", "rednote", "kuaishou", "shipinhao", "tiktok", "bilibili", "instagram", "twitter", "facebook", "youtube"}:
        raise HTTPException(422, "平台类型无效")
    with get_session() as session:
        def count(model, *conditions):
            return int(session.exec(select(func.count()).select_from(model).where(
                model.platform == platform, *conditions)).one())
        return {
            "platform": platform,
            "accounts": count(DouyinAccount),
            "monitors": count(MonitorTarget, MonitorTarget.enabled == True),  # noqa:E712
            "downloaded": count(ContentRecord, ContentRecord.download_status == "done"),
            "comments": count(CommentRecord),
        }


@router.get("/api/nav-badges")
def nav_badges(platform: str = "all"):
    """一次查询返回左侧导航全部角标计数；基于 db_change_seq 实现无变更时 O(1) 零查库命中。"""
    from app.api import risk_control as risk_control_api
    from app.api import task_queue as task_queue_api

    pf = str(platform or "all").strip().lower()
    valid_pfs = {
        "douyin", "xhs", "rednote", "kuaishou", "shipinhao",
        "tiktok", "bilibili", "instagram", "twitter", "facebook", "youtube",
    }
    if pf in ("", "all"):
        pf = ""
    elif pf not in valid_pfs:
        raise HTTPException(422, "平台类型无效")

    cache_key = pf or "all"
    rc = getattr(app_runtime.cfg, "risk_control", None)
    rc_sig = (bool(getattr(rc, "enabled", False)), bool(getattr(rc, "cooldown_enabled", True)))
    sig = (get_db_change_seq(), rc_sig)
    now_mono = time.monotonic()
    cached = _NAV_BADGES_CACHE.get(cache_key)
    if cached and cached[0] == sig and (now_mono - cached[1]) < 15.0:
        return cached[2]

    with get_session() as session:
        def _cnt(model, *conds) -> int:
            return int(session.exec(select(func.count()).select_from(model).where(*conds)).one() or 0)

        pf_cond = (lambda m: (m.platform == pf,)) if pf else (lambda m: ())

        accounts_cnt = _cnt(DouyinAccount, *pf_cond(DouyinAccount))
        feed_active = _cnt(FeedCollectionTask, *pf_cond(FeedCollectionTask), FeedCollectionTask.enabled == True)  # noqa: E712
        feed_total = _cnt(FeedCollectionTask, *pf_cond(FeedCollectionTask))
        growth_active = _cnt(WorkGrowthWatch, *pf_cond(WorkGrowthWatch), WorkGrowthWatch.enabled == True)  # noqa: E712
        growth_total = _cnt(WorkGrowthWatch, *pf_cond(WorkGrowthWatch))
        publish_cnt = _cnt(PublishTask, *pf_cond(PublishTask))

        if pf:
            monitors_cnt = _cnt(MonitorTarget, MonitorTarget.platform == pf)
            col_active = _cnt(
                KeywordCollectionJob,
                KeywordCollectionJob.platform == pf,
                KeywordCollectionJob.status.in_(["pending", "running"]),
            )
            col_total = _cnt(KeywordCollectionJob, KeywordCollectionJob.platform == pf)
            collections_cnt = col_active or col_total
            watches_cnt = _cnt(CommentWatch, CommentWatch.platform == pf)
            danmaku_cnt = _cnt(DanmakuWatch, DanmakuWatch.platform == pf) if pf in ("douyin", "bilibili") else 0
            autocomment_cnt = _cnt(CommentRule, CommentRule.platform == pf)
        else:
            monitors_cnt = 0
            collections_cnt = 0
            watches_cnt = 0
            danmaku_cnt = 0
            autocomment_cnt = 0

    q_res = task_queue_api.compute_task_queue_summary(platform=pf or "all")
    r_res = risk_control_api.compute_risk_control_summary(platform=pf or None)

    payload = {
        "platform": pf or "all",
        "accounts": accounts_cnt,
        "feed": feed_active or feed_total,
        "monitors": monitors_cnt,
        "collections": collections_cnt,
        "watches": watches_cnt,
        "danmaku": danmaku_cnt,
        "growth": growth_active or growth_total,
        "publish": publish_cnt,
        "autocomment": autocomment_cnt,
        "queue": int((q_res.get("summary") or {}).get("active") or 0),
        "risk": int(r_res.get("abnormal") or 0),
    }
    _NAV_BADGES_CACHE[cache_key] = (sig, now_mono, payload)
    return payload


# ─────────── 本账号管理:计数汇总(账号管理面板徽章,纯查库不触发抓取)───────────
@router.get("/api/hub/summary")
def hub_summary(account_id: int):
    with get_session() as s:
        def _n(model, *conds) -> int:
            return int(s.exec(select(func.count()).select_from(model).where(*conds)).one() or 0)
        works_cnt = _n(AccountWork, AccountWork.account_id == account_id)
        follow_counts = {
            direction: int(cnt or 0)
            for direction, cnt in s.exec(
                select(FollowEdge.direction, func.count(FollowEdge.id))
                .where(FollowEdge.account_id == account_id)
                .group_by(FollowEdge.direction)
            ).all()
        }
        return {
            "works": works_cnt,
            "following": follow_counts.get("following", 0),
            "fans": follow_counts.get("fan", 0),
            "dm": _n(DmConversation, DmConversation.account_id == account_id),
            "stats": works_cnt,
        }


# ─────────── 统一运营工作台 / 事件中心 ───────────
@router.get("/api/account-operations")
def list_account_operations(account_id: int | None = None,
                            platform: str = "", task_type: str = "",
                            limit: int = 200):
    limit = max(1, min(int(limit or 200), 1000))
    with get_session() as session:
        stmt = select(AccountOperationLog)
        if account_id is not None:
            stmt = stmt.where(AccountOperationLog.account_id == account_id)
        if platform:
            stmt = stmt.where(AccountOperationLog.platform == platform)
        if task_type:
            stmt = stmt.where(AccountOperationLog.task_type == task_type)
        rows = session.exec(stmt.order_by(
            AccountOperationLog.created_at.desc()).limit(limit)).all()
    return [{
        "id": row.id, "platform": row.platform, "account_id": row.account_id,
        "task_type": row.task_type, "task_id": row.task_id,
        "action": row.action, "target": row.target, "channel": row.channel,
        "status": row.status, "risk_signal": row.risk_signal,
        "detail": row.detail, "duration_ms": row.duration_ms,
        "created_at": metadata_service._queue_iso(row.created_at),
    } for row in rows]


@router.get("/api/accounts/workbench")
def accounts_workbench(platform: str = ""):
    now_utc = datetime.utcnow()
    with get_session() as session:
        stmt = select(DouyinAccount)
        if platform:
            stmt = stmt.where(DouyinAccount.platform == platform)
        accounts = session.exec(stmt.order_by(DouyinAccount.id)).all()
        account_ids = [account.id for account in accounts if account.id is not None]
        rollups = {account_id: {
            "total": 0, "pending": 0, "running": 0,
            "blocked": 0, "failed": 0} for account_id in account_ids}
        if account_ids:
            task_specs = (
                (KeywordCollectionJob, {"pending"}, {"running"}),
                (PublishTask, {"draft", "pending"}, {"publishing"}),
                (CommentTask, {"draft", "pending"}, {"doing"}),
                (AccountActionTask, {"draft", "pending"}, {"doing"}),
            )
            for model, pending_states, running_states in task_specs:
                stmt = select(model).where(
                    model.account_id.in_(account_ids),
                    model.status.in_(list(pending_states | running_states | metadata_service._QUEUE_FAILED)))
                if hasattr(model, "archived"):
                    stmt = stmt.where(model.archived == False)  # noqa: E712
                rows = session.exec(stmt).all()
                for row in rows:
                    value = rollups.get(row.account_id)
                    if value is None:
                        continue
                    value["total"] += 1
                    if row.status in metadata_service._QUEUE_FAILED:
                        value["failed"] += 1
                    elif (getattr(row, "blocked_reason", "")
                          or (getattr(row, "next_allowed_at", None)
                              and row.next_allowed_at > now_utc)):
                        value["blocked"] += 1
                    elif row.status in running_states:
                        value["running"] += 1
                    else:
                        value["pending"] += 1
        latest: dict[int, AccountOperationLog] = {}
        if account_ids:
            for row in session.exec(
                select(AccountOperationLog)
                .where(AccountOperationLog.account_id.in_(account_ids))
                .order_by(AccountOperationLog.created_at.desc())
                .limit(2000)
            ).all():
                latest.setdefault(row.account_id, row)
        unread = {
            int(aid): int(total or 0)
            for aid, total in (
                session.exec(
                    select(DmConversation.account_id, func.sum(DmConversation.unread_count))
                    .where(DmConversation.account_id.in_(account_ids), DmConversation.unread_count > 0)
                    .group_by(DmConversation.account_id)
                ).all()
                if account_ids
                else []
            )
        }
    open_ids = set(login_sessions_service._active_open_browser_account_ids())
    return [{
        "account_id": account.id, "platform": account.platform,
        "nickname": account.nickname, "avatar": account.avatar,
        "status": account.status, "proxy_status": account.proxy_status,
        "browser_open": account.id in open_ids,
        "unread_dm": unread.get(account.id, 0),
        "tasks": rollups.get(account.id, {
            "total": 0, "pending": 0, "running": 0, "blocked": 0, "failed": 0}),
        "last_operation": ({
            "action": latest[account.id].action,
            "status": latest[account.id].status,
            "detail": latest[account.id].detail,
            "created_at": metadata_service._queue_iso(latest[account.id].created_at),
        } if account.id in latest else None),
    } for account in accounts]


@router.get("/api/dm/inbox")
def aggregate_dm_inbox(platform: str = "", unread_only: bool = False,
                       limit: int = 200):
    with get_session() as session:
        stmt = select(DmConversation)
        if platform:
            stmt = stmt.where(DmConversation.platform == platform)
        if unread_only:
            stmt = stmt.where(DmConversation.unread_count > 0)
        rows = session.exec(stmt.order_by(
            DmConversation.last_time.desc()).limit(max(1, min(limit, 1000)))).all()
        accounts = {row.id: row for row in session.exec(select(DouyinAccount)).all()}
    items = []
    for row in rows:
        try:
            raw = json.loads(row.raw_json or "{}")
        except (TypeError, ValueError):
            raw = {}
        account = accounts.get(row.account_id)
        items.append({
            "id": row.id, "platform": row.platform, "account_id": row.account_id,
            "account_name": account.nickname if account else "",
            "conv_id": row.conv_id, "peer_uid": row.peer_uid,
            "peer_nickname": row.peer_nickname, "peer_avatar": row.peer_avatar,
            "last_text": row.last_text, "last_time": row.last_time,
            "unread_count": row.unread_count,
            "group_chat": bool(raw.get("group_chat") or raw.get("conversation_type") == "group"),
        })
    return {"items": items, "unread": sum(item["unread_count"] for item in items)}


@router.get("/api/browser-grid")
def browser_grid():
    open_ids = set(login_sessions_service._active_open_browser_account_ids())
    with get_session() as session:
        accounts = session.exec(select(DouyinAccount).order_by(DouyinAccount.id)).all()
        running = {row.account_id for row in session.exec(select(KeywordCollectionJob).where(
            KeywordCollectionJob.status == "running")).all()}
    return [{"account_id": row.id, "platform": row.platform,
             "nickname": row.nickname, "avatar": row.avatar,
             "account_status": row.status, "proxy_status": row.proxy_status,
             "browser_status": ("open" if row.id in open_ids else
                                "worker" if row.id in running else "closed"),
             "open_url": f"/api/accounts/{row.id}/open-browser"} for row in accounts]
