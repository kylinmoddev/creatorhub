"""Persistent webhook outbox with signed, concurrent, retryable delivery."""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import re
import time
from contextlib import nullcontext
from datetime import datetime
from fnmatch import fnmatchcase
from typing import Any
from weakref import WeakValueDictionary

from fastapi import HTTPException
from sqlmodel import select

from .db import get_session
from .models import WebhookEvent, WebhookSubscription

MASK = "********"
MAX_WEBHOOK_EVENTS = 500
_HEADER_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")
_RESERVED_HEADERS = {
    "host",
    "content-type",
    "content-length",
    "transfer-encoding",
    "connection",
    "accept-encoding",
}

WEBHOOK_EVENTS: tuple[dict[str, str], ...] = (
    {"key": "account.operation", "label": "账号执行日志", "group": "账号与风控", "desc": "账号操作记录、执行状态与风控信号"},
    {"key": "account.invalid", "label": "账号登录失效", "group": "账号与风控", "desc": "检测到账号登录态失效时触发"},
    {"key": "publish.completed", "label": "发布成功 / 存草稿", "group": "发布与作品", "desc": "作品发布完成或保存至平台草稿箱"},
    {"key": "publish.failed", "label": "发布失败 / 待核对", "group": "发布与作品", "desc": "发布失败或结果需人工核对"},
    {"key": "work.health_alert", "label": "作品异常 / 0播告警", "group": "发布与作品", "desc": "作品状态异常、违规或持续 0 播告警"},
    {"key": "work.growth_alert", "label": "作品增长预警", "group": "发布与作品", "desc": "作品播放量/点赞量达到设定阈值或出现增长激增"},
    {"key": "monitor.new_work", "label": "主页监控新作品", "group": "监控采集", "desc": "监控创作者主页发现新发布作品"},
    {"key": "monitor.new_comment", "label": "评论监控新评论", "group": "监控采集", "desc": "评论监控捕获到新评论"},
    {"key": "monitor.new_danmaku", "label": "弹幕监控新弹幕", "group": "监控采集", "desc": "弹幕监控捕获到新弹幕"},
    {"key": "group.members.changed", "label": "群成员变化", "group": "社群与直播", "desc": "群组快照检测到成员新增或退出"},
    {"key": "live.lead.created", "label": "新增直播线索", "group": "社群与直播", "desc": "直播间线索库新增意向线索"},
    {"key": "live.lead.updated", "label": "直播线索更新", "group": "社群与直播", "desc": "直播线索跟进状态发生变化"},
)

WEBHOOK_EVENT_LABELS: dict[str, str] = {
    **{item["key"]: item["label"] for item in WEBHOOK_EVENTS},
    "webhook.test": "连通性测试",
}


def parse_headers(raw: str | dict | None) -> dict[str, str]:
    if isinstance(raw, dict):
        data = raw
    else:
        try:
            data = json.loads(raw or "{}")
        except (TypeError, ValueError):
            return {}
    if not isinstance(data, dict):
        return {}
    result: dict[str, str] = {}
    for k, v in data.items():
        key = str(k or "").strip()
        val = str(v if v is not None else "").strip()
        if key and val:
            result[key] = val
    return result


def redact_headers(headers: dict[str, str]) -> dict[str, str]:
    return {k: MASK for k, v in headers.items() if k and v}


def merge_and_validate_headers(old: dict[str, str], submitted: dict[str, Any] | None) -> dict[str, str]:
    if submitted is None:
        return dict(old)
    if not isinstance(submitted, dict):
        raise HTTPException(422, "自定义请求头必须是 JSON 对象")
    if len(submitted) > 12:
        raise HTTPException(422, "自定义请求头最多配置 12 项")
    merged: dict[str, str] = {}
    old_by_lower = {k.lower(): (k, v) for k, v in old.items()}
    for raw_k, raw_v in submitted.items():
        key = str(raw_k or "").strip()
        if not key:
            continue
        low = key.lower()
        if low in _RESERVED_HEADERS or low.startswith("x-creatorhub-"):
            raise HTTPException(422, f"请求头「{key}」为系统保留字段，不允许覆盖")
        if not _HEADER_NAME_RE.match(key):
            raise HTTPException(422, f"请求头名称「{key}」包含非法字符")
        val = str(raw_v if raw_v is not None else "").strip()
        if "\r" in val or "\n" in val or len(val) > 1000:
            raise HTTPException(422, f"请求头「{key}」的值格式无效或过长")
        if val == MASK:
            if low in old_by_lower:
                merged[key] = old_by_lower[low][1]
            else:
                raise HTTPException(422, f"请求头「{key}」尚未配置，请填写真实值")
        elif val:
            merged[key] = val
    return merged


def normalize_timeout(value: Any, default: int = 10) -> int:
    try:
        num = int(value)
    except (TypeError, ValueError):
        return default
    return max(3, min(num, 30))


def _subscribed_patterns(raw_event_types: str | list | None) -> list[str]:
    if isinstance(raw_event_types, list):
        values = raw_event_types
    else:
        try:
            values = json.loads(raw_event_types or "[]")
        except (TypeError, ValueError):
            values = []
    if not isinstance(values, list):
        return []
    return [str(v or "").strip() for v in values if str(v or "").strip()]


def _subscribed(subscription: WebhookSubscription, event_type: str) -> bool:
    patterns = _subscribed_patterns(subscription.event_types)
    if not patterns:
        return False
    et = (event_type or "").strip()
    for pat in patterns:
        if pat == "*" or pat == et:
            return True
        if ("*" in pat or "?" in pat) and fnmatchcase(et, pat):
            return True
    return False


def _redact_webhook_text(text: str, secret: str, headers: dict[str, str]) -> str:
    result = str(text or "")
    hidden = [secret] if secret else []
    hidden.extend(v for v in headers.values() if v and len(v) >= 4)
    for token in sorted(set(hidden), key=len, reverse=True):
        result = result.replace(token, MASK)
    return result[:600]


def _prune_old_events(session) -> None:
    overflow = session.exec(
        select(WebhookEvent.id)
        .where(WebhookEvent.status.in_(["delivered", "skipped"]))
        .order_by(WebhookEvent.id.desc())
        .offset(MAX_WEBHOOK_EVENTS)
        .limit(100)
    ).all()
    if overflow:
        for old_id in overflow:
            stale = session.get(WebhookEvent, old_id)
            if stale is not None:
                session.delete(stale)
        session.commit()


_delivery_locks: WeakValueDictionary[int, asyncio.Lock] = WeakValueDictionary()


def emit_event(event_type: str, payload: dict, *, aggregate_type: str = "",
               aggregate_id: str = "", only_if_subscribed: bool = False, session=None) -> int:
    event_type = str(event_type or "").strip()
    if not event_type:
        return 0
    with (nullcontext(session) if session is not None else get_session()) as transaction:
        recipients = _snapshot_subscriptions(transaction, event_type)
        if only_if_subscribed and not recipients:
            return 0
        event = WebhookEvent(
            event_type=event_type,
            aggregate_type=str(aggregate_type or "").strip(),
            aggregate_id=str(aggregate_id or "").strip(),
            payload_json=json.dumps(payload or {}, ensure_ascii=False, separators=(",", ":")),
            target_subscriptions_json=json.dumps(recipients),
        )
        transaction.add(event)
        transaction.flush()
        event_id = int(event.id)
        if session is None:
            transaction.commit()
            _prune_old_events(transaction)
        return event_id


async def send_webhook_request(
    *,
    url: str,
    secret: str = "",
    custom_headers: dict[str, str] | None = None,
    timeout_seconds: int = 10,
    envelope: dict[str, Any],
    delivery_key: str = "",
) -> dict[str, Any]:
    import httpx

    headers_map = dict(custom_headers or {})
    body = json.dumps(envelope, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    signature = hmac.new(
        (secret or "").encode("utf-8"),
        body,
        hashlib.sha256,
    ).hexdigest()
    timestamp = str(int(time.time()))
    req_headers = {
        **headers_map,
        "content-type": "application/json; charset=utf-8",
        "user-agent": "CreatorHub-Webhook/1.0",
        "x-creatorhub-event": str(envelope.get("type") or ""),
        "x-creatorhub-delivery": str(envelope.get("id") or ""),
        "x-creatorhub-timestamp": timestamp,
        "x-creatorhub-signature-256": "sha256=" + signature,
    }
    if delivery_key:
        req_headers["x-creatorhub-idempotency-key"] = delivery_key
    started = time.perf_counter()
    try:
        async with httpx.AsyncClient(
            timeout=float(normalize_timeout(timeout_seconds)),
            follow_redirects=False,
            trust_env=False,
        ) as client:
            response = await client.post(url, content=body, headers=req_headers)
        latency_ms = max(1, int((time.perf_counter() - started) * 1000))
        preview = _redact_webhook_text((response.text or "").strip()[:240], secret, headers_map)
        if 200 <= response.status_code < 300:
            return {
                "ok": True,
                "status_code": response.status_code,
                "latency_ms": latency_ms,
                "error": "",
                "response_preview": preview,
            }
        return {
            "ok": False,
            "status_code": response.status_code,
            "latency_ms": latency_ms,
            "error": _redact_webhook_text(
                f"HTTP {response.status_code}" + (f" {preview}" if preview else ""),
                secret,
                headers_map,
            ),
            "response_preview": preview,
        }
    except Exception as exc:
        latency_ms = max(1, int((time.perf_counter() - started) * 1000))
        return {
            "ok": False,
            "status_code": 0,
            "latency_ms": latency_ms,
            "error": _redact_webhook_text(f"{type(exc).__name__}: {exc}", secret, headers_map),
            "response_preview": "",
        }


async def test_webhook_subscription(
    *,
    url: str,
    secret: str = "",
    custom_headers: dict[str, str] | None = None,
    timeout_seconds: int = 10,
    subscription_id: int | None = None,
    subscription_name: str = "",
    persist_health: bool = False,
) -> dict[str, Any]:
    now_iso = datetime.utcnow().isoformat() + "Z"
    envelope = {
        "id": 0,
        "type": "webhook.test",
        "aggregate_type": "webhook",
        "aggregate_id": str(subscription_id or "draft"),
        "created_at": now_iso,
        "data": {
            "message": "CreatorHub Webhook 连通性测试消息，收到且验签通过即配置正常 ✓",
            "subscription_name": subscription_name or "Webhook",
            "signed": bool(secret),
        },
    }
    res = await send_webhook_request(
        url=url,
        secret=secret,
        custom_headers=custom_headers,
        timeout_seconds=timeout_seconds,
        envelope=envelope,
    )
    if persist_health and subscription_id is not None:
        now = datetime.utcnow()
        with get_session() as session:
            sub = session.get(WebhookSubscription, subscription_id)
            if sub is not None:
                sub.last_status = "ok" if res["ok"] else "failed"
                sub.last_status_code = int(res["status_code"] or 0)
                sub.last_error = "" if res["ok"] else str(res["error"] or "")[:300]
                sub.last_sent_at = now
                session.add(sub)
                session.commit()
    return res


def _recipient_key(subscription: WebhookSubscription) -> str:
    destination = hashlib.sha256(subscription.url.encode()).hexdigest()
    return f"{subscription.id}:{subscription.created_at.isoformat()}:{destination}"


def _snapshot_subscriptions(session, event_type: str, *, unchanged_since: datetime | None = None) -> dict[int, str]:
    statement = select(WebhookSubscription).where(WebhookSubscription.enabled == True)
    if unchanged_since is not None:
        statement = statement.where(WebhookSubscription.created_at <= unchanged_since,
                                    WebhookSubscription.updated_at <= unchanged_since)
    rows = session.exec(statement)
    return {row.id: _recipient_key(row) for row in rows if _subscribed(row, event_type)}


async def dispatch_event(event_id: int) -> dict:
    lock = _delivery_locks.get(event_id)
    if lock is None:
        lock = _delivery_locks[event_id] = asyncio.Lock()
    if lock.locked():
        return {"ok": True, "event_id": event_id, "status": "dispatching"}
    async with lock:
        return await _deliver_event(event_id)


async def _deliver_event(event_id: int) -> dict:
    with get_session() as session:
        event = session.get(WebhookEvent, event_id)
        if event is None:
            return {"ok": False, "error": "事件不存在"}
        if event.status in ("delivered", "skipped"):
            return {"ok": True, "event_id": event_id, "status": event.status,
                    "subscriptions": event.delivered_count, "delivered": event.delivered_count,
                    "errors": []}
        try:
            saved = json.loads(event.delivered_subscriptions_json)
            if not isinstance(saved, list) or any(not isinstance(key, str) for key in saved):
                raise ValueError("invalid delivery receipts")
            receipts = set(saved)
            if len(receipts) != len(saved) or len(receipts) != event.delivered_count:
                raise ValueError("inconsistent delivery count")
        except (TypeError, ValueError):
            event.status = "uncertain"
            event.last_error = "投递回执损坏或与成功计数不符，请人工核对"
            session.add(event)
            session.commit()
            return {"ok": False, "event_id": event_id, "status": event.status, "error": event.last_error}
        if event.status == "uncertain" or (not event.target_subscriptions_json and
                (event.delivered_count or receipts)):
            event.status = "uncertain"
            event.last_error = "旧事件已有部分投递，无法确认原收件方，请人工核对"
            session.add(event)
            session.commit()
            return {"ok": False, "event_id": event_id, "status": "uncertain",
                    "error": event.last_error}
        if not event.target_subscriptions_json:
            event.target_subscriptions_json = json.dumps(_snapshot_subscriptions(
                session, event.event_type, unchanged_since=event.created_at))
        try:
            recipients = json.loads(event.target_subscriptions_json)
            if not isinstance(recipients, dict) or any(
                    not key.isdecimal() or not isinstance(value, str) for key, value in recipients.items()):
                raise ValueError("invalid recipients")
            if not receipts.issubset(recipients.values()):
                raise ValueError("unknown delivery receipt")
        except (TypeError, ValueError):
            event.status = "uncertain"
            event.last_error = "事件收件方记录无效，请人工核对"
            session.add(event)
            session.commit()
            return {"ok": False, "event_id": event_id, "status": "uncertain",
                    "error": event.last_error}
        try:
            payload = json.loads(event.payload_json or "{}")
        except (TypeError, ValueError):
            payload = {}
        envelope = {
            "id": event.id,
            "type": event.event_type,
            "aggregate_type": event.aggregate_type,
            "aggregate_id": event.aggregate_id,
            "created_at": event.created_at.isoformat() + "Z",
            "data": payload,
        }
        session.commit()

    errors: list[str] = []
    for subscription_id, sub_key in recipients.items():
        if sub_key in receipts:
            continue
        with get_session() as session:
            subscription = session.get(WebhookSubscription, int(subscription_id))
            if (subscription is None or not subscription.enabled
                    or not _subscribed(subscription, envelope["type"])
                    or _recipient_key(subscription) != sub_key):
                continue
        delivery_key = hashlib.sha256(
            f"{event_id}:{envelope['created_at']}:{sub_key}".encode("utf-8")).hexdigest()
        result = await send_webhook_request(
            url=subscription.url,
            secret=subscription.secret or "",
            custom_headers=parse_headers(subscription.headers_json),
            timeout_seconds=normalize_timeout(subscription.timeout_seconds),
            envelope=envelope,
            delivery_key=delivery_key,
        )
        if result["ok"]:
            receipts.add(sub_key)
        else:
            errors.append(f"{subscription.name or subscription.id}: {result['error']}")
        with get_session() as session:
            row = session.get(WebhookSubscription, int(subscription_id))
            if row is not None and _recipient_key(row) == sub_key:
                row.last_status = "ok" if result["ok"] else "failed"
                row.last_status_code = int(result["status_code"] or 0)
                row.last_error = "" if result["ok"] else str(result["error"] or "")[:300]
                row.last_sent_at = datetime.utcnow()
                session.add(row)
            if result["ok"]:
                event = session.get(WebhookEvent, event_id)
                if event is None:
                    return {"ok": False, "error": "事件已被删除"}
                event.delivered_subscriptions_json = json.dumps(sorted(receipts))
                event.delivered_count = len(receipts)
                session.add(event)
            session.commit()

    delivered = len(receipts)
    with get_session() as session:
        event = session.get(WebhookEvent, event_id)
        if event is None:
            session.commit()
            return {"ok": False, "error": "事件已被删除"}
        event.attempts += 1
        event.delivered_count = delivered
        event.last_error = "\n".join(errors)[-2000:]
        if not errors:
            event.status = "delivered" if delivered else "skipped"
            event.delivered_at = datetime.utcnow() if delivered else None
        elif delivered:
            event.status = "partial"
        else:
            event.status = "failed"
        session.add(event)
        session.commit()
        return {
            "ok": not errors,
            "event_id": event.id,
            "status": event.status,
            "subscriptions": len(recipients),
            "delivered": delivered,
            "errors": errors,
        }


async def dispatch_pending(limit: int = 20) -> list[dict]:
    with get_session() as session:
        ids = list(session.exec(
            select(WebhookEvent.id)
            .where(WebhookEvent.status.in_(["pending", "partial", "failed"]))
            .where(WebhookEvent.attempts < 5)
            .order_by(WebhookEvent.created_at)
            .limit(max(1, min(int(limit or 20), 100)))
        ).all())
    return [await dispatch_event(int(event_id)) for event_id in ids]
