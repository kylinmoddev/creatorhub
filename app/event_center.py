"""Persistent webhook outbox with signed, retryable delivery."""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
from contextlib import nullcontext
from datetime import datetime
from weakref import WeakValueDictionary

from sqlmodel import select

from .db import get_session
from .models import WebhookEvent, WebhookSubscription

_delivery_locks: WeakValueDictionary[int, asyncio.Lock] = WeakValueDictionary()


def emit_event(event_type: str, payload: dict, *, aggregate_type: str = "",
               aggregate_id: str = "", session=None) -> int:
    with (nullcontext(session) if session is not None else get_session()) as transaction:
        event_type = str(event_type or "").strip()
        event = WebhookEvent(
            event_type=event_type,
            aggregate_type=str(aggregate_type or "").strip(),
            aggregate_id=str(aggregate_id or "").strip(),
            payload_json=json.dumps(payload or {}, ensure_ascii=False, separators=(",", ":")),
            target_subscriptions_json=json.dumps(_snapshot_subscriptions(transaction, event_type)),
        )
        transaction.add(event)
        transaction.flush()
        if session is None:
            transaction.commit()
        return int(event.id)


def _subscribed(subscription: WebhookSubscription, event_type: str) -> bool:
    try:
        values = json.loads(subscription.event_types or "[]")
    except (TypeError, ValueError):
        values = []
    return isinstance(values, list) and ("*" in values or event_type in values)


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
    import httpx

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
        body = json.dumps(envelope, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        session.commit()

    delivered = 0
    errors: list[str] = []
    async with httpx.AsyncClient(timeout=10.0, follow_redirects=False, trust_env=False) as client:
        for subscription_id, sub_key in recipients.items():
            if sub_key in receipts:
                delivered += 1
                continue
            with get_session() as session:
                subscription = session.get(WebhookSubscription, int(subscription_id))
                if (subscription is None or not subscription.enabled
                        or not _subscribed(subscription, envelope["type"])
                        or _recipient_key(subscription) != sub_key):
                    continue
            signature = hmac.new(
                (subscription.secret or "").encode("utf-8"), body,
                hashlib.sha256).hexdigest()
            delivery_key = hashlib.sha256(
                f"{event_id}:{envelope['created_at']}:{sub_key}".encode("utf-8")).hexdigest()
            try:
                response = await client.post(
                    subscription.url, content=body,
                    headers={
                        "content-type": "application/json",
                        "x-creatorhub-event": envelope["type"],
                        "x-creatorhub-delivery": str(event_id),
                        "x-creatorhub-idempotency-key": delivery_key,
                        "x-creatorhub-signature-256": "sha256=" + signature,
                    })
                response.raise_for_status()
            except (httpx.HTTPError, httpx.InvalidURL) as exc:
                errors.append(f"{subscription.name or subscription.id}: {type(exc).__name__}")
                continue

            delivered += 1
            receipts.add(sub_key)
            with get_session() as session:
                row = session.get(WebhookEvent, event_id)
                if row is None:
                    return {"ok": False, "error": "事件已被删除"}
                row.delivered_subscriptions_json = json.dumps(sorted(receipts))
                row.delivered_count = len(receipts)
                session.add(row)
                session.commit()

    with get_session() as session:
        event = session.get(WebhookEvent, event_id)
        if event is None:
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
