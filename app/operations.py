"""Account-level operation journal shared by API and background workers."""
from __future__ import annotations

from datetime import datetime, timedelta
import logging

from sqlalchemy import delete, func
from sqlmodel import select

from .db import get_session
from .event_center import emit_event
from .models import AccountOperationLog, NotificationDeliveryLog, PublishTask

_op_log = logging.getLogger("creatorhub.operation")


def record_account_operation(*, platform: str, account_id: int,
                             task_type: str, task_id, action: str,
                             status: str, target: str = "", channel: str = "",
                             risk_signal: str = "", detail: str = "",
                             duration_ms: int = 0) -> int:
    with get_session() as session:
        row = AccountOperationLog(
            platform=platform, account_id=account_id,
            task_type=task_type, task_id=str(task_id or ""), action=action,
            target=str(target or "")[:500], channel=str(channel or "")[:100],
            status=status, risk_signal=str(risk_signal or "")[:160],
            detail=str(detail or "")[:3000], duration_ms=max(0, int(duration_ms or 0)),
        )
        session.add(row)
        session.flush()
        row_id = int(row.id)
        emit_event(
            "account.operation",
            {"operation_id": row_id, "platform": platform, "account_id": account_id,
             "task_type": task_type, "task_id": str(task_id or ""), "action": action,
             "status": status, "target": str(target or ""),
             "risk_signal": str(risk_signal or ""), "detail": str(detail or "")},
            aggregate_type="account", aggregate_id=str(account_id), session=session,
        )
        session.commit()
    if status in {"failed", "error", "blocked", "uncertain"}:
        _op_log.warning(
            "操作异常 [%s/%s] 账号#%s 任务=%s 通道=%s 状态=%s%s%s",
            platform,
            task_type,
            account_id,
            task_id or "-",
            channel or "-",
            status,
            f" 信号={risk_signal}" if risk_signal else "",
            f" | {str(detail)[:240]}" if detail else "",
        )
    return row_id


def prune_operation_logs(
    *,
    retention_days: int = 30,
    max_rows: int = 10000,
    archived_publish_days: int = 90,
    now: datetime | None = None,
) -> dict[str, int]:
    """定期裁剪超期操作流水、通知投递日志及脱离风控统计窗口的历史已归档发布记录。

    注：CommentTask(archived=True) 承担自动评论规则的永久防重职责，严禁在此自动物理删除。
    """
    ref_now = now or datetime.utcnow()
    op_cutoff = ref_now - timedelta(days=max(1, int(retention_days)))
    pub_cutoff = ref_now - timedelta(days=max(7, int(archived_publish_days)))
    cap = max(200, int(max_rows))

    removed_ops = 0
    removed_notifs = 0
    removed_archived_pub = 0

    with get_session() as session:
        res_age = session.execute(
            delete(AccountOperationLog).where(AccountOperationLog.created_at < op_cutoff)
        )
        removed_ops += int(res_age.rowcount or 0)
        boundary_id = session.exec(
            select(AccountOperationLog.id)
            .order_by(AccountOperationLog.id.desc())
            .offset(cap)
            .limit(1)
        ).first()
        if boundary_id is not None:
            res_cap = session.execute(
                delete(AccountOperationLog).where(AccountOperationLog.id <= int(boundary_id))
            )
            removed_ops += int(res_cap.rowcount or 0)

        res_notif_age = session.execute(
            delete(NotificationDeliveryLog).where(NotificationDeliveryLog.created_at < pub_cutoff)
        )
        removed_notifs += int(res_notif_age.rowcount or 0)
        notif_boundary = session.exec(
            select(NotificationDeliveryLog.id)
            .order_by(NotificationDeliveryLog.id.desc())
            .offset(cap)
            .limit(1)
        ).first()
        if notif_boundary is not None:
            res_notif_cap = session.execute(
                delete(NotificationDeliveryLog).where(NotificationDeliveryLog.id <= int(notif_boundary))
            )
            removed_notifs += int(res_notif_cap.rowcount or 0)

        pub_ts = func.coalesce(PublishTask.done_at, PublishTask.created_at)
        res_pub = session.execute(
            delete(PublishTask).where(
                PublishTask.archived == True,  # noqa: E712
                pub_ts < pub_cutoff,
            )
        )
        removed_archived_pub += int(res_pub.rowcount or 0)

        if removed_ops or removed_notifs or removed_archived_pub:
            session.commit()

    return {
        "operation_logs_removed": removed_ops,
        "notification_logs_removed": removed_notifs,
        "archived_publishes_removed": removed_archived_pub,
    }
