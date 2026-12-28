"""数据库初始化与会话。含 SQLite 轻量自动迁移(为已有表补缺失列)。"""
from __future__ import annotations

import hashlib
from itertools import chain
import logging
from pathlib import Path
import threading

from sqlalchemy import event, func, inspect, select, text
from sqlmodel import SQLModel, Session, create_engine

from .models import (AccountIdReservation, DouyinAccount, ContentRecord,
                     MonitorIdReservation, MonitorTarget, CommentWatch,
                     CommentRecord, CommentWatchIdReservation,
                     CommentWatchWorkCursor, DanmakuWatch,
                     DanmakuRecord, DanmakuWatchIdReservation,
                     GrowthWatchIdReservation, WorkGrowthWatch,
                     WorkMetricSnapshot, FeedTaskIdReservation,
                     FeedCollectionTask, FeedDiscovery)
from .processes import private_file_opener

_engine = None
_db_change_seq = 0
_db_seq_lock = threading.Lock()

_PERF_COMPOSITE_INDEXES: tuple[str, ...] = (
    'CREATE INDEX IF NOT EXISTS "ix_contentrecord_pf_created" ON "contentrecord" ("platform", "created_at" DESC)',
    'CREATE INDEX IF NOT EXISTS "ix_contentrecord_pf_likes" ON "contentrecord" ("platform", "like_count" DESC)',
    'CREATE INDEX IF NOT EXISTS "ix_contentrecord_created" ON "contentrecord" ("created_at" DESC)',
    'CREATE INDEX IF NOT EXISTS "ix_kwcontent_pf_created" ON "keywordcollectioncontent" ("platform", "created_at" DESC)',
    'CREATE INDEX IF NOT EXISTS "ix_kwcontent_pf_likes" ON "keywordcollectioncontent" ("platform", "like_count" DESC)',
    'CREATE INDEX IF NOT EXISTS "ix_accountwork_pf_fetched" ON "accountwork" ("platform", "fetched_at" DESC)',
    'CREATE INDEX IF NOT EXISTS "ix_accountwork_pf_likes" ON "accountwork" ("platform", "like_count" DESC)',
    'CREATE INDEX IF NOT EXISTS "ix_commentrecord_pf_created" ON "commentrecord" ("platform", "created_at" DESC)',
    'CREATE INDEX IF NOT EXISTS "ix_publishtask_pf_status" ON "publishtask" ("platform", "archived", "status", "created_at" DESC)',
    'CREATE INDEX IF NOT EXISTS "ix_transcript_src_id" ON "contenttranscript" ("source_kind", "source_id", "id" DESC)',
)


def get_db_change_seq() -> int:
    return _db_change_seq


def bump_db_change_seq() -> int:
    global _db_change_seq
    with _db_seq_lock:
        _db_change_seq += 1
        return _db_change_seq


@event.listens_for(Session, "do_orm_execute")
def _track_core_dml_changes(execute_state):
    """捕获绕过 ORM unit-of-work 的 Core update/delete/insert 与 bulk 批量写入。"""
    if not (execute_state.is_insert or execute_state.is_update or execute_state.is_delete):
        return
    tname = ""
    mapper = getattr(execute_state, "bind_mapper", None)
    if mapper is not None and getattr(mapper, "local_table", None) is not None:
        tname = str(mapper.local_table.name or "")
    if not tname:
        tbl = getattr(execute_state.statement, "table", None)
        if tbl is not None:
            tname = str(getattr(tbl, "name", "") or "")
    if tname:
        execute_state.session.info.setdefault("changed_tables", set()).add(tname)


@event.listens_for(Session, "after_flush")
def _track_account_changes(session, _context):
    """记录本次事务涉及的模型变更与账号关键字段变化。"""
    if session.new or session.dirty or session.deleted:
        tables = session.info.setdefault("changed_tables", set())
        for obj in chain(session.new, session.dirty, session.deleted):
            tname = getattr(obj, "__tablename__", "")
            if tname:
                tables.add(tname)
    for account in chain(session.new, session.dirty, session.deleted):
        if not isinstance(account, DouyinAccount):
            continue
        fields = inspect(account).attrs
        if (account in session.new or account in session.deleted or
                any(fields[name].history.has_changes() for name in (
                    "status", "account_role", "login_revision", "alias", "nickname",
                    "xhs_read_expired", "xhs_creator_expired",
                    "group_name", "storage_state", "creator_storage_state", "cookie"))):
            session.info.setdefault("changed_accounts", set()).add(account.id)


@event.listens_for(Session, "after_commit")
def _broadcast_account_changes(session):
    if session.in_nested_transaction():
        return
    tables = session.info.pop("changed_tables", None)
    seq = bump_db_change_seq() if tables else get_db_change_seq()
    ids = session.info.pop("changed_accounts", None)
    if ids or tables:
        try:
            from app.progress_hub import progress_hub
            if ids:
                progress_hub.emit_event("matrix.account_updated", {"action": "sync", "account_ids": list(ids)})
            if tables:
                progress_hub.notify_db_changed(seq, tables)
        except Exception:
            logging.getLogger(__name__).exception("提交后刷新通知发送失败")


@event.listens_for(Session, "after_rollback")
def _discard_account_changes(session):
    if not session.in_nested_transaction():
        session.info.pop("changed_accounts", None)
        session.info.pop("changed_tables", None)


@event.listens_for(DouyinAccount, "before_insert")
def _reserve_account_id(_mapper, connection, account):
    """Allocate inside the account transaction, never from a deleted row ID."""
    table = AccountIdReservation.__table__
    if account.id is None:
        result = connection.execute(table.insert().values())
        account.id = int(result.inserted_primary_key[0])
    else:
        # Explicit IDs are used by imports/fixtures. Keep subsequent automatic
        # allocations above them as well. SQLite serializes these writes.
        connection.execute(table.insert().prefix_with("OR IGNORE").values(id=account.id))


@event.listens_for(MonitorTarget, "before_insert")
def _reserve_monitor_id(_mapper, connection, target):
    table = MonitorIdReservation.__table__
    if target.id is None:
        # Cover legacy databases and orphaned records as well as live tasks.
        # Reserve inside this transaction so bulk inserts get distinct IDs.
        highest = max(int(connection.execute(select(func.max(column))).scalar() or 0)
                      for column in (MonitorTarget.id, ContentRecord.target_id))
        if highest:
            connection.execute(table.insert().prefix_with("OR IGNORE").values(id=highest))
        result = connection.execute(table.insert().values())
        target.id = int(result.inserted_primary_key[0])
    else:
        connection.execute(table.insert().prefix_with("OR IGNORE").values(id=target.id))


_WATCH_ID_TABLES = {
    CommentWatch: (CommentRecord, CommentWatchIdReservation),
    DanmakuWatch: (DanmakuRecord, DanmakuWatchIdReservation),
    WorkGrowthWatch: (WorkMetricSnapshot, GrowthWatchIdReservation),
}


def _reserve_watch_watermark(connection, model):
    record, reservation = _WATCH_ID_TABLES[model]
    highest = max(int(connection.execute(select(func.max(column))).scalar() or 0)
                  for column in (model.id, record.watch_id))
    if highest > 0:
        connection.execute(reservation.__table__.insert().prefix_with("OR IGNORE").values(id=highest))


@event.listens_for(CommentWatch, "before_insert")
@event.listens_for(DanmakuWatch, "before_insert")
@event.listens_for(WorkGrowthWatch, "before_insert")
def _reserve_watch_id(mapper, connection, watch):
    table = _WATCH_ID_TABLES[mapper.class_][1].__table__
    if watch.id is None:
        _reserve_watch_watermark(connection, mapper.class_)
        result = connection.execute(table.insert().values())
        watch.id = int(result.inserted_primary_key[0])
    else:
        connection.execute(table.insert().prefix_with("OR IGNORE").values(id=watch.id))


@event.listens_for(FeedCollectionTask, "before_insert")
def _reserve_feed_task_id(_mapper, connection, task):
    table = FeedTaskIdReservation.__table__
    if task.id is None:
        highest = max(int(connection.execute(select(func.max(column))).scalar() or 0)
                      for column in (FeedCollectionTask.id, FeedDiscovery.task_id))
        if highest > 0:
            connection.execute(table.insert().prefix_with("OR IGNORE").values(id=highest))
        result = connection.execute(table.insert().values())
        task.id = int(result.inserted_primary_key[0])
    else:
        connection.execute(table.insert().prefix_with("OR IGNORE").values(id=task.id))


def _seed_feed_task_id_watermark(engine):
    with engine.begin() as connection:
        if connection.execute(select(FeedTaskIdReservation.id).limit(1)).first() is not None:
            return
        highest = max(int(connection.execute(select(func.max(column))).scalar() or 0)
                      for column in (FeedCollectionTask.id, FeedDiscovery.task_id))
        if highest > 0:
            connection.execute(FeedTaskIdReservation.__table__.insert()
                               .prefix_with("OR IGNORE").values(id=highest))


def _seed_watch_id_watermarks(engine):
    with engine.begin() as connection:
        for model, (_, reservation) in _WATCH_ID_TABLES.items():
            if connection.execute(select(reservation.id).limit(1)).first() is None:
                _reserve_watch_watermark(connection, model)


def _seed_account_id_watermark(engine):
    """Additive migration: also reserve IDs left in orphaned historical rows."""
    highest = 0
    with engine.begin() as connection:
        if connection.execute(select(AccountIdReservation.id).limit(1)).first() is not None:
            # Once seeded, every ORM insert reserves its ID transactionally.
            # Avoid scanning large historical tables on every service restart.
            return
        for table in SQLModel.metadata.tables.values():
            column = (table.c.id if table.name == DouyinAccount.__tablename__
                      else table.c.get("account_id"))
            if column is not None:
                highest = max(highest, int(connection.execute(
                    select(func.max(column))).scalar() or 0))
        if highest:
            connection.execute(AccountIdReservation.__table__.insert()
                               .prefix_with("OR IGNORE").values(id=highest))


def _seed_monitor_id_watermark(engine):
    """Reserve legacy IDs before a user can delete an existing task."""
    with engine.begin() as connection:
        if connection.execute(select(MonitorIdReservation.id).limit(1)).first() is not None:
            return
        highest = max(int(connection.execute(select(func.max(column))).scalar() or 0)
                      for column in (MonitorTarget.id, ContentRecord.target_id))
        if highest:
            connection.execute(MonitorIdReservation.__table__.insert()
                               .prefix_with("OR IGNORE").values(id=highest))


def _compute_schema_fingerprint(live_ddl_digest: str = "") -> str:
    parts: list[str] = ["v3", live_ddl_digest]
    for tname in sorted(SQLModel.metadata.tables):
        table = SQLModel.metadata.tables[tname]
        cols = ",".join(f"{c.name}:{c.type}" for c in table.columns)
        idxs = ",".join(sorted(ix.name for ix in table.indexes if ix.name))
        parts.append(f"{tname}({cols})[{idxs}]")
    parts.extend(_PERF_COMPOSITE_INDEXES)
    return hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()[:32]


def _live_sqlite_ddl_digest(connection) -> str:
    rows = connection.exec_driver_sql(
        "SELECT type, name, sql FROM sqlite_master "
        "WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' "
        "ORDER BY type, name"
    ).fetchall()
    h = hashlib.sha256()
    for obj_type, obj_name, obj_sql in rows:
        h.update(f"{obj_type}:{obj_name}:{obj_sql}|".encode("utf-8"))
    return h.hexdigest()[:24]


def _auto_migrate(connection):
    """为已存在的表补上模型里新增的列和索引(SQLite 友好，单事务原子执行)。"""
    insp = inspect(connection)
    for table in SQLModel.metadata.tables.values():
        if not insp.has_table(table.name):
            continue
        existing = {c["name"] for c in insp.get_columns(table.name)}
        for col in table.columns:
            if col.name in existing:
                continue
            coltype = col.type.compile(connection.dialect)
            ddl = f'ALTER TABLE "{table.name}" ADD COLUMN "{col.name}" {coltype}'
            scalar = (getattr(col.default, "arg", None)
                      if col.default is not None and getattr(col.default, "is_scalar", False)
                      else None)
            if table.name == "publishtask" and col.name == "scheduled_at_is_utc":
                ddl += " DEFAULT 0"
            elif isinstance(scalar, bool):
                ddl += f" DEFAULT {1 if scalar else 0}"
            elif isinstance(scalar, str):
                ddl += " DEFAULT '" + scalar.replace("'", "''") + "'"
            elif isinstance(scalar, (int, float)):
                ddl += f" DEFAULT {scalar}"
            elif not col.nullable:
                ddl += " DEFAULT ''"
            connection.execute(text(ddl))
        existing_indexes = {
            item["name"] for item in inspect(connection).get_indexes(table.name)
            if item.get("name")
        }
        for index in table.indexes:
            if index.name and index.name not in existing_indexes:
                index.create(bind=connection, checkfirst=True)
                existing_indexes.add(index.name)
    for idx_sql in _PERF_COMPOSITE_INDEXES:
        connection.exec_driver_sql(idx_sql)


def init_db(db_path: str):
    global _engine
    if db_path != ":memory:":
        path = Path(db_path).expanduser()
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            with open(path, "xb", opener=private_file_opener):
                pass
        except FileExistsError:
            pass
        db_path = str(path)
    _engine = create_engine(
        f"sqlite:///{db_path}",
        connect_args={"check_same_thread": False, "timeout": 15.0},
    )

    @event.listens_for(_engine, "connect")
    def _configure_sqlite(dbapi_connection, _connection_record):
        dbapi_connection.create_function(
            "gallery_matches", -1,
            lambda query, *fields: str(query or "").casefold() in " ".join(
                str(field or "") for field in fields
            ).casefold(),
            deterministic=True,
        )
        dbapi_connection.create_function(
            "gallery_strip", 1, lambda value: (value or "").strip(), deterministic=True,
        )
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute("PRAGMA busy_timeout=10000")
            if str(db_path or "") != ":memory:":
                cursor.execute("PRAGMA journal_mode=WAL")
                cursor.execute("PRAGMA mmap_size=268435456")
                cursor.execute("PRAGMA journal_size_limit=67108864")
            cursor.execute("PRAGMA synchronous=NORMAL")
            cursor.execute("PRAGMA temp_store=MEMORY")
            cursor.execute("PRAGMA cache_size=-32000")
        except Exception:
            pass
        finally:
            cursor.close()

    need_full_migrate = True
    if db_path != ":memory:":
        try:
            with _engine.connect() as probe_conn:
                row = probe_conn.execute(
                    text("SELECT value FROM appsetting WHERE key = '_schema_fingerprint' LIMIT 1")
                ).first()
                if row and row[0]:
                    expected_fp = _compute_schema_fingerprint(_live_sqlite_ddl_digest(probe_conn))
                    if row[0] == expected_fp:
                        need_full_migrate = False
        except Exception:
            need_full_migrate = True

    if need_full_migrate:
        with _engine.begin() as connection:
            connection.exec_driver_sql("BEGIN IMMEDIATE")
            inspector = inspect(connection)
            legacy_schedules = inspector.has_table("publishtask") and (
                "scheduled_at_is_utc" not in {
                    column["name"] for column in inspector.get_columns("publishtask")})
            SQLModel.metadata.create_all(connection)
            _auto_migrate(connection)
            connection.execute(text("""
                UPDATE publishtask SET scheduled_at_is_utc = 1
                WHERE scheduled_at IS NULL AND COALESCE(scheduled_at_is_utc, 0) = 0
            """))
            if legacy_schedules:
                connection.execute(text("""
                    UPDATE publishtask SET scheduled_at_is_utc = 1
                    WHERE next_allowed_at IS NOT NULL
                       OR COALESCE(blocked_reason, '') != ''
                       OR COALESCE(error, '') LIKE '服务重启%'
                """))
            connection.execute(text("""
                UPDATE publishtask SET status = 'draft',
                    error = '旧预约未记录时区，请编辑并确认发布时间后再入队'
                WHERE COALESCE(scheduled_at_is_utc, 0) = 0
                  AND scheduled_at IS NOT NULL AND status = 'pending'
            """))
            if db_path != ":memory:":
                final_fp = _compute_schema_fingerprint(_live_sqlite_ddl_digest(connection))
                connection.execute(
                    text(
                        "INSERT INTO appsetting (key, value) "
                        "VALUES ('_schema_fingerprint', :fp) "
                        "ON CONFLICT(key) DO UPDATE SET value = excluded.value"
                    ),
                    {"fp": final_fp},
                )
    _seed_account_id_watermark(_engine)
    _seed_monitor_id_watermark(_engine)
    _seed_watch_id_watermarks(_engine)
    _seed_feed_task_id_watermark(_engine)
    bump_db_change_seq()
    return _engine


class _TrackedSession(Session):
    def _bulk_save_mappings(self, mapper, mappings, *args, **kwargs):
        tname = getattr(mapper, "__tablename__", "")
        if not tname:
            try:
                tname = str(inspect(mapper).local_table.name or "")
            except Exception:
                tname = ""
        super()._bulk_save_mappings(mapper, mappings, *args, **kwargs)
        if tname:
            self.info.setdefault("changed_tables", set()).add(tname)


def get_session() -> Session:
    assert _engine is not None, "init_db() 未调用"
    return _TrackedSession(_engine)
