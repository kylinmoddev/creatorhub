"""Clean up recorded media after the database deletion is committed."""
from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

from sqlmodel import select

from app.db import get_session
from app.engine.downloader import Downloader
from app.models import (
    AgentRun,
    AgentWorkflow,
    ContentMediaCleanup,
    ContentRecord,
    ContentTranscript,
    FeedWork,
    KeywordCollectionContent,
    PublishTask,
    ShareDownloadRecord,
)
from app.publish_assets import RETAIN_ASSET_STATUSES, file_version, publish_assets


def schedule_content_cleanup(
    session,
    record: ContentRecord | KeywordCollectionContent | FeedWork,
) -> list[int]:
    raw_item_id = getattr(record, "aweme_id", None) or getattr(record, "item_id", "")
    if not record.local_path:
        return []
    local = Path(record.local_path).expanduser()
    directory = local if local.is_dir() else local.parent
    safe_prefix = (Downloader._safe_id(str(raw_item_id)) + "_") if raw_item_id else ""
    raw_prefix = f"{raw_item_id}_" if raw_item_id else ""
    stem_prefix = f"{local.stem}." if local.is_file() else ""
    paths: list[Path] = []
    if directory.is_dir():
        try:
            for path in directory.iterdir():
                if not path.is_file():
                    continue
                if (
                    path == local
                    or (safe_prefix and path.name.startswith(safe_prefix))
                    or (raw_prefix and path.name.startswith(raw_prefix))
                    or (stem_prefix and path.name.startswith(stem_prefix))
                ):
                    paths.append(path)
        except OSError:
            paths = []
    elif local.is_file():
        paths = [local]
    if not paths:
        return []
    if isinstance(record, ContentRecord):
        kind = "monitor"
    elif isinstance(record, FeedWork):
        kind = "feed"
    else:
        kind = "collection"
    return schedule_media_cleanup(session, paths, source_kind=kind, source_id=record.id)


def paths_from_json(raw: str) -> list[Path]:
    try:
        entries = json.loads(raw or "[]")
    except ValueError:
        return []
    if not isinstance(entries, list):
        return []
    values = [entry.get("path") if isinstance(entry, dict) else entry for entry in entries]
    return [Path(value).expanduser() for value in values if isinstance(value, str) and value]


def _workflow_plan_paths(raw_plan: str) -> list[Path]:
    try:
        plan = json.loads(raw_plan or "{}")
    except ValueError:
        return []
    if not isinstance(plan, dict):
        return []
    out: list[Path] = []
    for step in (plan.get("steps") or []):
        if not isinstance(step, dict):
            continue
        for raw in (step.get("media_paths") or []):
            if isinstance(raw, str) and raw.strip():
                out.append(Path(raw).expanduser())
        cover = step.get("cover_path")
        if isinstance(cover, str) and cover.strip():
            out.append(Path(cover).expanduser())
    return out


def schedule_media_cleanup(
    session, paths: list[Path], *, source_kind: str = "", source_id: int | None = None,
) -> list[int]:
    work = []
    for path in dict.fromkeys(paths):
        if path.is_symlink():
            continue
        try:
            version = file_version(path)
        except (OSError, ValueError, RuntimeError):
            continue
        cleanup = ContentMediaCleanup(
            path=version[0], file_version_json=json.dumps(version),
            source_kind=source_kind, source_id=source_id,
        )
        session.add(cleanup)
        work.append(cleanup)
    session.flush()
    return [item.id for item in work]


def _cleanup_references(session):
    references: set[Path] = set()
    owners: dict[Path, set[str]] = {}
    for model in (ContentRecord, KeywordCollectionContent):
        for raw_path, item_id in session.exec(select(model.local_path, model.aweme_id)
                                              .where(model.local_path != "")):
            path = Path(raw_path).expanduser().resolve()
            folder = path if path.is_dir() else path.parent
            if item_id:
                owners.setdefault(folder, set()).add(Downloader._safe_id(item_id) + "_")
            if path.is_file():
                references.add(path)
    for raw_path, item_id in session.exec(
        select(FeedWork.local_path, FeedWork.item_id).where(FeedWork.local_path != "")
    ):
        path = Path(raw_path).expanduser().resolve()
        folder = path if path.is_dir() else path.parent
        if item_id:
            owners.setdefault(folder, set()).add(Downloader._safe_id(item_id) + "_")
            owners.setdefault(folder, set()).add(f"{item_id}_")
        if path.is_file():
            references.add(path)
    tasks = select(PublishTask).where(
        PublishTask.archived == False, PublishTask.status.in_(RETAIN_ASSET_STATUSES))
    for task in session.exec(tasks):
        media, cover = publish_assets(task)
        references.update(Path(raw).expanduser().resolve() for raw in media)
        if cover:
            references.add(Path(cover).expanduser().resolve())
    for paths in session.exec(select(ShareDownloadRecord.files_json)):
        references.update(path.resolve() for path in paths_from_json(paths))
    for media, raw_path, md, srt in session.exec(select(
            ContentTranscript.media_paths_json, ContentTranscript.local_media_path,
            ContentTranscript.sidecar_md_path, ContentTranscript.sidecar_srt_path)):
        references.update(path.resolve() for path in paths_from_json(media))
        references.update(Path(path).expanduser().resolve() for path in (raw_path, md, srt) if path)
    for att_json in session.exec(
        select(AgentRun.attachments_json).where(AgentRun.attachments_json != "[]")
    ):
        references.update(path.resolve() for path in paths_from_json(att_json))
    for plan_json in session.exec(
        select(AgentWorkflow.plan_json).where(AgentWorkflow.status.in_(("draft", "applying")))
    ):
        references.update(path.resolve() for path in _workflow_plan_paths(plan_json))
    return references, owners


def _remix_references(session) -> tuple[set[Path], set[tuple[str, int]]]:
    return set(), set()


def clean_content_media(ids: list[int] | None = None, *, limit: int = 100) -> dict:
    result = {"files_removed": 0, "files_retained": 0, "files_pending": 0, "cleanup_reasons": {}}
    if ids == []:
        return result

    def count(outcome, reason):
        result[outcome] += 1
        if reason:
            reasons = result["cleanup_reasons"]
            reasons[reason] = reasons.get(reason, 0) + 1

    def defer(session, row, reason):
        row.last_error = reason
        row.last_attempt_at = datetime.utcnow()
        session.add(row)
        count("files_pending", reason)

    with get_session() as session:
        pending = select(ContentMediaCleanup)
        if ids is not None:
            pending = pending.where(ContentMediaCleanup.id.in_(ids))
        else:
            pending = pending.order_by(ContentMediaCleanup.last_attempt_at, ContentMediaCleanup.id).limit(limit)
        rows = session.exec(pending).all()
        if not rows:
            return result
        try:
            references, owners = _cleanup_references(session)
            remix_paths, remix_sources = _remix_references(session)
        except (OSError, ValueError, RuntimeError):
            # If ownership cannot be established, preserve the files for retry.
            for row in rows:
                defer(session, row, "reference_unavailable")
            session.commit()
            return result
        for row in rows:
            path = Path(row.path)
            try:
                shared = path in references or any(
                    path.name.startswith(prefix) for prefix in owners.get(path.parent, ()))
                if path in remix_paths or (row.source_kind, row.source_id) in remix_sources:
                    count("files_retained", "remix_project_reference")
                elif shared:
                    count("files_retained", "referenced")
                elif path.is_symlink() or json.dumps(file_version(path)) != row.file_version_json:
                    count("files_retained", "changed")
                else:
                    path.unlink()
                    count("files_removed", "")
            except FileNotFoundError:
                pass
            except ValueError:
                count("files_retained", "changed")
            except OSError:
                defer(session, row, "unlink_failed")
                continue
            session.delete(row)
        session.commit()
    return result
