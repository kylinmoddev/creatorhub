"""Clean up recorded media after the database deletion is committed."""
from __future__ import annotations

import json
from pathlib import Path

from sqlmodel import select

from app.db import get_session
from app.engine.downloader import Downloader
from app.models import ContentMediaCleanup, ContentRecord, KeywordCollectionContent, PublishTask
from app.publish_assets import RETAIN_ASSET_STATUSES, file_version, publish_assets


def schedule_content_cleanup(session, record: ContentRecord) -> list[int]:
    if not record.local_path or not record.aweme_id:
        return []
    local = Path(record.local_path).expanduser()
    directory = local if local.is_dir() else local.parent
    prefix = Downloader._safe_id(record.aweme_id) + "_"
    if not directory.is_dir():
        return []
    work = []
    for path in directory.iterdir():
        if path.is_symlink() or (path != local and not path.name.startswith(prefix)):
            continue
        try:
            version = file_version(path)
        except (OSError, ValueError, RuntimeError):
            continue
        cleanup = ContentMediaCleanup(path=version[0], file_version_json=json.dumps(version))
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
            owners.setdefault(folder, set()).add(Downloader._safe_id(item_id) + "_")
            if path.is_file():
                references.add(path)
    tasks = select(PublishTask).where(
        PublishTask.archived == False, PublishTask.status.in_(RETAIN_ASSET_STATUSES))
    for task in session.exec(tasks):
        media, cover = publish_assets(task)
        references.update(Path(raw).expanduser().resolve() for raw in media)
        if cover:
            references.add(Path(cover).expanduser().resolve())
    return references, owners


def clean_content_media(ids: list[int] | None = None) -> int:
    if ids == []:
        return 0
    removed = 0
    with get_session() as session:
        pending = select(ContentMediaCleanup)
        if ids is not None:
            pending = pending.where(ContentMediaCleanup.id.in_(ids))
        rows = session.exec(pending).all()
        if not rows:
            return 0
        try:
            references, owners = _cleanup_references(session)
        except (OSError, ValueError, RuntimeError):
            # If ownership cannot be established, preserve the files for retry.
            return 0
        for row in rows:
            path = Path(row.path)
            try:
                shared = path in references or any(
                    path.name.startswith(prefix) for prefix in owners.get(path.parent, ()))
                if not shared and not path.is_symlink() and json.dumps(file_version(path)) == row.file_version_json:
                    path.unlink()
                    removed += 1
            except (FileNotFoundError, ValueError):
                pass
            except OSError:
                continue
            session.delete(row)
        session.commit()
    return removed
