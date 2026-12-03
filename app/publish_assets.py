"""File references and version checks for queued publication assets."""
from __future__ import annotations

from hashlib import sha256
import json
from pathlib import Path

from app.models import PublishTask

REQUEUEABLE_STATUSES = ("draft", "failed", "canceled")
RETAIN_ASSET_STATUSES = (*REQUEUEABLE_STATUSES, "pending", "publishing", "uncertain")


def publish_assets(task: PublishTask) -> tuple[list[str], str]:
    try:
        media = json.loads(task.media_json or "[]")
    except ValueError as exc:
        raise ValueError("发布任务的素材清单已损坏，请重新选择文件") from exc
    if not isinstance(media, list) or any(not isinstance(path, str) or not path for path in media):
        raise ValueError("发布任务的素材清单无效，请重新选择文件")
    cover = (task.cover_path or "").strip()
    if not cover and task.platform in ("youtube", "bilibili"):
        raw_options, key = ((task.yt_options_json, "thumbnail_path") if task.platform == "youtube"
                            else (task.bili_options_json, "cover"))
        try:
            options = json.loads(raw_options or "{}")
        except ValueError:
            options = {}
        if isinstance(options, dict):
            cover = str(options.get(key) or "").strip()
    return media, cover


def file_version(path: Path) -> tuple:
    stat = path.stat()
    if not path.is_file() or stat.st_size <= 0:
        raise ValueError(f"发布素材已缺失或为空：{path.name}。请重新选择文件。")
    return (str(path.resolve()), stat.st_dev, stat.st_ino, stat.st_size,
            stat.st_mtime_ns, stat.st_ctime_ns)


def publish_asset_revision(task: PublishTask) -> str:
    media, cover = publish_assets(task)
    versions = []
    for raw in [*media, *([cover] if cover else [])]:
        path = Path(raw).expanduser()
        try:
            versions.append(file_version(path))
        except (OSError, RuntimeError) as exc:
            raise ValueError(f"无法读取发布素材：{path.name}。请重新选择文件。") from exc
    return sha256(json.dumps(versions).encode()).hexdigest()
