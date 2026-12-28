"""调度引擎与下载器导出（PEP 562 按需惰性导入，消除 30 文件循环依赖链）。"""
from __future__ import annotations

from typing import TYPE_CHECKING, Any
import importlib

if TYPE_CHECKING:
    from .downloader import Downloader
    from .monitor import MonitorEngine

_EXPORT_MODULES: dict[str, str] = {
    "MonitorEngine": ".monitor",
    "Downloader": ".downloader",
}

__all__ = ["MonitorEngine", "Downloader"]


def __getattr__(name: str) -> Any:
    mod_name = _EXPORT_MODULES.get(name)
    if mod_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    mod = importlib.import_module(mod_name, __name__)
    val = getattr(mod, name)
    globals()[name] = val
    return val


def __dir__() -> list[str]:
    return sorted(set(globals().keys()) | set(__all__))
