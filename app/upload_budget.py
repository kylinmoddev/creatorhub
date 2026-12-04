"""Bound local media uploads before the multipart parser stages the body."""
from __future__ import annotations

from pathlib import Path
import shutil
import tempfile

from starlette.datastructures import Headers
from starlette.formparsers import MultiPartException
from starlette.responses import JSONResponse

MAX_TRANSCRIPT_UPLOAD_BYTES = 4 * 1024 * 1024 * 1024
_UPLOAD_ROUTES = {
    "/api/publish/upload": None,
    "/api/transcripts/extract-upload": MAX_TRANSCRIPT_UPLOAD_BYTES,
}


class UploadBudgetMiddleware:
    def __init__(self, app):
        self.app = app
        self.reserved = 0

    def available(self):
        data_directory = Path("data")
        if not data_directory.is_dir():
            data_directory = Path.cwd()
        # Multipart may spool a file, followed by a saved copy on the same disk.
        return min(shutil.disk_usage(tempfile.gettempdir()).free,
                   shutil.disk_usage(data_directory).free) // 2

    async def __call__(self, scope, receive, send):
        path = scope.get("path")
        if (scope["type"] != "http" or scope.get("method") != "POST"
                or path not in _UPLOAD_ROUTES):
            await self.app(scope, receive, send)
            return
        try:
            expected = int(Headers(scope=scope).get("content-length", "0"))
        except ValueError:
            await JSONResponse({"detail": "上传的 Content-Length 无效"}, status_code=400)(scope, receive, send)
            return
        file_limit = _UPLOAD_ROUTES[path]
        budget = max(0, self.available() - self.reserved)
        # Allow for multipart headers without changing the accepted file size.
        if file_limit is not None:
            budget = min(budget, file_limit + 1024 * 1024)
        message = "上传超过可用空间或单次上传大小限制"
        if expected < 0 or expected > budget:
            await JSONResponse({"detail": message}, status_code=413)(scope, receive, send)
            return

        reservation = expected
        self.reserved += reservation
        read = 0
        rejected = False

        async def bounded_receive():
            nonlocal read, reservation, rejected
            event = await receive()
            read += len(event.get("body", b""))
            extra = max(0, read - reservation)
            if read > budget or (extra and extra > self.available() - self.reserved):
                rejected = True
                # The parser closes all open temporary files on this exception.
                raise MultiPartException(message)
            reservation += extra
            self.reserved += extra
            return event

        async def bounded_send(event):
            if rejected and event["type"] == "http.response.start" and event["status"] == 400:
                event = {**event, "status": 413}
            await send(event)

        try:
            await self.app(scope, bounded_receive, bounded_send)
        finally:
            self.reserved -= reservation
