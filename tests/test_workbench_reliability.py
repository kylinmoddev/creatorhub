from datetime import datetime, timedelta
from contextlib import closing
import asyncio
from hashlib import sha256
from io import BytesIO
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, Mock, patch
from zipfile import ZipFile

import httpx
from openpyxl import load_workbook
from sqlalchemy import inspect
from sqlmodel import Session, select

from app import db, runtime
from app.agent.config import AgentSettings
from app.agent.providers import ModelError, ModelSession
from app.agent.tools import read_tool
from app.config import Config, load_config
from app.diagnostics import build_job_diagnostics
from app.engine.downloader import Downloader
from app.engine.monitor import MonitorEngine
from app.engine.monitor_helpers import MAX_AUTO_RETRY
from app.event_center import dispatch_event, emit_event
from app.main import create_app
from app.models import (AccountWork, ContentMediaCleanup, ContentRecord, ContentTranscript,
                        DouyinAccount, KeywordCollectionContent, LiveLead, MonitorTarget, ProxyPool, PublishTask,
                        ShareDownloadRecord, TranscriptBatchJob, WorkGrowthWatch,
                        WebhookEvent, WebhookSubscription)
from app.platforms.facebook.publish import _apply_privacy_range
from app.platforms._upload_wait import UploadProgressTracker
from app.platforms.douyin import open_cli
from app.services.content_cleanup import clean_content_media
from app.processes import lock_file
from app.transcript.config import TranscriptSettings, resolve_runtime_asr
from app.transcript.pipeline import enqueue_batch_extract
from creatorhub import verify_venv_python
from desktop.launcher import snapshot
from preview.build_preview import build, build_demo_exports


class WorkbenchTests(IsolatedAsyncioTestCase):
    async def test_overlapping_batches_share_identical_work_and_serialize_new_instructions(self):
        tid = self.add(ContentTranscript(source_kind="local", source_id=1, status="queued"))
        refs = [{"source_kind": "local", "source_id": tid}]
        entered, release = asyncio.Event(), asyncio.Event()
        calls = []
        async def execute(record_id, *, custom_instruction, **kwargs):
            calls.append((record_id, custom_instruction))
            entered.set()
            await release.wait()
            return Mock(status="done")
        def start(instruction):
            job = enqueue_batch_extract(refs, custom_instruction=instruction)["batch"]["id"]
            return job, runtime._transcript_tasks[f"transcript_batch:{job}"]
        with patch("app.transcript.pipeline.resolve_source_context", return_value=Mock(media_type="video")), patch(
                "app.transcript.pipeline.resolve_runtime_asr", return_value={"mode": "subtitle_only"}), patch(
                "app.transcript.pipeline._execute_transcript_job", side_effect=execute):
            jobs = [start("first")]
            await asyncio.wait_for(entered.wait(), 3)
            jobs.extend([start("first"), start("second")])
            await asyncio.sleep(0)
            try:
                self.assertEqual(calls, [(tid, "first")])
            finally:
                release.set()
                await asyncio.wait_for(asyncio.gather(*(worker for _, worker in jobs)), 5)
        self.assertEqual(calls, [(tid, "first"), (tid, "second")])
        with db.get_session() as session:
            self.assertTrue(all(session.get(TranscriptBatchJob, job).done_count == 1 for job, _ in jobs))

    async def test_source_failure_finishes_child_and_new_batch_can_retry(self):
        tid = self.add(ContentTranscript(source_kind="local", source_id=1, status="queued"))
        refs = [{"source_kind": "local", "source_id": tid}]
        with patch("app.transcript.pipeline.resolve_runtime_asr", return_value={"mode": "subtitle_only"}):
            with patch("app.transcript.pipeline.resolve_source_context", side_effect=ValueError("media unavailable")):
                job = enqueue_batch_extract(refs)["batch"]["id"]
                await runtime._transcript_tasks[f"transcript_batch:{job}"]
            with db.get_session() as session:
                self.assertEqual(session.get(TranscriptBatchJob, job).failed_count, 1)
                row = session.get(ContentTranscript, tid)
                self.assertEqual(row.status, "failed")
                self.assertIn("media unavailable", row.error)
            with patch("app.transcript.pipeline.resolve_source_context", return_value=Mock(media_type="video")), patch(
                    "app.transcript.pipeline._execute_transcript_job", new=AsyncMock(return_value=Mock(status="done"))) as retry:
                job = enqueue_batch_extract(refs)["batch"]["id"]
                await runtime._transcript_tasks[f"transcript_batch:{job}"]
                retry.assert_awaited_once()

    async def test_invalid_webhook_receipts_never_send(self):
        self.add(WebhookSubscription(url="https://fixture.invalid", event_types='["*"]'))
        for saved in ("{invalid", "[]", '["unknown"]'):
            event = emit_event("fixture", {})
            with db.get_session() as session:
                row = session.get(WebhookEvent, event)
                row.delivered_count = 1
                row.delivered_subscriptions_json = saved
                row.status = "partial"
                session.add(row)
                session.commit()
            with patch("httpx.AsyncClient") as client:
                self.assertEqual((await dispatch_event(event))["status"], "uncertain")
                client.assert_not_called()

    async def test_gallery_search_page_matches_unicode_and_literal_punctuation(self):
        aid = self.add(DouyinAccount(platform="douyin", nickname="张 Élodie"))
        self.add(AccountWork(account_id=aid, platform="douyin", item_id="001", desc="旅行"))
        for i in range(3):
            self.add(ContentRecord(target_id=7, aweme_id=str(i), desc="旅行%_ ÉLODIE"))
        for query, total in (("éLoDie", 4), ("旅行%_", 3), ("监控 #7", 3), ("张 é", 1), ("unmatched", 0)):
            for page in (1, 3):
                res = await self.client.get("/api/matrix/media-hub", params={
                    "q": query, "page_size": 1, "page": page})
                body = res.json()
                self.assertEqual(body["total"], total, res.text)
                self.assertEqual(len(body["items"]), int(bool(total)))
                self.assertEqual(body["source_counts"]["monitor"], 3)

    async def asyncSetUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.db_path = str(self.root / "workbench.sqlite3")
        self.engine = db.init_db(self.db_path)
        self.addCleanup(self.engine.dispose)
        transport = httpx.ASGITransport(app=create_app(), client=("127.0.0.1", 12345))
        self.client = httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1")
        self.addAsyncCleanup(self.client.aclose)

    def add(self, row):
        with db.get_session() as session:
            session.add(row)
            session.commit()
            return row.id

    def account(self, platform):
        return self.add(DouyinAccount(platform=platform, cookie="synthetic"))

    async def test_batch_replays_original_receipt(self):
        accounts = [self.account("twitter"), self.account("facebook")]
        payload = {"account_ids": accounts, "title": "演示稿件", "save_as_draft": True}
        headers = {"Idempotency-Key": "test-batch-submission-1"}
        first = await self.client.post("/api/matrix/publish-batch", json=payload, headers=headers)
        second = await self.client.post("/api/matrix/publish-batch", json=payload, headers=headers)
        conflict = await self.client.post("/api/matrix/publish-batch",
                                          json={**payload, "title": "不同稿件"}, headers=headers)
        self.assertEqual(first.status_code, 200, first.text)
        self.assertEqual(second.status_code, 200, second.text)
        self.assertEqual(first.json()["tasks"], second.json()["tasks"])
        self.assertTrue(second.json()["replayed"])
        self.assertEqual(conflict.status_code, 409)
        receipt = await self.client.get("/api/matrix/publish-batch/receipt", headers=headers)
        self.assertEqual(receipt.json()["task_ids"], [row["id"] for row in first.json()["tasks"]])
        self.assertEqual((await self.client.get("/api/matrix/publish-batch/receipt")).status_code, 404)
        with db.get_session() as session:
            self.assertEqual(len(session.exec(select(PublishTask)).all()), 2)

    async def test_youtube_visibility_survives_repost_and_draft_edit(self):
        account = self.account("youtube")
        video = self.root / "synthetic.mp4"
        video.write_bytes(b"fixture")
        content = self.add(ContentRecord(
            target_id=1, aweme_id="synthetic", local_path=str(video), download_status="done"))
        api = f"/api/contents/{content}/repost-youtube"
        media = await self.client.get(f"/api/contents/{content}/media")
        revision = media.json()["media_revision"]
        payload = {"account_id": account, "visibility": "unlisted", "save_as_draft": True,
                   "media_revision": revision}
        engine = MonitorEngine(Config(), None)
        with patch.object(runtime, "engine", engine):
            created = await self.client.post(api, json=payload)
            invalid = await self.client.post(api, json={**payload, "visibility": "friends"})
            video.write_bytes(b"changed fixture")
            stale = await self.client.post(api, json=payload)
        self.assertEqual(created.status_code, 200, created.text)
        self.assertEqual(invalid.status_code, 422, invalid.text)
        self.assertEqual(stale.status_code, 422, stale.text)
        task = created.json()["task_id"]
        with db.get_session() as session:
            self.assertEqual(session.get(PublishTask, task).visibility, "unlisted")
        edited = await self.client.put(f"/api/publish/{task}",
                                       json={"keep_draft": True, "visibility": "private"})
        self.assertEqual(edited.status_code, 200, edited.text)
        self.assertEqual(edited.json()["visibility"], "private")
        self.assertEqual(edited.json()["yt_options"]["visibility"], "private")

    async def test_facebook_conflict_is_rejected_by_create_edit_and_batch(self):
        aid = self.account("facebook")
        draft = {"account_id": aid, "save_as_draft": True, "title": "fixture"}
        conflict = {"visibility": "private", "fb_options": {"privacy": "public"}}
        single = await self.client.post("/api/publish", json={**draft, **conflict})
        self.assertEqual(single.status_code, 422, single.text)
        batch = await self.client.post("/api/matrix/publish-batch", json={
            "account_ids": [aid], "save_as_draft": True, "title": "fixture",
            "platform_overrides": {"facebook": conflict}})
        self.assertEqual(batch.status_code, 422, batch.text)
        with db.get_session() as session:
            self.assertEqual(session.exec(select(PublishTask)).all(), [])
        created = await self.client.post("/api/publish", json={
            **draft, "visibility": "private", "fb_options": {"privacy": "only_me"}})
        self.assertEqual(created.status_code, 200, created.text)
        tid = created.json()["id"]
        edit = await self.client.put(f"/api/publish/{tid}", json={**conflict, "keep_draft": True})
        self.assertEqual(edit.status_code, 422, edit.text)
        with db.get_session() as session:
            self.assertEqual(session.get(PublishTask, tid).visibility, "private")
        options_only = await self.client.put(f"/api/publish/{tid}", json={
            "keep_draft": True, "fb_options": {"privacy": "friends"}})
        self.assertEqual(options_only.status_code, 200, options_only.text)
        self.assertEqual(options_only.json()["visibility"], "friends")

    async def test_scheduled_claim_uses_new_time(self):
        account = self.account("youtube")
        task = self.add(PublishTask(platform="youtube", account_id=account))
        rescheduled = datetime.utcnow() + timedelta(hours=1)
        with db.get_session() as session:
            row = session.get(PublishTask, task)
            row.scheduled_at = rescheduled
            session.commit()
        engine = MonitorEngine(Config(), None)
        result = await engine._publish_task_locked(task, scheduled=True, expected_account_id=account)
        self.assertTrue(result["deferred"], result)
        with db.get_session() as session:
            self.assertEqual(session.get(PublishTask, task).status, "pending")
            self.assertEqual(session.get(PublishTask, task).scheduled_at, rescheduled)

    async def test_platform_audience_validation_preserves_private_intent(self):
        youtube = self.account("youtube")
        payload = {"account_id": youtube, "title": "旧版请求", "save_as_draft": True,
                   "yt_options": {"publish_as_private": True}}
        private = await self.client.post("/api/publish", json=payload)
        conflict = await self.client.post("/api/publish", json={**payload, "visibility": "public"})
        self.assertEqual(private.status_code, 200, private.text)
        self.assertEqual(private.json()["visibility"], "private")
        self.assertEqual(conflict.status_code, 422, conflict.text)
        channels = self.account("shipinhao")
        response = await self.client.post("/api/publish", json={
            "account_id": channels, "title": "测试", "save_as_draft": True, "visibility": "private",
        })
        self.assertEqual(response.status_code, 422, response.text)
        facebook = self.account("facebook")
        draft = await self.client.post("/api/publish", json={
            "account_id": facebook, "title": "测试", "save_as_draft": True,
            "fb_options": {"privacy": "only_me"},
        })
        self.assertEqual(draft.status_code, 200, draft.text)
        self.assertEqual(draft.json()["visibility"], "private")
        with patch("app.platforms.facebook.publish._scan_first_visible", new=AsyncMock(return_value=None)):
            self.assertFalse(await _apply_privacy_range(Mock(), Mock(), "private"))

    async def test_scheduled_publish_stops_when_confirmed_media_was_replaced(self):
        account = self.add(DouyinAccount(platform="youtube", storage_state="synthetic"))
        video = self.root / "video.mp4"
        video.write_bytes(b"original")
        fixture = self.add(ContentRecord(target_id=1, aweme_id="queued", local_path=str(video), download_status="done"))
        engine = MonitorEngine(Config(), Mock(identity_for=lambda _: None))
        with patch.object(runtime, "engine", engine):
            for replace in (False, True):
                response = await self.client.post(f"/api/contents/{fixture}/repost-youtube", json={
                    "account_id": account, "scheduled_at": "2025-12-01T12:00:00Z",
                })
                self.assertEqual(response.status_code, 200, response.text)
                if replace:
                    video.write_bytes(b"substitute")
                with patch.object(engine, "_native_write_environment_error", return_value=""), patch.object(
                        engine, "_run_browser_publish", new=AsyncMock(return_value={"ok": True})) as adapter:
                    result = await engine._publish_task_locked(
                        response.json()["task_id"], scheduled=True, expected_account_id=account)
                self.assertEqual(result["ok"], not replace, result)
                self.assertEqual(adapter.await_count, 0 if replace else 1)
                if replace:
                    self.assertIn("已变化", result["error"])

    async def test_slow_monitor_does_not_block_publish_scheduler(self):
        task = self.add(PublishTask(platform="youtube", account_id=self.account("youtube")))
        engine = MonitorEngine(Config(), None)
        monitoring = asyncio.Event()
        published = asyncio.Event()
        seen = []

        async def slow_monitor():
            monitoring.set()
            await asyncio.Event().wait()

        async def capture_task(task_id, *, scheduled):
            seen.append((task_id, scheduled, monitoring.is_set()))
            published.set()

        with patch.object(engine, "_loop", side_effect=slow_monitor), patch.object(
                engine, "publish_task", side_effect=capture_task):
            engine.start()
            try:
                await asyncio.wait_for(published.wait(), timeout=2)
            finally:
                await engine.stop()
        self.assertEqual(seen, [(task, True, True)])

    async def test_account_scope_excludes_other_and_unproven_sources(self):
        account_a, account_b = self.account("xhs"), self.account("xhs")
        for account, item in ((account_a, "a"), (account_b, "b")):
            work = self.add(AccountWork(account_id=account, platform="xhs", item_id=item))
            transcript = self.add(ContentTranscript(
                source_kind="own", source_id=work, item_key=item, platform="xhs", title=item, status="done"))
        self.add(ContentTranscript(
            source_kind="monitor", source_id=work, item_key="c", platform="xhs", title="c", status="done"))
        scoped = read_tool("list_media_transcripts", {}, platform="xhs", account_id=account_a)
        self.assertEqual([r["title"] for r in scoped["transcripts"]], ["a"])
        with self.assertRaises(ValueError):
            read_tool("get_media_transcript", {"transcript_id": transcript},
                      platform="xhs", account_id=account_a)
        unscoped = read_tool("list_media_transcripts", {}, platform="xhs")
        self.assertEqual({r["title"] for r in unscoped["transcripts"]}, {"a", "b", "c"})

    async def test_recovers_interrupted_download_without_replaying_publish(self):
        target = self.add(MonitorTarget(sec_uid="fixture"))
        downloading = self.add(ContentRecord(
            target_id=target, aweme_id="downloading", download_status="downloading"))
        pending = self.add(ContentRecord(target_id=target, aweme_id="pending", download_status="pending"))
        completed = self.add(ContentRecord(target_id=target, aweme_id="done", download_status="done"))
        publish = self.add(PublishTask(status="publishing"))
        engine = MonitorEngine(Config(), None)
        self.assertEqual(engine.recover_interrupted_tasks(), 3)
        with db.get_session() as session:
            self.assertEqual(session.get(ContentRecord, downloading).download_status, "failed")
            self.assertEqual(session.get(ContentRecord, pending).download_status, "failed")
            self.assertEqual(session.get(ContentRecord, completed).download_status, "done")
            self.assertEqual(session.get(PublishTask, publish).status, "uncertain")

    async def test_download_recovery_reuses_retry_budget_and_skips_ineligible_or_canceled_work(self):
        target = self.add(MonitorTarget(sec_uid="fixture"))
        eligible = self.add(ContentRecord(
            target_id=target, aweme_id="eligible", download_status="downloading",
            retry_count=MAX_AUTO_RETRY - 1,
        ))
        exhausted = self.add(ContentRecord(
            target_id=target, aweme_id="exhausted", download_status="pending",
            retry_count=MAX_AUTO_RETRY, error="原有的下载错误",
        ))
        unsafe = self.add(ContentRecord(
            target_id=target, aweme_id="no-snapshot", platform="xhs", download_status="downloading",
        ))
        orphaned = self.add(ContentRecord(
            target_id=target + 1, aweme_id="no-target", download_status="downloading",
        ))
        engine = MonitorEngine(Config(), None)
        self.assertEqual(engine.recover_interrupted_tasks(), 4)
        with db.get_session() as session:
            for record in (exhausted, unsafe, orphaned):
                self.assertEqual(session.get(ContentRecord, record).download_status, "skipped")
            self.assertEqual(session.get(ContentRecord, exhausted).error, "原有的下载错误")
            self.assertEqual(session.get(ContentRecord, eligible).retry_count, MAX_AUTO_RETRY - 1)

        delayed = self.add(ContentRecord(
            target_id=target, aweme_id="backoff", download_status="failed",
            next_retry_at=datetime.utcnow() + timedelta(minutes=2),
        ))
        canceled = self.add(ContentRecord(target_id=target, aweme_id="stop", download_status="pending"))
        interrupted = self.add(ContentRecord(target_id=target, aweme_id="scan", download_status="pending"))
        manual = self.add(ContentRecord(target_id=target, aweme_id="manual", download_status="downloading"))
        engine._manual_dl_inflight = {manual, interrupted}
        self.assertEqual(engine._settle_interrupted_target_downloads(target, allow_retry=False), 1)
        engine._manual_dl_inflight.discard(interrupted)
        self.assertEqual(engine._settle_interrupted_target_downloads(target, allow_retry=True), 1)
        with db.get_session() as session:
            self.assertEqual(session.get(ContentRecord, canceled).download_status, "skipped")
            self.assertEqual(session.get(ContentRecord, manual).download_status, "downloading")
            self.assertEqual(session.get(ContentRecord, delayed).download_status, "failed")
            self.assertEqual(session.get(ContentRecord, interrupted).download_status, "failed")

        with patch.object(engine, "retry_download", new_callable=AsyncMock) as retry:
            await engine._retry_failed()
            self.assertEqual([call.args[0] for call in retry.await_args_list], [eligible, interrupted])

    async def test_failed_upload_cleans_up_entire_request(self):
        dest = self.root / "uploads"
        files = [("files", ("first.mp4", b"fixture")), ("files", ("empty.mp4", b""))]
        with patch("app.api.publishing.UPLOAD_DIR", dest):
            response = await self.client.post("/api/publish/upload", files=files)
        self.assertEqual(response.status_code, 422, response.text)
        self.assertEqual(list(dest.iterdir()), [])

    async def test_upload_budget_rejects_before_saving_uploads(self):
        dest = self.root / "uploads"
        with patch("app.api.publishing.UPLOAD_DIR", dest), patch(
                "app.upload_budget.UploadBudgetMiddleware.available", return_value=100):
            response = await self.client.post("/api/publish/upload",
                files=[("files", ("media.mp4", b"fixture" * 40))])
        self.assertEqual(response.status_code, 413, response.text)
        self.assertFalse(dest.exists())

    async def test_streamed_upload_stops_at_budget_and_releases_reservation(self):
        dest = self.root / "uploads"
        boundary = b"synthetic-boundary"

        async def chunks():
            yield b"--" + boundary + b'\r\nContent-Disposition: form-data; name="files"; filename="a.mp4"\r\n\r\n'
            yield b"a" * 512
            yield b"\r\n--" + boundary + b"--\r\n"

        with patch("app.api.publishing.UPLOAD_DIR", dest), patch(
                "app.upload_budget.UploadBudgetMiddleware.available", return_value=400):
            response = await self.client.post("/api/publish/upload", content=chunks(),
                headers={"Content-Type": "multipart/form-data; boundary=" + boundary.decode()})
            self.assertEqual(response.status_code, 413, response.text)
            self.assertFalse(dest.exists())
            small = await self.client.post("/api/publish/upload", files={"files": ("ok.mp4", b"ok")})
            self.assertEqual(small.status_code, 200, small.text)

    async def test_removing_monitor_record_preserves_media_referenced_by_draft(self):
        retained = self.root / "item_1.mp4"
        discarded = self.root / "item_2.mp4"
        retained.write_bytes(b"keep")
        discarded.write_bytes(b"remove")
        content = self.add(ContentRecord(target_id=1, aweme_id="item", local_path=str(self.root)))
        self.add(PublishTask(status="draft", media_json=f'["{retained.as_posix()}"]'))
        response = await self.client.delete(f"/api/contents/{content}")
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["files_removed"], 1)
        self.assertTrue(retained.is_file())
        self.assertFalse(discarded.exists())

    async def test_keeps_canceled_task_media_and_similar_prefix_records(self):
        retained, sibling, discarded = [
            self.root / name for name in ("item_1.mp4", "item_other_1.mp4", "item_2.mp4")]
        for path in (retained, sibling, discarded):
            path.write_bytes(b"fixture")
        record = self.add(ContentRecord(target_id=1, aweme_id="item", local_path=str(self.root)))
        self.add(ContentRecord(target_id=1, aweme_id="item_other", local_path=str(sibling)))
        account = self.add(DouyinAccount(platform="douyin", creator_storage_state="fixture"))
        task = self.add(PublishTask(platform="douyin", media_type="video", status="canceled", account_id=account,
                                    media_json=json.dumps([str(retained)])))
        deletion = await self.client.delete(f"/api/contents/{record}")
        self.assertEqual(deletion.json()["files_removed"], 1)
        self.assertTrue(sibling.is_file())
        self.assertTrue(retained.is_file())
        self.assertFalse(discarded.exists())
        self.assertEqual((await self.client.post(f"/api/publish/{task}/enqueue")).status_code, 200)

    async def test_gallery_delete_uses_the_same_publish_asset_protection(self):
        file = self.root / "gallery_1.mp4"
        file.write_bytes(b"fixture")
        record = self.add(ContentRecord(target_id=1, aweme_id="gallery", local_path=str(file)))
        self.add(PublishTask(status="canceled", media_json=json.dumps([str(file)])))
        response = await self.client.post("/api/matrix/media-hub/delete", json={
            "items": [{"source_kind": "monitor", "id": record}], "with_files": True})
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["deleted"], 1)
        self.assertEqual(response.json()["files_removed"], 0)
        self.assertTrue(file.is_file())

    async def test_multi_video_upload_creates_independent_records_and_skips_cover(self):
        upload = self.root / "uploads"
        with patch("app.api.transcripts.TRANSCRIPT_UPLOAD_DIR", upload), patch(
                "app.api.transcripts.start_transcript_batch", return_value={"queued": True}) as launch:
            response = await self.client.post("/api/transcripts/extract-upload",
                data={"custom_instruction": "保留原文时间轴"}, files=[
                ("files", ("first.mp4", b"first-media")),
                ("files", ("second.mp4", b"second-media")),
                ("files", ("first.cover.jpg", b"cover")),
            ])
        self.assertEqual(response.status_code, 200, response.text)
        data = response.json()
        self.assertEqual(data["count"], 2)
        self.assertEqual(data["skipped_files"], ["first.cover.jpg"])
        ids = [result["id"] for result in data["transcripts"]]
        self.assertEqual(launch.call_args.args[1], [
            {"source_kind": "local", "source_id": row_id} for row_id in ids])
        self.assertEqual(launch.call_args.kwargs["custom_instruction"], "保留原文时间轴")
        with db.get_session() as session:
            records = session.exec(select(ContentTranscript).order_by(ContentTranscript.id)).all()
            self.assertEqual([record.source_id for record in records], ids)
            self.assertEqual([record.title for record in records], ["first", "second"])
            self.assertEqual(len(session.exec(select(TranscriptBatchJob)).all()), 1)
        self.assertEqual(len(list(upload.iterdir())), 2)

    async def test_failed_batch_creation_rolls_back_records_and_allows_retry(self):
        upload = self.root / "uploads"
        files = [("files", ("a.mp4", b"fixture-a")), ("files", ("b.mp4", b"fixture-b"))]
        with patch("app.api.transcripts.TRANSCRIPT_UPLOAD_DIR", upload), patch(
                "app.api.transcripts.start_transcript_batch", return_value={"queued": True}) as launch:
            with patch("app.api.transcripts.create_transcript_batch", side_effect=ValueError("fixture rejected")):
                failed = await self.client.post("/api/transcripts/extract-upload", files=files)
                self.assertEqual(failed.status_code, 400, failed.text)
            self.assertEqual(list(upload.iterdir()), [])
            launch.assert_not_called()
            with db.get_session() as session:
                self.assertEqual(session.exec(select(ContentTranscript)).all(), [])
                self.assertEqual(session.exec(select(TranscriptBatchJob)).all(), [])
            retried = await self.client.post("/api/transcripts/extract-upload", files=files)
        self.assertEqual(retried.status_code, 200, retried.text)
        with db.get_session() as session:
            self.assertEqual(len(session.exec(select(TranscriptBatchJob)).all()), 1)
            self.assertEqual(len(session.exec(select(ContentTranscript)).all()), 2)

    async def test_uploaded_batch_worker_applies_instruction_to_each_video(self):
        upload = self.root / "uploads"
        instructions = "定位原文中提到的日期"
        context = Mock(media_type="video", title="Fixture")
        with patch("app.api.transcripts.TRANSCRIPT_UPLOAD_DIR", upload), patch(
                "app.transcript.pipeline.resolve_source_context", return_value=context), patch(
                "app.transcript.pipeline.resolve_runtime_asr", return_value={"mode": "openai_whisper"}), patch(
                "app.transcript.pipeline._execute_transcript_job",
                new=AsyncMock(return_value=Mock(status="done"))) as execute:
            response = await self.client.post("/api/transcripts/extract-upload",
                data={"custom_instruction": instructions}, files=[
                    ("files", ("a.mp4", b"fixture-a")), ("files", ("b.mp4", b"fixture-b")),
                ])
            self.assertEqual(response.status_code, 200, response.text)
            batch_id = response.json()["batch"]["id"]
            worker = runtime._transcript_tasks.get(f"transcript_batch:{batch_id}")
            if worker:
                await asyncio.wait_for(worker, timeout=5)
            self.assertEqual([call.kwargs["custom_instruction"] for call in execute.await_args_list],
                             [instructions, instructions])
        with db.get_session() as session:
            self.assertEqual(session.get(TranscriptBatchJob, batch_id).status, "done")

    async def test_douyin_access_is_shared_by_preview_and_both_queue_entries(self):
        account = self.add(DouyinAccount(platform="douyin"))
        video = self.root / "fixture.mp4"
        video.write_bytes(b"fixture")
        config = Config()
        config.db_path = self.db_path
        arguments = {"media_type": "video", "media_paths": [str(video)], "title": "示例"}
        open_cli.write_account_cli_meta(self.root, account, {"logged_in": True})
        with patch.object(runtime, "cfg", config):
            for url, field in (("/api/publish", {"account_id": account}),
                               ("/api/matrix/publish-batch", {"account_ids": [account]})):
                denied = await self.client.post(url, json={**arguments, **field})
                self.assertEqual(denied.status_code, 422, denied.text)
            with db.get_session() as session:
                current = session.get(DouyinAccount, account)
                current.creator_storage_state = "synthetic-browser-state"
                session.add(current)
                session.commit()
            preview = await self.client.get("/api/publish/douyin-access", params={"account_ids": account})
            self.assertEqual(preview.json()[str(account)]["channel"], "browser")
            for url, field in (("/api/publish", {"account_id": account}),
                               ("/api/matrix/publish-batch", {"account_ids": [account]})):
                accepted = await self.client.post(url, json={**arguments, **field})
                self.assertEqual(accepted.status_code, 200, accepted.text)

    async def test_douyin_explicit_unavailable_mode_blocks_preview_queue_and_worker(self):
        account = self.add(DouyinAccount(platform="douyin", creator_storage_state="fixture"))
        video = self.root / "fixture.mp4"
        video.write_bytes(b"fixture")
        config_path = self.root / "config.yaml"
        cfg = Config()
        task = self.add(PublishTask(platform="douyin", account_id=account, media_type="video",
                                   media_json=json.dumps([str(video)])))
        request = {"media_type": "video", "media_paths": [str(video)], "title": "示例"}
        engine = MonitorEngine(cfg, Mock())
        with patch.object(runtime, "cfg", cfg), patch(
                "app.engine.publish_jobs.publish_douyin", new_callable=AsyncMock) as browser:
            for mode in ("api", "hybrid", "cli"):
                with self.subTest(mode=mode):
                    config_path.write_text(f"engine: {{douyin_publish_mode: {mode}}}\n"
                                           f"storage: {{db_path: '{self.db_path}'}}", encoding="utf-8")
                    cfg.engine.douyin_publish_mode = load_config(str(config_path)).engine.douyin_publish_mode
                    self.assertEqual(cfg.engine.douyin_publish_mode, mode)
                    preview = await self.client.get("/api/publish/douyin-access", params={"account_ids": account})
                    access = preview.json()[str(account)]
                    self.assertEqual(access["channel"], "")
                    self.assertIn(mode, access["reason"])
                    for url, field in (("/api/publish", {"account_id": account}),
                                       ("/api/matrix/publish-batch", {"account_ids": [account]})):
                        response = await self.client.post(url, json={**request, **field})
                        self.assertEqual(response.status_code, 422, response.text)
                        self.assertIn(access["reason"], response.text)
                    if mode == "api":
                        result = await engine._publish_task_locked(task, scheduled=False, expected_account_id=account)
                        self.assertTrue(result["deferred"])
                        self.assertEqual(result["error"], access["reason"])
            cfg.engine.douyin_publish_mode = "auto"
            preview = await self.client.get("/api/publish/douyin-access", params={"account_ids": account})
            self.assertEqual(preview.json()[str(account)]["channel"], "browser")
            browser.assert_not_awaited()
            engine.browser.identity_for.assert_not_called()
        with db.get_session() as session:
            self.assertEqual(list(session.exec(select(PublishTask.id))), [task])

    async def test_douyin_browser_disconnect_after_submit_requires_confirmation(self):
        account = self.add(DouyinAccount(platform="douyin", creator_storage_state="fixture"))
        video = self.root / "fixture.mp4"
        video.write_bytes(b"fixture")
        task = self.add(PublishTask(platform="douyin", account_id=account, media_type="video",
                                   media_json=json.dumps([str(video)])))
        cfg = Config()
        engine = MonitorEngine(cfg, Mock(identity_for=lambda _: object()))

        async def disconnect(*args, on_submit, **kwargs):
            on_submit()
            raise ConnectionError("synthetic disconnect")

        with patch.object(engine, "_native_write_environment_error", return_value=""), patch(
                "app.engine.publish_jobs.publish_douyin", new=AsyncMock(side_effect=disconnect)) as browser:
            await engine._publish_task_locked(task, scheduled=False, expected_account_id=account)
            await engine._publish_task_locked(task, scheduled=False, expected_account_id=account)
            browser.assert_awaited_once()
        with db.get_session() as session:
            self.assertEqual(session.get(PublishTask, task).status, "uncertain")

    async def test_cli_version_check_keeps_installed_binary_until_validation_succeeds(self):
        version = "1.2.3"
        name = f"douyin-open-cli-{version}-windows-amd64.zip"
        buffer = BytesIO()
        with ZipFile(buffer, "w") as archive:
            archive.writestr("douyin-open-cli.exe", b"verified fixture")
        package = buffer.getvalue()
        old = self.root / "douyin-open-cli.exe"
        old.write_bytes(b"previous fixture")

        def fake_download(request):
            if str(request.url) == open_cli.OFFICIAL_VERSION_URL:
                return httpx.Response(200, json={"data": {"latest_version": version}})
            if "SHA256SUMS" in request.url.path:
                return httpx.Response(200, text=f"{sha256(package).hexdigest()}  {name}\n")
            return httpx.Response(200, content=package)

        make_client = httpx.AsyncClient
        with patch("httpx.AsyncClient",
                   side_effect=lambda **kw: make_client(transport=httpx.MockTransport(fake_download), **kw)), patch(
                "app.platforms.douyin.open_cli._detect_release_platform_arch",
                return_value=("windows", "amd64", "zip")), patch.object(
                open_cli.DouyinOpenCliClient, "get_version", new=AsyncMock(side_effect=[
                    (False, "", "fixture does not run"), (True, "1.2.4", ""), (True, version, ""),
                ])):
            for reason in ("原 CLI 已保留", "发行版本不一致"):
                with self.assertRaisesRegex(RuntimeError, reason):
                    await open_cli.install_douyin_open_cli(str(self.root))
                self.assertEqual(old.read_bytes(), b"previous fixture")
            result = await open_cli.install_douyin_open_cli(str(self.root))
        self.assertEqual(result["version"], version)
        self.assertEqual(old.read_bytes(), b"verified fixture")

    async def test_cleanup_reports_pending_reason_and_retries_after_reference_is_fixed(self):
        file = self.root / "retry_1.mp4"
        file.write_bytes(b"fixture")
        content = self.add(ContentRecord(target_id=1, aweme_id="retry", local_path=str(file)))
        stale = self.add(PublishTask(status="draft", media_json="{malformed old data"))
        response = await self.client.post("/api/matrix/media-hub/delete", json={
            "items": [{"source_kind": "monitor", "id": content}], "with_files": True})
        self.assertEqual(response.json()["cleanup_reasons"], {"reference_unavailable": 1})
        self.assertEqual(response.json()["files_pending"], 1)
        self.assertTrue(file.exists())
        diag = await self.client.get("/api/diagnostics/tasks")
        self.assertEqual(diag.json()["file_cleanup_reasons"], {"reference_unavailable": 1})
        with db.get_session() as session:
            old = session.get(PublishTask, stale)
            old.media_json = "[]"
            session.add(old)
            session.commit()
        self.assertEqual(clean_content_media()["files_removed"], 1)
        self.assertFalse(file.exists())
        self.assertEqual(build_job_diagnostics()["file_cleanup_pending"], 0)

    async def test_runtime_symbol_contracts_and_index_etag_revalidation(self):
        from app.services import thumb_cache

        proxy_spec = "://".join(("socks5", "127.0.0.1:10809"))
        self.add(WorkGrowthWatch(account_id=1, platform="douyin", scope_kind="account", enabled=True))
        self.add(ShareDownloadRecord(platform="douyin", source_url="fixture-share", status="done"))
        self.add(ProxyPool(url=proxy_spec, country="CN", region="广东", enabled=True, status="ok"))
        engine = MonitorEngine(Config(), None)
        self.assertEqual(engine._monitor_poll_seconds(), 15)
        proxies, _ = thumb_cache._candidate_proxies_for_thumb("xhs")
        self.assertIn(proxy_spec, proxies)

        dummy_poll = asyncio.create_task(asyncio.Event().wait())
        try:
            engine._publish_poll_task = dummy_poll
            with patch.object(runtime, "engine", engine):
                diag = build_job_diagnostics()
                self.assertTrue(diag["publish_scheduler_running"])
        finally:
            dummy_poll.cancel()
            await asyncio.gather(dummy_poll, return_exceptions=True)

        first_home = await self.client.get("/", headers={"Accept-Encoding": "gzip"})
        self.assertEqual(first_home.status_code, 200)
        self.assertEqual(first_home.headers.get("cache-control"), "no-cache, must-revalidate")
        etag = first_home.headers.get("etag")
        self.assertTrue(etag)
        revalidated = await self.client.get("/", headers={"If-None-Match": etag})
        self.assertEqual(revalidated.status_code, 304)
        api_res = await self.client.get("/api/diagnostics/tasks")
        self.assertEqual(api_res.headers.get("cache-control"), "no-store")

    async def test_database_failure_does_not_delete_monitor_media(self):
        media = self.root / "job_1.mp4"
        media.write_bytes(b"fixture")
        record = self.add(ContentRecord(target_id=1, aweme_id="job", local_path=str(media)))
        with patch.object(Session, "commit", side_effect=RuntimeError("mock commit failure")):
            with self.assertRaisesRegex(RuntimeError, "mock commit failure"):
                await self.client.delete(f"/api/contents/{record}")
        self.assertTrue(media.is_file())
        with db.get_session() as session:
            self.assertIsNotNone(session.get(ContentRecord, record))
            self.assertEqual(session.exec(select(ContentMediaCleanup)).all(), [])

    async def test_collection_download_state_recovers_on_restart(self):
        content = self.add(KeywordCollectionContent(job_id=1, aweme_id="fixture",
                                                    download_status="downloading"))
        engine = MonitorEngine(Config(), None)
        self.assertEqual(engine.recover_interrupted_tasks(), 1)
        with db.get_session() as session:
            self.assertEqual(session.get(KeywordCollectionContent, content).download_status, "skipped")

    async def test_proxy_failure_rolls_back_only_the_new_certificate(self):
        ca = Mock()
        ca.trust_status.return_value = {"trusted": False}
        ca.install_trust.return_value = {"ok": True, "thumbprint": "fixture"}
        ca.uninstall_trust.return_value = {"ok": True}
        proxy = Mock(ca=ca)
        proxy.start = AsyncMock(side_effect=OSError("端口已占用"))
        with patch.object(runtime, "channels_proxy", proxy):
            response = await self.client.post("/api/channels/protocol/proxy/start",
                                              json={"auto_install_cert": True, "enable_system_proxy": True})
        self.assertEqual(response.status_code, 409, response.text)
        ca.uninstall_trust.assert_called_once_with(expected_thumbprint="fixture")

    async def test_media_source_counts_and_pagination(self):
        for n in range(4):
            self.add(ContentRecord(target_id=1, aweme_id=str(n), like_count=n))
        self.add(AccountWork(account_id=self.account("douyin"), platform="douyin", item_id="own"))
        response = await self.client.get("/api/matrix/media-hub", params={
            "source_kind": "monitor", "platform": "douyin", "page_size": 2, "sort": "likes_desc"})
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["source_counts"]["own"], 1)
        self.assertEqual(response.json()["total"], 4)
        self.assertEqual([r["aweme_id"] for r in response.json()["items"]], ["3", "2"])
        last = await self.client.get("/api/matrix/media-hub", params={
            "source_kind": "monitor", "platform": "douyin", "page_size": 2,
            "page": 8, "sort": "likes_desc", "min_likes": 2})
        self.assertEqual(last.json()["source_counts"]["monitor"], 4)
        self.assertEqual(last.json()["total"], 2)
        self.assertEqual(last.json()["page"], 1)

    async def test_default_gallery_keeps_counts_global_order_and_page_transcripts(self):
        stamp = datetime(2026, 1, 1)
        item = self.add(ContentRecord(
            target_id=1, aweme_id="monitor", created_at=stamp, like_count=4))
        self.add(KeywordCollectionContent(
            job_id=1, aweme_id="collection", created_at=stamp, like_count=4))
        self.add(AccountWork(account_id=self.account("douyin"), item_id="own",
                             fetched_at=stamp + timedelta(days=1), like_count=0))
        self.add(ContentRecord(target_id=1, aweme_id="legacy", created_at=stamp, like_count=-1))
        self.add(ContentTranscript(
            source_kind="monitor", source_id=item, item_key="monitor", platform="douyin", status="done"))
        parts = []
        for page in range(1, 4):
            response = await self.client.get("/api/matrix/media-hub", params={"page_size": 1, "page": page})
            self.assertEqual(response.status_code, 200, response.text)
            body = response.json()
            self.assertEqual(body["total"], 3)
            self.assertEqual(body["source_counts"]["monitor"], 2)
            parts.extend(body["items"])
        self.assertEqual([row["aweme_id"] for row in parts], ["own", "monitor", "collection"])
        self.assertEqual(parts[1]["transcript_status"], "done")

    async def test_monitor_pages_filter_legacy_negative_likes_before_count_and_limit(self):
        stamp = datetime(2026, 1, 1)
        for i, likes in enumerate((0, 3, -1)):
            self.add(ContentRecord(target_id=1, aweme_id=str(i), like_count=likes,
                                   created_at=stamp + timedelta(seconds=i)))
        for page, expected in ((1, "1"), (2, "0"), (3, "0")):
            result = await self.client.get("/api/matrix/media-hub", params={
                "source_kind": "monitor", "page_size": 1, "page": page})
            body = result.json()
            self.assertEqual(body["source_counts"]["monitor"], 3)
            self.assertEqual((body["total"], body["pages"]), (2, 2))
            self.assertEqual([item["aweme_id"] for item in body["items"]], [expected])

    async def test_gallery_filters_combine_with_latest_transcript_and_preserve_counts(self):
        created = datetime(2026, 1, 1)
        included = self.add(ContentRecord(target_id=1, aweme_id="fixture", media_type="video",
            like_count=50, download_status="done", local_path="/synthetic/example.mp4", created_at=created))
        newer = self.add(ContentRecord(target_id=1, aweme_id="newer", media_type="video", like_count=60,
            download_status="done", local_path="/synthetic/newer.mp4", created_at=created + timedelta(days=1)))
        for record, status in ((included, "done"), (newer, "done"), (newer, "failed")):
            self.add(ContentTranscript(source_kind="monitor", source_id=record,
                item_key=str(record), platform="douyin", status=status))
        response = await self.client.get("/api/matrix/media-hub", params={
            "page_size": 1, "media_type": "video", "min_likes": 40,
            "local_only": "true", "transcript_only": "true"})
        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        self.assertEqual(body["source_counts"]["monitor"], 2)
        self.assertEqual(body["total"], 1)
        self.assertEqual(body["items"][0]["id"], included)
        self.assertEqual(body["items"][0]["transcript_status"], "done")

    async def test_task_diagnostics_distinguishes_due_delayed_and_uncertain(self):
        now = datetime(2026, 1, 1, 12)
        self.add(PublishTask(created_at=now - timedelta(minutes=40), next_allowed_at=now - timedelta(minutes=10)))
        self.add(PublishTask(scheduled_at=now + timedelta(minutes=1)))
        self.add(PublishTask(next_allowed_at=now + timedelta(minutes=2)))
        self.add(PublishTask(scheduled_at=now - timedelta(minutes=3), scheduled_at_is_utc=False))
        self.add(PublishTask(status="uncertain"))
        self.add(PublishTask(status="failed"))
        report = build_job_diagnostics(now=now)
        self.assertEqual(report["publish_due"], 1)
        self.assertEqual(report["publish_oldest_due_seconds"], 600)
        self.assertEqual(report["publish_uncertain"], 1)
        self.assertEqual(report["publish_failed"], 1)

    async def test_legacy_pending_webhook_excludes_new_and_retargeted_subscriptions(self):
        before, event_time, after = (datetime(2026, 1, day) for day in (1, 2, 3))
        for name, created, updated in (("original", before, before), ("new", after, after),
                                        ("retargeted", before, after)):
            self.add(WebhookSubscription(url=f"https://hooks.example.test/{name}", event_types='["*"]',
                                         created_at=created, updated_at=updated))
        event_id = self.add(WebhookEvent(event_type="fixture", created_at=event_time))
        seen = []

        def respond(request):
            seen.append(request.url.path)
            return httpx.Response(200)

        client = httpx.AsyncClient
        with patch("httpx.AsyncClient", side_effect=lambda **kw: client(
                transport=httpx.MockTransport(respond), **kw)):
            self.assertEqual((await dispatch_event(event_id))["status"], "delivered")
        self.assertEqual(seen, ["/original"])

    async def test_webhook_retries_only_subscribers_without_receipts(self):
        for name in ("first", "retry"):
            self.add(WebhookSubscription(url=f"https://hooks.example.test/{name}", event_types='["*"]'))
        event_id = emit_event("test", {"synthetic": True})
        seen = []

        def respond(request):
            path = request.url.path
            seen.append((path, request.headers["x-creatorhub-idempotency-key"]))
            status = 503 if path == "/retry" and sum(path == name for name, _ in seen) == 1 else 200
            return httpx.Response(status)

        client = httpx.AsyncClient
        with patch("httpx.AsyncClient", side_effect=lambda **kwargs: client(
                transport=httpx.MockTransport(respond), **kwargs)):
            self.assertEqual((await dispatch_event(event_id))["status"], "partial")
            self.assertEqual((await dispatch_event(event_id))["status"], "delivered")
            self.assertEqual((await dispatch_event(event_id))["status"], "delivered")
        self.assertEqual([name for name, _ in seen], ["/first", "/retry", "/retry"])
        self.assertEqual(seen[1][1], seen[2][1])
        self.assertNotEqual(seen[0][1], seen[1][1])

    async def test_webhook_holds_legacy_partial_and_does_not_send_to_new_recipient(self):
        self.add(WebhookSubscription(url="https://hooks.example.test/original", event_types='["*"]'))
        event_id = emit_event("test", {"synthetic": True})
        legacy_id = self.add(WebhookEvent(event_type="test", status="partial", delivered_count=1))
        self.add(WebhookSubscription(url="https://hooks.example.test/new", event_types='["*"]'))
        seen = []

        def respond(request):
            seen.append(request.url.path)
            return httpx.Response(200)

        client = httpx.AsyncClient
        with patch("httpx.AsyncClient", side_effect=lambda **kwargs: client(
                transport=httpx.MockTransport(respond), **kwargs)):
            self.assertEqual((await dispatch_event(legacy_id))["status"], "uncertain")
            self.assertEqual((await dispatch_event(event_id))["status"], "delivered")
        self.assertEqual(seen, ["/original"])

    async def test_live_lead_and_outbox_commit_together(self):
        account = self.account("douyin")
        payload = {"account_id": account, "room_id": "fixture", "user_id": "synthetic"}
        result = await self.client.post("/api/live-leads", json=payload)
        self.assertEqual(result.status_code, 200, result.text)
        with patch("app.api.community.emit_event", side_effect=RuntimeError("outbox fixture failure")):
            with self.assertRaisesRegex(RuntimeError, "outbox fixture failure"):
                await self.client.post("/api/live-leads", json={**payload, "user_id": "must-rollback"})
        with db.get_session() as session:
            self.assertEqual(len(session.exec(select(LiveLead)).all()), 1)
            self.assertEqual(len(session.exec(select(WebhookEvent)).all()), 1)

    async def test_range_failure_restarts_without_promoting_partial_file(self):
        url = "https://media.example.test/video.mp4"
        dest = self.root / "video.mp4"
        partial = self.root / "video.mp4.part"
        partial.write_bytes(b"old")
        validator = self.root / "video.mp4.part.etag"
        validator.write_text(f'{sha256(url.encode()).hexdigest()} "v1"')
        seen = []

        def respond(request):
            seen.append(request.headers.get("range"))
            if len(seen) == 1:
                return httpx.Response(416, headers={"Content-Range": "bytes */2"})
            return httpx.Response(200, content=b"replacement", headers={"ETag": '"v2"'})

        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            downloader = Downloader(str(self.root), "test")
            self.assertEqual(await downloader._download_one(client, url, dest), "")
        self.assertEqual(seen, ["bytes=3-", None])
        self.assertEqual(dest.read_bytes(), b"replacement")
        self.assertFalse(partial.exists())
        self.assertFalse(validator.exists())

    async def test_resume_checks_content_range_and_version(self):
        url = "https://media.example.test/video.mp4"
        dest = self.root / "video.mp4"
        (self.root / "video.mp4.part").write_bytes(b"abc")
        (self.root / "video.mp4.part.etag").write_text(f'{sha256(url.encode()).hexdigest()} "v1"')

        def respond(request):
            self.assertEqual(request.headers["if-range"], '"v1"')
            return httpx.Response(206, content=b"def",
                                  headers={"Content-Range": "bytes 3-5/6", "ETag": '"v1"'})

        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            downloader = Downloader(str(self.root), "test")
            self.assertEqual(await downloader._download_one(client, url, dest), "")
        self.assertEqual(dest.read_bytes(), b"abcdef")

    async def test_feed_collection_and_agent_cleanup_respect_active_references(self):
        from app.models import (
            AgentRun,
            AgentWorkflow,
            FeedDiscovery,
            FeedWork,
            KeywordCollectionJob,
        )

        # 1) FeedWork: rollback safety + PublishTask reference retention + sidecar removal
        feed_shared = self.root / "feed_shared.mp4"
        feed_orphan = self.root / "feed_orphan.mp4"
        feed_cover = self.root / "feed_orphan.cover.jpg"
        for f in (feed_shared, feed_orphan, feed_cover):
            f.write_bytes(b"feed-media")
        w_shared = self.add(FeedWork(
            platform="douyin", item_id="fw_shared", local_path=str(feed_shared), download_status="done",
        ))
        w_orphan = self.add(FeedWork(
            platform="douyin", item_id="fw_orphan", local_path=str(feed_orphan), download_status="done",
        ))
        self.add(FeedDiscovery(work_id=w_orphan, platform="douyin", account_id=1))
        self.add(PublishTask(status="draft", media_json=json.dumps([str(feed_shared)])))

        with patch.object(Session, "commit", side_effect=RuntimeError("feed commit abort")):
            with self.assertRaisesRegex(RuntimeError, "feed commit abort"):
                await self.client.delete(f"/api/feed-works/{w_orphan}", params={"with_file": "true"})
        self.assertTrue(feed_orphan.is_file())

        res_feed = await self.client.post("/api/feed-works/batch-delete", json={
            "work_ids": [w_shared, w_orphan],
            "with_file": True,
        })
        self.assertEqual(res_feed.status_code, 200, res_feed.text)
        self.assertEqual(res_feed.json()["deleted"], 2)
        self.assertTrue(feed_shared.is_file())
        self.assertFalse(feed_orphan.exists())
        self.assertFalse(feed_cover.exists())

        # 2) KeywordCollectionJob: with_files=true respects FeedWork reference & cleans unreferenced media
        col_shared = self.root / "col_shared.mp4"
        col_orphan = self.root / "col_orphan.mp4"
        col_shared.write_bytes(b"col-shared")
        col_orphan.write_bytes(b"col-orphan")
        job_id = self.add(KeywordCollectionJob(
            platform="douyin", account_id=1, keywords='["测试"]', status="done",
        ))
        c_shared = self.add(KeywordCollectionContent(
            job_id=job_id, platform="douyin", aweme_id="col_s",
            local_path=str(col_shared), download_status="done",
        ))
        self.add(KeywordCollectionContent(
            job_id=job_id, platform="douyin", aweme_id="col_o",
            local_path=str(col_orphan), download_status="done",
        ))
        tr_col = self.add(ContentTranscript(
            source_kind="collection", source_id=c_shared, item_key="col_s", platform="douyin", status="done",
        ))
        self.add(FeedWork(
            platform="douyin", item_id="fw_ref_col", local_path=str(col_shared), download_status="done",
        ))
        res_col = await self.client.delete(f"/api/collections/{job_id}", params={"with_files": "true"})
        self.assertEqual(res_col.status_code, 200, res_col.text)
        self.assertTrue(col_shared.is_file())
        self.assertFalse(col_orphan.exists())
        with db.get_session() as session:
            self.assertIsNone(session.get(ContentTranscript, tr_col))

        # 3) Agent conversation delete: cleans unreferenced AGENT_UPLOAD_DIR files, never external or referenced
        agent_dir = self.root / "agent_uploads"
        agent_dir.mkdir(parents=True, exist_ok=True)
        up_orphan = agent_dir / "up_orphan.mp4"
        up_shared = agent_dir / "up_shared.mp4"
        ext_user = self.root / "external_user_asset.mp4"
        for f in (up_orphan, up_shared, ext_user):
            f.write_bytes(b"agent-asset")
        self.add(AgentWorkflow(
            id="wf-keep",
            run_id="run-keep",
            status="draft",
            plan_json=json.dumps({"steps": [{"media_paths": [str(up_shared)]}]}),
        ))
        self.add(AgentRun(
            id="run-drop",
            request_hash="hash-drop",
            conversation_id="conv-drop",
            status="done",
            prompt="test",
            attachments_json=json.dumps([
                {"path": str(up_orphan), "source": "upload"},
                {"path": str(up_shared), "source": "upload"},
                {"path": str(ext_user), "source": "local"},
            ]),
        ))
        with patch("app.agent.api.AGENT_UPLOAD_DIR", agent_dir):
            res_conv = await self.client.delete("/api/agent/conversations/conv-drop")
        self.assertEqual(res_conv.status_code, 200, res_conv.text)
        self.assertFalse(up_orphan.exists())
        self.assertTrue(up_shared.is_file())
        self.assertTrue(ext_user.is_file())

    async def test_core_dml_bumps_change_seq_and_matrix_overview_groups_7d_counts(self):
        from sqlalchemy import delete as sa_delete, update as sa_update
        from app.models import CommentRecord, FollowEdge

        aid = self.account("douyin")
        seq_before = db.get_db_change_seq()
        with db.get_session() as session:
            session.bulk_insert_mappings(FollowEdge, [
                {"account_id": aid, "platform": "douyin", "direction": "fan", "uid": "u1", "nickname": "粉丝1"},
                {"account_id": aid, "platform": "douyin", "direction": "fan", "uid": "u2", "nickname": "粉丝2"},
            ])
            session.commit()
        seq_after_bulk = db.get_db_change_seq()
        self.assertGreater(seq_after_bulk, seq_before)

        with db.get_session() as session:
            session.execute(
                sa_update(FollowEdge).where(FollowEdge.account_id == aid).values(nickname="回滚测试")
            )
            session.rollback()
        self.assertEqual(db.get_db_change_seq(), seq_after_bulk)

        with db.get_session() as session:
            session.execute(sa_delete(FollowEdge).where(FollowEdge.account_id == aid, FollowEdge.uid == "u2"))
            session.commit()
        self.assertGreater(db.get_db_change_seq(), seq_after_bulk)

        now = datetime.utcnow()
        three_days_ago = now - timedelta(days=3)
        self.add(ContentRecord(target_id=1, platform="douyin", aweme_id="dy_now", created_at=now))
        self.add(KeywordCollectionContent(job_id=1, platform="douyin", aweme_id="dy_col_3d", created_at=three_days_ago))
        self.add(ContentRecord(target_id=1, platform="xhs", aweme_id="xhs_now", created_at=now))
        self.add(CommentRecord(platform="douyin", aweme_id="dy_now", comment_id="c1", created_at=now))
        self.add(CommentRecord(platform="xhs", aweme_id="xhs_now", comment_id="c2", created_at=three_days_ago))

        all_ov = (await self.client.get("/api/matrix/overview")).json()
        self.assertEqual(sum(all_ov["series_7d"]["contents"]), 3)
        self.assertEqual(all_ov["series_7d"]["contents"][-1], 2)
        self.assertEqual(all_ov["series_7d"]["contents"][-4], 1)
        self.assertEqual(sum(all_ov["series_7d"]["comments"]), 2)
        dy_strip = next(item for item in all_ov["platform_strip"] if item["platform"] == "douyin")
        self.assertGreaterEqual(dy_strip["today_contents"], 1)
        self.assertGreaterEqual(dy_strip["today_comments"], 1)

        dy_ov = (await self.client.get("/api/matrix/overview", params={"platform": "douyin"})).json()
        self.assertEqual(sum(dy_ov["series_7d"]["contents"]), 2)
        self.assertEqual(sum(dy_ov["series_7d"]["comments"]), 1)

    async def test_housekeeping_prunes_logs_archived_publishes_thumbs_and_stdio_log(self):
        import time as time_mod
        from app.logging_setup import _cap_unrotated_stdio_logs
        from app.models import AccountOperationLog, CommentTask, NotificationDeliveryLog
        from app.operations import prune_operation_logs
        from app.services import thumb_cache

        now = datetime(2026, 12, 28, 12, 0, 0)
        old_op = self.add(AccountOperationLog(
            platform="douyin", account_id=1, task_type="monitor", action="scan", status="ok",
            created_at=now - timedelta(days=40),
        ))
        fresh_op = self.add(AccountOperationLog(
            platform="douyin", account_id=1, task_type="monitor", action="scan", status="ok",
            created_at=now - timedelta(days=2),
        ))
        old_notif = self.add(NotificationDeliveryLog(
            channel_id=1, channel_type="webhook", event_type="test", status="ok",
            created_at=now - timedelta(days=100),
        ))
        old_arch_pub = self.add(PublishTask(
            platform="douyin", status="done", archived=True,
            created_at=now - timedelta(days=100), done_at=now - timedelta(days=95),
        ))
        recent_arch_pub = self.add(PublishTask(
            platform="douyin", status="done", archived=True,
            created_at=now - timedelta(days=15), done_at=now - timedelta(days=14),
        ))
        old_active_pub = self.add(PublishTask(
            platform="douyin", status="done", archived=False,
            created_at=now - timedelta(days=120), done_at=now - timedelta(days=119),
        ))
        dedup_comment_task = self.add(CommentTask(
            platform="douyin", account_id=1, aweme_id="aw1", target_comment_id="cmt_dedup",
            status="done", archived=True, created_at=now - timedelta(days=180),
        ))

        res_prune = prune_operation_logs(
            retention_days=30, max_rows=500, archived_publish_days=90, now=now,
        )
        self.assertEqual(res_prune["operation_logs_removed"], 1)
        self.assertEqual(res_prune["notification_logs_removed"], 1)
        self.assertEqual(res_prune["archived_publishes_removed"], 1)
        with db.get_session() as session:
            self.assertIsNone(session.get(AccountOperationLog, old_op))
            self.assertIsNotNone(session.get(AccountOperationLog, fresh_op))
            self.assertIsNone(session.get(NotificationDeliveryLog, old_notif))
            self.assertIsNone(session.get(PublishTask, old_arch_pub))
            self.assertIsNotNone(session.get(PublishTask, recent_arch_pub))
            self.assertIsNotNone(session.get(PublishTask, old_active_pub))
            # CommentTask(archived=True) MUST remain intact for permanent auto-comment deduplication
            self.assertIsNotNone(session.get(CommentTask, dedup_comment_task))

        thumbs_dir = self.root / "thumbs"
        bucket = thumbs_dir / "ab"
        bucket.mkdir(parents=True, exist_ok=True)
        now_ts = time_mod.time()
        stale_part = bucket / "stale.part"
        expired_img = bucket / "expired.jpg"
        older_big = bucket / "older.jpg"
        newer_big = bucket / "newer.jpg"
        stale_part.write_bytes(b"p" * 1024)
        expired_img.write_bytes(b"e" * 1024)
        older_big.write_bytes(b"o" * (700 * 1024))
        newer_big.write_bytes(b"n" * (700 * 1024))
        os.utime(stale_part, (now_ts - 7200, now_ts - 7200))
        os.utime(expired_img, (now_ts - 50 * 86400, now_ts - 50 * 86400))
        os.utime(older_big, (now_ts - 3 * 86400, now_ts - 3 * 86400))
        os.utime(newer_big, (now_ts - 60, now_ts - 60))
        with patch("app.services.thumb_cache._thumbs_root", return_value=thumbs_dir):
            t_res = thumb_cache.prune_thumb_cache(max_age_days=45, max_total_mb=1, now_ts=now_ts)
        self.assertEqual(t_res["files_removed"], 3)
        self.assertFalse(stale_part.exists())
        self.assertFalse(expired_img.exists())
        self.assertFalse(older_big.exists())
        self.assertTrue(newer_big.is_file())

        log_dir = self.root / "logs"
        log_dir.mkdir(parents=True, exist_ok=True)
        stdio_log = log_dir / "local-service.log"
        stdio_log.write_bytes((b"x" * (1200 * 1024)) + b"\nKEEP_LATEST_TAIL_LINE\n")
        capped = _cap_unrotated_stdio_logs(log_dir, max_bytes=1024 * 1024, keep_bytes=64 * 1024)
        self.assertEqual(capped, 1)
        self.assertLessEqual(stdio_log.stat().st_size, 64 * 1024)
        self.assertTrue(stdio_log.read_bytes().endswith(b"KEEP_LATEST_TAIL_LINE\n"))


class LocalArtifactsTests(TestCase):
    def test_upload_transcode_progress_resets_stall_but_respects_hard_cap(self):
        with patch("app.platforms._upload_wait._now", return_value=10.0):
            tracker = UploadProgressTracker(300, min_stall=30, max_stall=120)
        tracker.note_activity("10%", phase="uploading", now=40)
        tracker.note_activity("10%", phase="uploading", now=90)
        self.assertEqual(tracker.timeout_reason(now=145), "stalled")
        tracker.note_activity("transcoding", phase="transcoding", now=140)
        self.assertEqual(tracker.timeout_reason(now=145), "")
        tracker.note_pulse(now=305)
        self.assertEqual(tracker.timeout_reason(now=310), "hard_cap")

    def test_new_database_uses_private_file_permissions(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "private.sqlite3"
            engine = db.init_db(str(path))
            try:
                if os.name != "nt":
                    self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            finally:
                engine.dispose()

    def test_invalid_venv_is_rejected_before_service_launch(self):
        with TemporaryDirectory() as directory:
            with self.assertRaisesRegex(RuntimeError, r"\.venv 已失效"):
                verify_venv_python(Path(directory) / "not-an-interpreter")

    def test_asr_shared_channel_rejects_nonloopback_http(self):
        draft = TranscriptSettings(asr_source="channel", asr_mode="openai_whisper", asr_model="fixture")
        with patch("app.transcript.config.get_transcript_settings", return_value=draft):
            for endpoint in ("https://model.example.test", "http://127.0.0.1:9000"):
                with patch("app.transcript.config.get_agent_channel_settings",
                           return_value=AgentSettings(base_url=endpoint)):
                    self.assertEqual(resolve_runtime_asr()["base_url"], endpoint)
            with patch("app.transcript.config.get_agent_channel_settings",
                       return_value=AgentSettings(base_url="http://model.example.test")):
                with self.assertRaisesRegex(ValueError, "HTTPS"):
                    resolve_runtime_asr()

    def test_preview_preserves_existing_user_directory(self):
        with TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            target = root / "existing"
            target.mkdir()
            marker = target / "work.txt"
            marker.write_text("preserve")
            with patch("preview.build_preview.ROOT", root):
                with self.assertRaisesRegex(ValueError, "refusing"):
                    build(target)
                (target / ".creatorhub-preview").touch()
                with patch("preview.build_preview._build_files", side_effect=RuntimeError("mock build failure")):
                    with self.assertRaisesRegex(RuntimeError, "mock build failure"):
                        build(target)
            self.assertEqual(marker.read_text(), "preserve")

    def test_backup_is_private_and_contains_recoverable_database(self):
        with TemporaryDirectory() as directory:
            home = Path(directory)
            for name in ("backups", "runtime", "data"):
                (home / name).mkdir()
            (home / "config.yaml").write_text("storage: {db_path: data/store.sqlite3}", encoding="utf-8")
            with closing(sqlite3.connect(home / "data" / "store.sqlite3")) as database:
                database.executescript("CREATE TABLE fixture(id INTEGER); INSERT INTO fixture VALUES (7);")
            path = snapshot(home)
            if os.name != "nt":
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            with ZipFile(path) as archive:
                archive.extract("database.db", home / "runtime")
            with closing(sqlite3.connect(home / "runtime" / "database.db")) as database:
                self.assertEqual(database.execute("SELECT id FROM fixture").fetchone(), (7,))

    def test_model_http_only_allows_loopback(self):
        for base_url in ("http://localhost:8080", "http://127.0.0.1:8080", "http://[::1]:8080",
                         "https://model.example.test"):
            model = ModelSession(AgentSettings(base_url=base_url), "system", "fixture")
            self.assertTrue(model.request([])[0].startswith(base_url))
        model = ModelSession(AgentSettings(base_url="http://model.example.test"), "system", "fixture")
        with self.assertRaises(ModelError):
            model.request([])

    def test_interrupted_upgrade_rolls_back_column_and_retries(self):
        with TemporaryDirectory() as directory:
            path = str(Path(directory) / "legacy.sqlite3")
            engine = db.init_db(path)
            with db.get_session() as session:
                due = datetime(2030, 1, 1)
                session.add(PublishTask(title="已知 UTC 延迟", scheduled_at=due, next_allowed_at=due))
                session.add(PublishTask(title="旧用户预约", scheduled_at=due))
                session.commit()
            with engine.begin() as connection:
                connection.exec_driver_sql("ALTER TABLE publishtask DROP COLUMN scheduled_at_is_utc")
            engine.dispose()
            original = db._auto_migrate

            def interrupt(connection):
                original(connection)
                raise RuntimeError("模拟进程在回填前中断")

            with patch.object(db, "_auto_migrate", side_effect=interrupt), self.assertRaises(RuntimeError):
                db.init_db(path)
            columns = inspect(db._engine).get_columns("publishtask")
            self.assertNotIn("scheduled_at_is_utc", {col["name"] for col in columns})
            db._engine.dispose()
            engine = db.init_db(path)
            try:
                with db.get_session() as session:
                    rows = session.exec(select(PublishTask).order_by(PublishTask.id)).all()
                    self.assertEqual([(row.scheduled_at_is_utc, row.status) for row in rows],
                                     [(True, "pending"), (False, "draft")])
            finally:
                engine.dispose()

    def test_data_lock_releases_for_subsequent_service(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "service.lock"
            with lock_file(path):
                with self.assertRaises(OSError):
                    lock_file(path)
            with lock_file(path) as lock:
                self.assertFalse(lock.closed)

    def test_legacy_two_column_appsetting_upgrades_cleanly(self):
        with TemporaryDirectory() as directory:
            legacy_path = Path(directory) / "legacy_appsetting.sqlite3"
            with closing(sqlite3.connect(legacy_path)) as conn:
                conn.executescript(
                    "CREATE TABLE appsetting (key TEXT PRIMARY KEY, value TEXT NOT NULL);"
                    "INSERT INTO appsetting (key, value) VALUES ('theme', 'dark');"
                )
            upgraded = db.init_db(str(legacy_path))
            try:
                with closing(sqlite3.connect(legacy_path)) as conn:
                    fp = conn.execute(
                        "SELECT value FROM appsetting WHERE key = '_schema_fingerprint'"
                    ).fetchone()
                    self.assertIsNotNone(fp)
                    self.assertTrue(bool(fp[0]))
            finally:
                upgraded.dispose()

    def test_demo_workbooks_can_be_opened(self):
        with TemporaryDirectory() as directory:
            dest = Path(directory) / "exports"
            build_demo_exports(dest)
            self.assertEqual(len(list(dest.glob("*.xlsx"))), 3)
            for path in dest.glob("*.xlsx"):
                with self.subTest(name=path.name):
                    workbook = load_workbook(path, read_only=True)
                    try:
                        self.assertEqual(workbook.active.title, "演示数据")
                        self.assertEqual(len(list(workbook.active.values)), 2)
                    finally:
                        workbook.close()
