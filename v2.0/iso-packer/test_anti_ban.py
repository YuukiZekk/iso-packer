"""Upload rules that keep the cloud account from being flagged.

- One ISO at a time: the next disc waits until CD2 confirms the last upload.
- Auto pull does not run ahead of that upload.
- After Finish, the cloud file's name and size are compared once.
- File changes outside the folders this service watches are ignored.
"""
from __future__ import annotations

import copy
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import app
from test_support import setUpModule, tearDownModule  # noqa: F401


class ImmediateTimer:
    def __init__(self, _delay, callback):
        self.callback = callback

    def start(self):
        self.callback()

    def is_alive(self):
        return False


class AntiBanUploadTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.cfg = copy.deepcopy(app.DEFAULT_CONFIG)
        self.cfg.update({
            "enabled": True, "cd2_transfer_enabled": True, "cd2_wait_upload_complete": True,
            "cd2_upload_schedule_enabled": False,
            "cd2_mount_root": str(self.root / "cloud"), "cd2_target_dir": str(self.root / "cloud" / "mkiso"),
            "cd2_path_aliases": [{"local": str(self.root / "cloud"), "remote": "/115"}],
            "cd2_remote_source_dirs": ["/115/source"],
        })
        self.data = {"items": {}, "active": None, "events": [], "cd2": {}}
        for name, value in {"state": self.data, "_process_config": self.cfg, "worker_started": True,
                            "save_state_locked": lambda: None, "log": lambda *_: None}.items():
            manager = patch.object(app, name, value)
            manager.start()
            self.addCleanup(manager.stop)

    def waiting_upload(self, name="First.iso"):
        self.data["items"]["/watch/First"] = {"status": "waiting_cd2_upload", "target": f"/cloud/mkiso/{name}"}

    def test_next_disc_waits_for_previous_upload(self):
        self.assertIsNone(app.previous_upload_pending(self.cfg))
        self.waiting_upload()
        self.assertEqual(app.previous_upload_pending(self.cfg), "/cloud/mkiso/First.iso")
        self.assertIsNone(app.previous_upload_pending(dict(self.cfg, cd2_wait_upload_complete=False)))

    def test_scan_does_not_start_a_second_disc_while_one_is_uploading(self):
        self.waiting_upload()
        candidate = self.root / "watch" / "Second"
        for folder in ("PLAYLIST", "STREAM", "CLIPINF"):
            (candidate / "BDMV" / folder).mkdir(parents=True)
        for name in ("index.bdmv", "MovieObject.bdmv"):
            (candidate / "BDMV" / name).write_bytes(b"disc")
        key = str(candidate.resolve())
        self.data["items"][key] = {"status": "ready", "last_changed": "2000-01-01 00:00:00"}
        for name, value in {"fetch_cd2_uploads": lambda _cfg: ({}, {"connected": True}),
                            "check_waiting_cd2_uploads": lambda *_: None,
                            "reconcile_cd2_auto_pull_claims": lambda *_: None,
                            "maybe_auto_pull_cd2_candidate": lambda *_: None,
                            "get_candidates": lambda *_: [candidate]}.items():
            manager = patch.object(app, name, value)
            manager.start()
            self.addCleanup(manager.stop)
        self.cfg.update(watch_dir=str(self.root / "watch"), output_dir=str(self.root / "output"))
        with patch.object(app, "process_item") as process, patch.object(app, "seconds_between", return_value=10 ** 6):
            app.scan_once(self.cfg)  # first sight records the folder signature
            app.scan_once(self.cfg)  # unchanged and stable: would start now
        self.assertEqual(self.data["items"][key]["status"], "ready")
        process.assert_not_called()
        self.assertIn("等上一个 ISO 上传完成", self.data["items"][key]["error"])

    def test_deferred_upload_waits_for_previous_upload(self):
        self.waiting_upload()
        self.data["items"]["/watch/Second"] = {"status": "waiting_upload_window"}
        with patch.object(app, "process_item") as process:
            app.resume_deferred_uploads(self.cfg)
        process.assert_not_called()

    def test_auto_pulled_disc_counts_until_uploaded(self):
        item = {"cd2_pull_mode": "auto", "cd2_pull_source": "/115/source/Movie", "cd2_pull_dest": "/115/watch",
                "cd2_pull_finished_at": "2026-10-22 10:00:00", "status": "waiting_cd2_upload"}
        self.data["items"]["/watch/Movie"] = item
        self.assertEqual(app.cd2_auto_pull_active_count(), 1)
        item["status"] = "transfer_done"
        self.assertEqual(app.cd2_auto_pull_active_count(), 0)

    def finished_item(self, cloud_size):
        target = self.root / "cloud" / "mkiso" / "Movie.iso"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"x" * cloud_size)
        item = {"status": "waiting_cd2_upload", "target": str(target),
                "cd2_upload_claim": {"generation": "g1", "expected_size": 10, "upload_key": "k1"}}
        self.data["items"]["/watch/Movie"] = item
        upload = {"key": "k1", "path": "/115/mkiso/Movie.iso", "status": "Finish", "status_enum": "5", "total": 10}
        with patch.object(app, "cd2_upload_claim_accepts", return_value=True), \
             patch.object(app, "cd2_upload_terminal_evidence", return_value=None):
            app.check_waiting_cd2_uploads(self.cfg, {"/115/mkiso/Movie.iso": upload},
                                          {"connected": True, "checked_at": "t1", "upload_queue_complete": True})
        return item

    def test_finish_with_matching_size_completes(self):
        self.assertEqual(self.finished_item(10)["status"], "transfer_done")

    def test_finish_with_wrong_cloud_size_fails(self):
        item = self.finished_item(9)
        self.assertEqual(item["status"], "transfer_failed")
        self.assertIn("不一致", item["error"])

    def test_finish_not_yet_visible_retries_later_instead_of_every_scan(self):
        target = self.root / "cloud" / "mkiso" / "Late.iso"
        item = {"status": "waiting_cd2_upload", "target": str(target),
                "cd2_upload_claim": {"generation": "g1", "expected_size": 10, "upload_key": "k1"}}
        self.data["items"]["/watch/Late"] = item
        upload = {"key": "k1", "path": "/115/mkiso/Late.iso", "status": "Finish", "status_enum": "5", "total": 10}
        calls = []

        def matches(*args):
            calls.append(args)
            return None, "刷新后网盘目录里还看不到这个文件"

        with patch.object(app, "cd2_upload_claim_accepts", return_value=True), \
             patch.object(app, "cd2_upload_terminal_evidence", return_value=None), \
             patch.object(app, "cloud_iso_matches", side_effect=matches):
            for checked_at in ("t1", "t2"):
                app.check_waiting_cd2_uploads(self.cfg, {"/115/mkiso/Late.iso": upload},
                                              {"connected": True, "checked_at": checked_at, "upload_queue_complete": True})
        self.assertEqual(item["status"], "waiting_cd2_upload")
        self.assertEqual(len(calls), 1)

    def test_nas_and_own_file_changes_do_not_trigger_cloud_refresh(self):
        self.cfg["cd2_refresh_enabled"] = True
        with patch.object(app.threading, "Timer", ImmediateTimer), \
             patch.object(app, "scan_once") as scan, patch.object(app, "refresh_cd2_directory") as refresh, \
             patch.object(app, "recheck_waiting_cd2_uploads") as recheck:
            for path in ("/115/nas/Other.iso", "/115/mkiso/Movie.iso"):
                app.schedule_cd2_push_recheck(self.cfg, {"type": "FILE_SYSTEM_CHANGE", "path": path})
            refresh.assert_not_called()
            scan.assert_not_called()
            recheck.assert_not_called()
            app.schedule_cd2_push_recheck(self.cfg, {"type": "FILE_SYSTEM_CHANGE", "path": "/115/source/Movie"})
        refresh.assert_called_once()
        scan.assert_called_once()


if __name__ == "__main__":
    unittest.main()
