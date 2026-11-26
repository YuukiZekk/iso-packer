from __future__ import annotations

import copy
import json
import os
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import app
from test_support import setUpModule, tearDownModule  # noqa: F401


import test_support
from upload_control import BEIJING, parse_manual_until, parse_rapid_schedule, rapid_pause_windows, upload_control_status


class UploadScheduleTests(unittest.TestCase):
    def at(self, value):
        return datetime.fromisoformat(value).replace(tzinfo=BEIJING)

    def test_default_avoids_nas_rapid_upload_every_six_hours(self):
        cfg = dict(app.DEFAULT_CONFIG, cd2_upload_schedule_enabled=True)
        windows = upload_control_status(cfg, current=self.at("2026-10-22T03:00"))["windows"]
        self.assertEqual([w["start"] + "-" + w["end"] for w in windows],
                         ["00:00-02:00", "06:00-08:00", "12:00-14:00", "18:00-20:00"])
        status = upload_control_status(cfg, current=self.at("2026-10-22T06:30"))
        self.assertTrue(status["effective_paused"])
        self.assertEqual(status["reason"], "schedule")
        self.assertEqual(status["next_transition"], "2026-10-22T08:00:00+08:00")
        status = upload_control_status(cfg, current=self.at("2026-10-22T08:00"))
        self.assertFalse(status["effective_paused"])
        self.assertEqual(status["next_transition"], "2026-10-22T12:00:00+08:00")
        self.assertEqual(status["scope"], "own_uploads")

    def test_schedule_off_never_pauses(self):
        cfg = dict(app.DEFAULT_CONFIG, cd2_upload_schedule_enabled=False)
        status = upload_control_status(cfg, current=self.at("2026-10-22T00:30"))
        self.assertFalse(status["effective_paused"])
        self.assertEqual(status["windows"], [])

    def test_gap_that_crosses_midnight(self):
        self.assertEqual(rapid_pause_windows(7, 4)[-1], {"start": "21:00", "end": "01:00"})
        cfg = {"cd2_upload_schedule_enabled": True, "cd2_upload_rapid_interval_hours": 7, "cd2_upload_safe_gap_hours": 4}
        self.assertTrue(upload_control_status(cfg, current=self.at("2026-10-22T23:30"))["effective_paused"])
        self.assertFalse(upload_control_status(cfg, current=self.at("2026-10-22T20:59"))["effective_paused"])
        self.assertFalse(upload_control_status(cfg, current=self.at("2026-10-23T04:00"))["effective_paused"])

    def test_utc_host_time_is_converted_to_beijing(self):
        cfg = dict(app.DEFAULT_CONFIG, cd2_upload_schedule_enabled=True)
        status = upload_control_status(cfg, current=datetime(2026, 10, 21, 22, 30, tzinfo=timezone.utc))
        self.assertTrue(status["effective_paused"])
        self.assertEqual(status["next_transition"], "2026-10-22T08:00:00+08:00")

    def test_manual_until_and_schedule_use_union(self):
        cfg = dict(app.DEFAULT_CONFIG, cd2_upload_schedule_enabled=True, cd2_upload_manual_paused=True,
                   cd2_upload_manual_until="2026-10-22T07:00:00+08:00")
        status = upload_control_status(cfg, current=self.at("2026-10-22T06:15"))
        self.assertEqual(status["reason"], "manual_and_schedule")
        self.assertEqual(status["next_transition"], "2026-10-22T08:00:00+08:00")
        status = upload_control_status(cfg, current=self.at("2026-10-22T07:30"))
        self.assertFalse(status["manual_paused"])
        self.assertTrue(status["effective_paused"])

    def test_manual_until_validation_and_naive_beijing(self):
        current = self.at("2026-10-22T12:00")
        self.assertEqual(parse_manual_until("2026-10-22T13:00", current=current).isoformat(), "2026-10-22T13:00:00+08:00")
        for invalid in ("bad", "2026-10-22", "2026-10-22T11:59", "2026-10-22T12:00"):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                parse_manual_until(invalid, current=current)

    def test_invalid_schedule_is_rejected(self):
        self.assertEqual(parse_rapid_schedule("6", "2"), (6, 2))
        for interval, gap in ((0, 1), (25, 2), (6, 0), (6, 6), (6, 7), ("x", 2), (6, "1.5")):
            with self.subTest(interval=interval, gap=gap), self.assertRaises(ValueError):
                parse_rapid_schedule(interval, gap)


class FakeUploadClient:
    def __init__(self):
        self.uploads = {
            "project": {"destPath": "/115/mkiso/Movie.iso", "statusEnum": 3},
            "other": {"destPath": "/115/Document.zip", "statusEnum": 7},
            "nas": {"destPath": "/115/nas/Other.iso", "statusEnum": 3},
            "user-paused": {"destPath": "/115/mkiso/Paused.iso", "statusEnum": 4},
            "finished": {"destPath": "/115/mkiso/Done.iso", "statusEnum": 5},
        }
        self.pause_calls = []
        self.resume_calls = []
        self.confirm_pause = True
        self.offline = False

    def get_upload_file_list(self, **kwargs):
        if self.offline:
            raise OSError("offline")
        return SimpleNamespace(totalCount=len(self.uploads), uploadFiles=[SimpleNamespace(key=key, status="", transferedBytes=0, size=100, **info) for key, info in self.uploads.items()])

    def pause_upload_files(self, keys):
        self.pause_calls.append(list(keys))
        if self.confirm_pause:
            for key in keys:
                self.uploads[key]["statusEnum"] = 4

    def resume_upload_files(self, keys):
        self.resume_calls.append(list(keys))
        for key in keys:
            self.uploads[key]["statusEnum"] = 3


class UploadControllerTests(unittest.TestCase):
    def setUp(self):
        self.original = {name: getattr(app, name) for name in ("state", "APP_DIR", "CONFIG_PATH", "STATE_PATH", "LOG_PATH", "_process_config", "_worker_process_child", "worker_started")}
        self.directory = tempfile.TemporaryDirectory(prefix="iso-upload-control-")
        self.root = Path(self.directory.name)
        app.APP_DIR = self.root
        app.CONFIG_PATH = self.root / "config.json"
        app.STATE_PATH = self.root / "state.json"
        app.LOG_PATH = self.root / "test.log"
        app.state = {"items": {}, "active": None, "events": [], "cd2": {}}
        app._worker_process_child = False
        self.cfg = copy.deepcopy(app.DEFAULT_CONFIG)
        self.cfg.update({"cd2_api_enabled": True, "cd2_upload_manual_paused": True, "cd2_upload_schedule_enabled": False,
                         "cd2_mount_root": str(self.root / "mount"), "cd2_target_dir": str(self.root / "mount" / "mkiso"),
                         "cd2_path_aliases": [{"local": str(self.root / "mount"), "remote": "/115"}],
                         "output_dir": str(self.root / "output"), "watch_dir": str(self.root / "watch"),
                         "web_secret_key": "test-secret", "enabled": False})
        for directory in ("mount", "output", "watch"):
            (self.root / directory).mkdir()
        app._process_config = self.cfg
        self.client = FakeUploadClient()
        self.environment = patch.dict(os.environ, {"ISO_PACKER_DISABLE_CD2_STATUS_POLL": "0", "ISO_PACKER_DISABLE_AUTH": "1"})
        self.environment.start()
        self.mock_client = patch.object(app, "get_cd2_client", return_value=self.client)
        self.mock_client.start()

    def tearDown(self):
        self.mock_client.stop()
        self.environment.stop()
        for name, value in self.original.items():
            setattr(app, name, value)
        self.directory.cleanup()

    def test_pause_only_own_uploads_and_preserve_user_pauses(self):
        result = app.reconcile_upload_control(self.cfg)
        self.assertEqual(self.client.pause_calls, [["project"]])
        self.assertEqual(self.client.uploads["nas"]["statusEnum"], 3)
        self.assertEqual(self.client.uploads["other"]["statusEnum"], 7)
        self.assertTrue(result["remote_pause_confirmed"])
        self.assertEqual(result["owned_paused_count"], 1)
        self.cfg["cd2_upload_manual_paused"] = False
        result = app.reconcile_upload_control(self.cfg)
        self.assertEqual(self.client.resume_calls, [["project"]])
        self.assertEqual(self.client.uploads["user-paused"]["statusEnum"], 4)
        self.assertEqual(result["owned_paused_count"], 0)

    def test_rpc_return_is_not_pause_confirmation(self):
        self.client.confirm_pause = False
        result = app.reconcile_upload_control(self.cfg)
        self.assertFalse(result["remote_pause_confirmed"])
        self.assertEqual(result["pending_upload_count"], 1)

    def test_new_own_uploads_are_paused_during_next_reconciliation(self):
        app.reconcile_upload_control(self.cfg)
        self.client.uploads["later"] = {"destPath": "/115/mkiso/Later.iso", "statusEnum": 3}
        self.client.uploads["nas-later"] = {"destPath": "/115/nas/Later.iso", "statusEnum": 3}
        app.reconcile_upload_control(self.cfg)
        self.assertEqual(self.client.pause_calls[-1], ["later"])

    def test_owned_pause_survives_state_reload(self):
        app.reconcile_upload_control(self.cfg)
        saved = json.loads(app.STATE_PATH.read_text(encoding="utf-8"))
        app.state = {"items": {}, "cd2": {}}
        app.load_state()
        self.assertEqual(app.state["cd2"]["upload_control_owned"], saved["cd2"]["upload_control_owned"])
        self.cfg["cd2_upload_manual_paused"] = False
        app.reconcile_upload_control(self.cfg)
        self.assertEqual(self.client.resume_calls[-1], ["project"])

    def test_vanished_or_reused_key_is_dropped_without_resuming(self):
        self.client.uploads["second"] = {"destPath": "/115/mkiso/Second.iso", "statusEnum": 3}
        app.reconcile_upload_control(self.cfg)
        self.client.uploads.pop("project")
        self.client.uploads["second"]["destPath"] = "/115/Unrelated.zip"
        self.cfg["cd2_upload_manual_paused"] = False
        result = app.reconcile_upload_control(self.cfg)
        self.assertEqual(self.client.resume_calls, [])
        self.assertEqual(result["owned_paused_count"], 0)

    def test_disconnect_keeps_local_gate_and_never_claims_confirmed(self):
        self.client.offline = True
        result = app.reconcile_upload_control(self.cfg)
        self.assertTrue(result["effective_paused"])
        self.assertFalse(result["remote_pause_confirmed"])
        self.assertIn("offline", result["last_error"])

    def test_paused_transfer_preserves_iso_without_touching_mount(self):
        source = self.root / "output" / "Movie.iso"
        source.write_bytes(b"local-iso")
        with patch.object(app, "resolve_cd2_target_dir", side_effect=AssertionError("touched mount")):
            with self.assertRaises(app.UploadPaused):
                app.transfer_iso_to_mount(source, self.cfg)
        self.assertTrue(source.exists())

    def test_pause_during_copy_finishes_the_file_instead_of_leaving_half(self):
        source, target = self.root / "output" / "Movie.iso", self.root / "mount" / "Movie.iso"
        source.write_bytes(b"x" * 1024)
        self.cfg["cd2_upload_manual_paused"] = False
        original_open = Path.open

        def pause_when_target_opens(path, mode="r", *args, **kwargs):
            handle = original_open(path, mode, *args, **kwargs)
            if path == target:
                self.cfg["cd2_upload_manual_paused"] = True
            return handle

        with patch.object(Path, "open", pause_when_target_opens):
            self.assertTrue(app.copy_iso_to_mount(source, target, source.stat().st_size))
        self.assertEqual(target.read_bytes(), source.read_bytes())

    def test_copy_never_reads_the_mounted_file_back(self):
        source, target = self.root / "output" / "Movie.iso", self.root / "mount" / "Movie.iso"
        source.write_bytes(b"x" * 1024)
        self.cfg["cd2_upload_manual_paused"] = False
        with patch.object(app, "validate_iso", side_effect=AssertionError("read the mounted ISO back")):
            self.assertTrue(app.copy_iso_to_mount(source, target, source.stat().st_size))

    def test_finish_check_refreshes_once_then_compares_size(self):
        target = self.root / "mount" / "mkiso" / "Movie.iso"
        target.parent.mkdir()
        target.write_bytes(b"x" * 10)
        refreshed = []
        self.client.get_sub_files = lambda path, force_refresh=False: refreshed.append((path, force_refresh)) or []
        check = test_support.REAL_CLOUD_ISO_MATCHES
        with patch.object(app, "force_expire_cd2_dir_cache", return_value=True):
            self.assertEqual(check(self.cfg, str(target), 10), (True, ""))
            matched, message = check(self.cfg, str(target), 11)
            self.assertIsNone(check(self.cfg, str(target.with_name("Missing.iso")), 10)[0])
        self.assertFalse(matched)
        self.assertIn("不一致", message)
        self.assertEqual(refreshed[0], ("/115/mkiso", True))
        with patch.object(app, "get_cd2_client", return_value=None):
            self.assertIsNone(check(self.cfg, str(target), 10)[0])

    def test_manual_control_persists_and_rejects_past_until(self):
        app.save_config(self.cfg)
        app.worker_started = True
        client = app.app.test_client()
        response = client.post("/api/cd2/upload-control", json={"action": "pause", "until": "2000-01-01T00:00"})
        self.assertEqual(response.status_code, 400)
        response = client.post("/api/cd2/upload-control", json={"action": "pause"})
        self.assertEqual(response.status_code, 200)
        self.assertTrue(json.loads(app.CONFIG_PATH.read_text(encoding="utf-8"))["cd2_upload_manual_paused"])
        self.assertTrue(response.json["upload_control"]["remote_pause_confirmed"])


if __name__ == "__main__":
    unittest.main()
