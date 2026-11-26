"""Shared offline setup for the backend tests.

- The rapid-upload pause schedule is on by default and follows the real clock,
  so tests that are not about the schedule turn it off to stay clock-independent.
- There is no CloudDrive2 to refresh after Finish; compare the mounted file's
  size directly, which is what cloud_iso_matches does after its refresh.
"""
from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

import app


def offline_cloud_iso_matches(_cfg, target, expected_size):
    try:
        size = Path(target).stat().st_size
    except FileNotFoundError:
        return None, "网盘目录里还没看到这个 ISO"
    if expected_size > 0 and size != expected_size:
        return False, f"网盘文件大小（{size} 字节）与本机 ISO（{expected_size} 字节）不一致"
    return True, ""


REAL_CLOUD_ISO_MATCHES = app.cloud_iso_matches

_patches = [
    patch.dict(app.DEFAULT_CONFIG, {"cd2_upload_schedule_enabled": False}),
    patch.object(app, "cloud_iso_matches", offline_cloud_iso_matches),
]


def setUpModule():
    for item in _patches:
        item.start()


def tearDownModule():
    for item in reversed(_patches):
        item.stop()
