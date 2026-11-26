"""Upload pause schedule, always evaluated in current Beijing time.

The NAS runs its rapid-upload job every N hours starting at 00:00 (cron
``0 */N * * *``). This service keeps its own uploads paused for a safe gap
after each of those start times.
"""
from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone

BEIJING = timezone(timedelta(hours=8), name="Asia/Shanghai")
TIMEZONE_NAME = "Asia/Shanghai"


def beijing_now():
    return datetime.now(BEIJING)


def parse_rapid_schedule(interval_hours, gap_hours):
    try:
        interval, gap = int(interval_hours), int(gap_hours)
    except (TypeError, ValueError):
        raise ValueError("网盘秒传间隔和安全间隔请填整数小时") from None
    if not 1 <= interval <= 24:
        raise ValueError("网盘秒传间隔请填 1 到 24 的整数小时")
    if not 1 <= gap < interval:
        raise ValueError("安全间隔请至少填 1 小时，且小于网盘秒传间隔")
    return interval, gap


def rapid_pause_windows(interval_hours, gap_hours):
    interval, gap = parse_rapid_schedule(interval_hours, gap_hours)
    return [{"start": f"{hour:02d}:00", "end": f"{(hour + gap) % 24:02d}:00"} for hour in range(0, 24, interval)]

def parse_manual_until(value, *, current=None, future_required=True):
    if not value:
        return None
    if not re.match(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}", str(value).strip()):
        raise ValueError("恢复时间需要完整日期和时间，例如 2026-10-23T12:30")
    try:
        parsed = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    except (TypeError, ValueError) as exc:
        raise ValueError("恢复时间格式无效，请填写北京时间的日期和时间") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=BEIJING)
    parsed = parsed.astimezone(BEIJING)
    if future_required and parsed <= (current or beijing_now()).astimezone(BEIJING):
        raise ValueError("恢复时间必须晚于当前北京时间")
    return parsed


def upload_control_status(cfg, *, current=None):
    current = (current or beijing_now()).astimezone(BEIJING)
    enabled = bool(cfg.get("cd2_upload_schedule_enabled"))
    windows = rapid_pause_windows(cfg.get("cd2_upload_rapid_interval_hours", 6), cfg.get("cd2_upload_safe_gap_hours", 2)) if enabled else []
    until = parse_manual_until(cfg.get("cd2_upload_manual_until"), future_required=False)

    def scheduled(at):
        if not enabled:
            return False
        minute = at.hour * 60 + at.minute
        for window in windows:
            start = int(window["start"][:2]) * 60 + int(window["start"][3:])
            end = int(window["end"][:2]) * 60 + int(window["end"][3:])
            if (start <= minute < end) if start < end else (minute >= start or minute < end):
                return True
        return False

    def manually_paused(at):
        return bool(cfg.get("cd2_upload_manual_paused") and (until is None or at < until))

    manual, schedule = manually_paused(current), scheduled(current)
    effective = manual or schedule
    boundaries = []
    if until and until > current:
        boundaries.append(until)
    if enabled:
        days = {current.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=offset) for offset in range(3)}
        if until and until > current:
            days.update(until.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=offset) for offset in range(3))
        for day in sorted(days):
            for window in windows:
                for field in ("start", "end"):
                    hours, minutes = map(int, window[field].split(":"))
                    boundary = day.replace(hour=hours, minute=minutes)
                    if boundary > current:
                        boundaries.append(boundary)
    next_transition = next((boundary for boundary in sorted(set(boundaries)) if (manually_paused(boundary) or scheduled(boundary)) != effective), None)
    reason = "manual_and_schedule" if manual and schedule else "manual" if manual else "schedule" if schedule else "none"
    return {
        "effective_paused": effective, "manual_paused": manual,
        "manual_until": until.isoformat(timespec="seconds") if until else None,
        "schedule_enabled": enabled, "windows": windows,
        "timezone": TIMEZONE_NAME, "reason": reason,
        "next_transition": next_transition.isoformat(timespec="seconds") if next_transition else None,
        "scope": "own_uploads",
    }
