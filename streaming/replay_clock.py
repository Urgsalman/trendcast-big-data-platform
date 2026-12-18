"""Deterministic logical clock. All observation messages precede their barrier."""

from datetime import date, datetime, time, timedelta, timezone
import hashlib
import json


def utc(value):
    result = datetime.fromisoformat(value)
    if result.utcoffset() is None:
        raise ValueError("Timezone required")
    return result.astimezone(timezone.utc)


def event_id(message):
    body = {
        k: v
        for k, v in message.items()
        if k not in {"event_id", "actual_ingestion_timestamp"}
    }
    return hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()


def plan(rows, *, replay_id, start, end, panel, project, scenario="normal"):
    """Input is a verified observation export, never a forecast export.

    start/end are decision days; the target is decision day + 1.
    Warm-up observations travel through Kafka too.
    """
    start, end = date.fromisoformat(start), date.fromisoformat(end)
    if start > end or not replay_id or len(panel) != 20 or len(set(panel)) != 20:
        raise ValueError("Invalid period, replay id or manifest panel")
    if scenario not in {"normal", "robustness"}:
        raise ValueError("Unknown scenario")
    observations = {}
    for row in rows:
        if row["project"] != project or row["page_title"] not in panel:
            continue
        day = date.fromisoformat(str(row["event_date"]))
        value = int(row["views"])
        if str(value) != str(row["views"]) or value < 0:
            raise ValueError("views must be a nonnegative integer")
        if not start - timedelta(days=28) <= day < end:
            continue
        key = (day, row["page_title"])
        if key in observations and observations[key] != value:
            raise ValueError("Conflicting observations")
        observations[key] = value
    if not observations:
        raise ValueError("No real observations in requested period")
    pending = []
    for (day, page), views in sorted(observations.items()):
        delay = (
            1
            if scenario == "normal"
            else (1 if panel.index(page) < 10 else 2 if panel.index(page) < 15 else 3)
        )
        available = datetime.combine(day + timedelta(days=delay), time(), timezone.utc)
        pending.append(
            (
                available,
                {
                    "kind": "observation",
                    "replay_id": replay_id,
                    "project": project,
                    "page_title": page,
                    "event_date": day.isoformat(),
                    "views": views,
                    "simulated_available_at": available.isoformat(),
                },
            )
        )
    pending.sort(key=lambda item: (item[0], item[1]["page_title"]))
    cursor = 0
    decision = start
    while decision <= end:
        cutoff = datetime.combine(decision, time(23, 59, 59), timezone.utc)
        while cursor < len(pending) and pending[cursor][0] < cutoff:
            message = pending[cursor][1]
            message["event_id"] = event_id(message)
            yield message
            cursor += 1
        message = {
            "kind": "decision",
            "replay_id": replay_id,
            "prediction_timestamp": cutoff.isoformat(),
            "expected_observations": cursor,
        }
        message["event_id"] = event_id(message)
        yield message
        decision += timedelta(days=1)
