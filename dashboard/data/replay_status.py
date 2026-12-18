"""Session state derived from durable decisions and observed consumer heartbeat."""

from datetime import date, datetime, timezone


def session_status(config, decisions, observations, heartbeat, error, now=None):
    expected = (
        date.fromisoformat(config["end"]) - date.fromisoformat(config["start"])
    ).days + 1
    if decisions >= expected:
        return "Terminée", expected
    if error:
        return "En erreur", expected
    now = now or datetime.now(timezone.utc)
    alive = heartbeat and (now - datetime.fromisoformat(heartbeat)).total_seconds() < 30
    if not alive:
        return "Interrompue" if observations or decisions else "En attente", expected
    return "En cours" if observations else "En attente", expected
