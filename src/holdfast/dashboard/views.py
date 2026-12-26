"""What the page shows, read from the tables."""

import json
from datetime import datetime
from typing import Any
from uuid import UUID

import asyncpg

from ..database import Connection
from .redact import Redactor

PAGE = 50
MOST = 10_000
"""Counting stops here, and the page says 10,000+."""
STATUSES = ("queued", "running", "waiting", "completed", "failed", "cancelled")


async def overview(connection: Connection) -> dict[str, Any]:
    # The page asks for this every other second, so it must not get slower with the number of runs.
    counts = await connection.fetch(
        f"""
        SELECT status, (SELECT count(*) FROM (
            SELECT 1 FROM holdfast.runs r WHERE r.status = wanted.status LIMIT {MOST}
        ) some_runs) FROM unnest($1::text[]) wanted (status)
        """,
        STATUSES,
    )
    approvals = await connection.fetchval(
        "SELECT count(*) FROM holdfast.steps s JOIN holdfast.runs r ON r.id = s.run_id "
        "WHERE s.kind = 'approval' AND s.status = 'waiting' AND r.finished_at IS NULL"
    )
    workers = await connection.fetch(
        """
        SELECT w.id, w.name, w.slots, w.queues, w.started_at,
            (SELECT count(*) FROM holdfast.runs r WHERE r.worker = w.id AND r.status = 'running') AS busy
        FROM holdfast.workers w WHERE w.ended_at IS NULL AND w.expires_at > now() ORDER BY w.started_at
        """
    )
    schedules = await connection.fetch(
        "SELECT name, workflow, cron, timezone, next_at, last_run FROM holdfast.schedules ORDER BY next_at"
    )
    # Jumps from one name to the next in the index, where DISTINCT would read all of it.
    workflows = await connection.fetch(
        """
        WITH RECURSIVE names AS (
            (SELECT workflow FROM holdfast.runs ORDER BY workflow LIMIT 1)
            UNION ALL
            SELECT (SELECT r.workflow FROM holdfast.runs r WHERE r.workflow > names.workflow ORDER BY 1 LIMIT 1)
            FROM names WHERE names.workflow IS NOT NULL
        )
        SELECT workflow FROM names WHERE workflow IS NOT NULL LIMIT 200
        """
    )
    return {
        "counts": {row["status"]: row["count"] for row in counts},
        "most": MOST,
        "approvals": approvals,
        "workers": [_row(row) for row in workers],
        "schedules": [_row(row) for row in schedules],
        "workflows": [row["workflow"] for row in workflows],
    }


async def runs(
    connection: Connection,
    *,
    status: str | None,
    workflow: str | None,
    search: str | None,
    approvals: bool,
    before: tuple[datetime, UUID] | None,
) -> dict[str, Any]:
    """One page of runs, the newest first."""
    conditions, values = ["true"], list[object]()

    def add(condition: str, value: object) -> None:
        values.append(value)
        conditions.append(condition.replace("?", f"${len(values)}"))

    if status:
        add("r.status = ?", status)
    if workflow:
        add("r.workflow = ?", workflow)
    if search:
        try:
            add("r.id = ?", UUID(search))
        except ValueError:
            pattern = search.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            add("(r.key ILIKE ? OR r.id::text LIKE lower(?))", f"%{pattern}%")
    if approvals:
        conditions.append(
            "EXISTS (SELECT 1 FROM holdfast.steps s WHERE s.run_id = r.id AND s.kind = 'approval' "
            "AND s.status = 'waiting') AND r.finished_at IS NULL"
        )
    if before is not None:
        values += before
        conditions.append(f"(r.created_at, r.id) < (${len(values) - 1}, ${len(values)})")
    rows = await connection.fetch(
        f"""
        SELECT r.id, r.workflow, r.version, r.key, r.queue, r.status, r.cancel_requested, r.created_at, r.started_at,
            r.finished_at, r.available_at, left(r.error ->> 'message', 300) AS error,
            now.kind AS now_kind, now.name AS now_name, now.wake_at AS now_wake_at,
            (SELECT count(*) FROM holdfast.tenures t WHERE t.run_id = r.id AND t.ended = 'lost') AS losses,
            (SELECT count(*) FROM holdfast.steps s WHERE s.run_id = r.id AND s.status = 'completed') AS steps
        FROM holdfast.runs r
        LEFT JOIN LATERAL (
            SELECT kind, name, wake_at FROM holdfast.steps s
            WHERE s.run_id = r.id AND s.status IN ('running', 'waiting', 'backoff')
            ORDER BY (s.kind = 'approval') DESC, s.path LIMIT 1
        ) now ON r.finished_at IS NULL
        WHERE {" AND ".join(conditions)}
        ORDER BY r.created_at DESC, r.id DESC LIMIT {PAGE + 1}
        """,
        *values,
    )
    last = rows[PAGE - 1] if len(rows) > PAGE else None
    return {
        "runs": [_row(row) for row in rows[:PAGE]],
        "next": f"{last['created_at'].isoformat()}/{last['id']}" if last else None,
    }


async def run(connection: Connection, run_id: UUID, redactor: Redactor) -> dict[str, Any] | None:
    """Everything about one run. All parts are read from the same moment."""
    async with connection.transaction(isolation="repeatable_read", readonly=True):
        found = await connection.fetchrow("SELECT *, clock_timestamp() AS now FROM holdfast.runs WHERE id = $1", run_id)
        if found is None:
            return None
        steps = await connection.fetch("SELECT * FROM holdfast.steps WHERE run_id = $1 ORDER BY path", run_id)
        tenures = await connection.fetch(
            """
            SELECT t.fence, t.worker, w.name, t.started_at, t.ended_at, t.ended, t.refused, w.seen_at
            FROM holdfast.tenures t LEFT JOIN holdfast.workers w ON w.id = t.worker
            WHERE t.run_id = $1 ORDER BY t.fence
            """,
            run_id,
        )
        actions = await connection.fetch(
            "SELECT kind, actor, detail, created_at FROM holdfast.actions WHERE run_id = $1 ORDER BY created_at", run_id
        )
        pending = await connection.fetch(
            "SELECT name, created_at FROM holdfast.signals WHERE run_id = $1 AND taken_by IS NULL "
            "ORDER BY seq LIMIT 100",
            run_id,
        )
        served = await connection.fetchval(
            "SELECT count(*) FROM holdfast.workers WHERE ended_at IS NULL AND expires_at > now() AND $1 = ANY(queues)",
            found["queue"],
        )
    hidden = ("input", "output", "error", "worker", "inbox")
    return {
        **{key: _plain(value) for key, value in found.items() if key not in hidden},
        "input": redactor.payload(found["input"]),
        "output": redactor.payload(found["output"]),
        "error": _error(found["error"]),
        "workers_for_queue": served,
        "steps": [_step(row, redactor) for row in steps],
        "tenures": [_row(row) for row in tenures],
        "actions": [{**_row(row), "detail": redactor.clean(json.loads(row["detail"]))} for row in actions],
        "signals": [_row(row) for row in pending],
    }


def _step(row: asyncpg.Record, redactor: Redactor) -> dict[str, Any]:
    past = []
    for entry in json.loads(row["past"]):
        error = entry.pop("error", None)
        past.append({**entry, "error": _error(json.dumps(error)) if error else None})
    hidden = ("run_id", "input", "output", "error", "past", "fence")
    return {
        **{key: _plain(value) for key, value in row.items() if key not in hidden},
        "input": redactor.payload(row["input"]),
        "output": redactor.payload(row["output"]),
        "error": _error(row["error"]),
        "past": past,
    }


def _error(text: str | None) -> dict[str, Any] | None:
    if text is None:
        return None
    error = json.loads(text)
    return {"type": error.get("type", "Error"), "message": error.get("message", ""), "trace": error.get("trace")}


def _row(row: asyncpg.Record) -> dict[str, Any]:
    return {key: _plain(value) for key, value in row.items()}


def _plain(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, UUID):
        return str(value)
    return value
