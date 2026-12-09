"""Append-only telecom network event and change ledger."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
from typing import Any, Iterator


_GENESIS = "0" * 64
_EVENT_SEVERITIES = {"info", "low", "medium", "high", "critical"}
_EVENT_TYPES = {"alarm", "maintenance", "outage", "performance"}
_CHANGE_STATES = {"proposed", "approved", "in_progress", "completed", "cancelled", "rolled_back"}


@contextmanager
def _connect(database: str, *, timeout: float = 5) -> Iterator[sqlite3.Connection]:
    connection = sqlite3.connect(database, timeout=timeout)
    try:
        with connection:
            yield connection
    finally:
        connection.close()


class LedgerValidationError(ValueError):
    """Raised when a telecom event does not satisfy its domain schema."""


@dataclass(frozen=True, slots=True)
class LedgerRecord:
    sequence: int
    event: dict[str, Any]
    digest: str

    def as_dict(self) -> dict[str, Any]:
        return {"sequence": self.sequence, "event": self.event, "digest": self.digest}


def _text(event: dict[str, Any], field: str) -> str:
    value = event.get(field)
    if not isinstance(value, str) or not value.strip():
        raise LedgerValidationError(f"{field} must be a non-empty string")
    return value.strip()


def _timestamp(event: dict[str, Any], field: str, *, optional: bool = False) -> str | None:
    value = event.get(field)
    if value is None and optional:
        return None
    if not isinstance(value, str):
        raise LedgerValidationError(f"{field} must be an ISO-8601 timestamp")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise LedgerValidationError(f"{field} must be an ISO-8601 timestamp") from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise LedgerValidationError(f"{field} must include a timezone")
    return parsed.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _moment(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _details(value: Any) -> dict[str, Any]:
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise LedgerValidationError("details must be an object")
    try:
        json.dumps(value, sort_keys=True, allow_nan=False)
    except (TypeError, ValueError) as error:
        raise LedgerValidationError("details must contain valid JSON values") from error
    return value


def _validate_event(event: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(event, dict):
        raise LedgerValidationError("event must be an object")
    kind = event.get("kind")
    if kind == "network_event":
        allowed = {
            "kind",
            "event_id",
            "network_element",
            "occurred_at",
            "event_type",
            "severity",
            "details",
        }
        if event.keys() - allowed:
            raise LedgerValidationError("network event contains unsupported fields")
        event_type = _text(event, "event_type").lower()
        severity = _text(event, "severity").lower()
        if event_type not in _EVENT_TYPES:
            raise LedgerValidationError(
                f"event_type must be one of {', '.join(sorted(_EVENT_TYPES))}"
            )
        if severity not in _EVENT_SEVERITIES:
            raise LedgerValidationError(
                f"severity must be one of {', '.join(sorted(_EVENT_SEVERITIES))}"
            )
        return {
            "kind": "network_event",
            "event_id": _text(event, "event_id"),
            "network_element": _text(event, "network_element"),
            "occurred_at": _timestamp(event, "occurred_at"),
            "event_type": event_type,
            "severity": severity,
            "details": _details(event.get("details")),
        }
    if kind == "network_change":
        allowed = {
            "kind",
            "change_id",
            "network_element",
            "change_type",
            "scheduled_at",
            "status",
            "started_at",
            "completed_at",
            "approved_by",
            "details",
        }
        if event.keys() - allowed:
            raise LedgerValidationError("network change contains unsupported fields")
        status = _text(event, "status").lower()
        if status not in _CHANGE_STATES:
            raise LedgerValidationError(
                f"status must be one of {', '.join(sorted(_CHANGE_STATES))}"
            )
        scheduled_at = _timestamp(event, "scheduled_at")
        started_at = _timestamp(event, "started_at", optional=True)
        completed_at = _timestamp(event, "completed_at", optional=True)
        if status == "in_progress" and started_at is None:
            raise LedgerValidationError("in_progress changes require started_at")
        if status in {"completed", "rolled_back"} and completed_at is None:
            raise LedgerValidationError(f"{status} changes require completed_at")
        if started_at is not None and _moment(started_at) < _moment(scheduled_at):
            raise LedgerValidationError("started_at cannot precede scheduled_at")
        if completed_at is not None and _moment(completed_at) < _moment(started_at or scheduled_at):
            raise LedgerValidationError("completed_at cannot precede the change start")
        normalized: dict[str, Any] = {
            "kind": "network_change",
            "change_id": _text(event, "change_id"),
            "network_element": _text(event, "network_element"),
            "change_type": _text(event, "change_type"),
            "scheduled_at": scheduled_at,
            "status": status,
            "details": _details(event.get("details")),
        }
        if started_at is not None:
            normalized["started_at"] = started_at
        if completed_at is not None:
            normalized["completed_at"] = completed_at
        if "approved_by" in event:
            normalized["approved_by"] = _text(event, "approved_by")
        return normalized
    raise LedgerValidationError("kind must be 'network_event' or 'network_change'")


class EcoTelecomEventLedgerStore:
    """Persist validated network records in an immutable digest-linked chain."""

    def __init__(self, database: str | Path) -> None:
        self.database = str(database)
        with _connect(self.database) as connection:
            connection.execute(
                "CREATE TABLE IF NOT EXISTS events ("
                "sequence INTEGER PRIMARY KEY, payload TEXT NOT NULL, digest TEXT NOT NULL)"
            )
            connection.execute(
                "CREATE TRIGGER IF NOT EXISTS events_no_update BEFORE UPDATE ON events "
                "BEGIN SELECT RAISE(ABORT, 'ledger entries are append-only'); END"
            )
            connection.execute(
                "CREATE TRIGGER IF NOT EXISTS events_no_delete BEFORE DELETE ON events "
                "BEGIN SELECT RAISE(ABORT, 'ledger entries are append-only'); END"
            )

    def append(self, event: dict[str, Any]) -> LedgerRecord:
        normalized = _validate_event(event)
        payload = json.dumps(
            normalized, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
        )
        with _connect(self.database, timeout=30) as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT sequence, digest FROM events ORDER BY sequence DESC LIMIT 1"
            ).fetchone()
            sequence = 1 if row is None else row[0] + 1
            previous = _GENESIS if row is None else row[1]
            digest = hashlib.sha256(f"{sequence}:{previous}:{payload}".encode("utf-8")).hexdigest()
            connection.execute(
                "INSERT INTO events(sequence, payload, digest) VALUES (?, ?, ?)",
                (sequence, payload, digest),
            )
        return LedgerRecord(sequence, normalized, digest)

    def append_network_event(
        self,
        *,
        event_id: str,
        network_element: str,
        occurred_at: str,
        event_type: str,
        severity: str,
        details: dict[str, Any] | None = None,
    ) -> LedgerRecord:
        return self.append(
            {
                "kind": "network_event",
                "event_id": event_id,
                "network_element": network_element,
                "occurred_at": occurred_at,
                "event_type": event_type,
                "severity": severity,
                "details": details or {},
            }
        )

    def append_network_change(
        self,
        *,
        change_id: str,
        network_element: str,
        change_type: str,
        scheduled_at: str,
        status: str,
        started_at: str | None = None,
        completed_at: str | None = None,
        approved_by: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> LedgerRecord:
        event: dict[str, Any] = {
            "kind": "network_change",
            "change_id": change_id,
            "network_element": network_element,
            "change_type": change_type,
            "scheduled_at": scheduled_at,
            "status": status,
            "details": details or {},
        }
        if started_at is not None:
            event["started_at"] = started_at
        if completed_at is not None:
            event["completed_at"] = completed_at
        if approved_by is not None:
            event["approved_by"] = approved_by
        return self.append(event)

    def records(self) -> list[LedgerRecord]:
        with _connect(self.database) as connection:
            rows = connection.execute(
                "SELECT sequence, payload, digest FROM events ORDER BY sequence"
            ).fetchall()
        return [LedgerRecord(row[0], json.loads(row[1]), row[2]) for row in rows]

    def verify(self) -> bool:
        previous = _GENESIS
        expected_sequence = 1
        for record in self.records():
            payload = json.dumps(
                record.event,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            )
            expected = hashlib.sha256(
                f"{expected_sequence}:{previous}:{payload}".encode("utf-8")
            ).hexdigest()
            if record.sequence != expected_sequence or record.digest != expected:
                return False
            previous = record.digest
            expected_sequence += 1
        return True


__all__ = ["EcoTelecomEventLedgerStore", "LedgerRecord", "LedgerValidationError"]
