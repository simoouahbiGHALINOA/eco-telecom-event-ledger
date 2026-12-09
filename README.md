# ECO Telecom Event Ledger

An offline-first Python service for recording telecom network events and planned changes in an append-only, verifiable SQLite ledger.

## Features

- Separate validated APIs for network alarms/maintenance events and change lifecycle records.
- Timezone-aware timestamps normalized to UTC, enumerated severities/event types, and lifecycle consistency checks.
- Deterministic JSON payloads and a SHA-256 integrity chain linking every record to its predecessor.
- SQLite append-only triggers, ordered retrieval, and complete ledger verification.

## Quick start

```powershell
python -m venv .venv
.venv\Scripts\python -m pip install -e ".[dev]"
```

```python
from eco_telecom_event_ledger import EcoTelecomEventLedgerStore

ledger = EcoTelecomEventLedgerStore("network-events.sqlite3")
ledger.append_network_event(
    event_id="alarm-302",
    network_element="edge-router-7",
    occurred_at="2026-04-03T08:00:00+02:00",
    event_type="outage",
    severity="critical",
    details={"interface": "uplink-1"},
)
ledger.append_network_change(
    change_id="change-88",
    network_element="edge-router-7",
    change_type="firmware_upgrade",
    scheduled_at="2026-04-03T09:00:00Z",
    status="completed",
    started_at="2026-04-03T09:05:00Z",
    completed_at="2026-04-03T09:30:00Z",
    approved_by="operator-2",
)
assert ledger.verify()
```

Inspect or verify an existing ledger:

```powershell
python -m eco_telecom_event_ledger --database network-events.sqlite3 list
python -m eco_telecom_event_ledger --database network-events.sqlite3 verify
```

## Validation

```powershell
ruff check .
python -m unittest discover -s tests -v
python -m compileall -q src tests
python -m pip wheel --no-deps --no-build-isolation . -w dist
```

See [architecture](docs/architecture.md) and the [project site](https://simoouahbighalinoa.github.io/eco-telecom-event-ledger/).

## Scope

This package records supplied events; it does not poll network equipment or orchestrate changes. Protect the SQLite file with appropriate filesystem access controls. The chain detects edits but does not replace signed identities, a trusted clock, or external backups.
