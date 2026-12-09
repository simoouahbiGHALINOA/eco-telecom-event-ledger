# Architecture

## Domain model

The immutable ledger stores:

- `network_event`: event ID, network element, occurrence time, category (`alarm`, `maintenance`, `outage`, `performance`), severity (`info`, `low`, `medium`, `high`, `critical`), and JSON details.
- `network_change`: change ID, network element, change type, scheduled time, lifecycle state, optional start/completion times, approver, and JSON details.

All required text fields are non-empty, timestamps are ISO-8601 with explicit offsets and normalized to UTC, and extra fields are rejected. An in-progress change requires `started_at`; completed or rolled-back changes require `completed_at`; completion cannot precede its start or scheduled time.

## Write path

`append_network_event` and `append_network_change` validate data and share the append path. Payloads use canonical UTF-8 JSON with sorted keys, compact separators, and non-finite numbers disabled. A SQLite `BEGIN IMMEDIATE` transaction computes the next sequence from the latest entry and appends the event atomically.

For sequence `n`, the stored digest is:

```text
SHA256(UTF8(n + ":" + previous_digest + ":" + canonical_json))
```

The first entry links to 64 zeroes. Database triggers reject updates and deletes; records can only be added at the end of the sequence.

## Read and integrity checks

`records()` reads the ordered event history. `verify()` recalculates each digest starting at genesis and checks sequence continuity, detecting modified payloads/digests, missing sequence numbers, or row reordering.

## Boundaries

This is a local SQLite event journal, not a network monitor or change orchestrator. Hash chaining provides tamper evidence, not signed identity or non-repudiation. Protect the database with filesystem controls and independent backups; a privileged actor who rewrites the database and all later digests can replace its history.
