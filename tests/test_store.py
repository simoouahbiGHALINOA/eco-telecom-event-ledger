from contextlib import closing
import sqlite3
import unittest
from pathlib import Path

from eco_telecom_event_ledger import EcoTelecomEventLedgerStore, LedgerValidationError


DATABASE = Path(__file__).with_name(".telecom-test.sqlite3")


class StoreTests(unittest.TestCase):
    def setUp(self) -> None:
        DATABASE.unlink(missing_ok=True)
        self.store = EcoTelecomEventLedgerStore(DATABASE)

    def tearDown(self) -> None:
        DATABASE.unlink(missing_ok=True)

    def test_records_network_events_and_changes(self) -> None:
        alarm = self.store.append_network_event(
            event_id="event-1",
            network_element="router-7",
            occurred_at="2026-04-03T08:00:00+02:00",
            event_type="OUTAGE",
            severity="CRITICAL",
            details={"interface": "uplink-1"},
        )
        change = self.store.append_network_change(
            change_id="change-1",
            network_element="router-7",
            change_type="firmware_upgrade",
            scheduled_at="2026-04-03T09:00:00Z",
            status="completed",
            started_at="2026-04-03T09:05:00Z",
            completed_at="2026-04-03T09:30:00Z",
            approved_by="operator-2",
        )

        self.assertEqual((alarm.sequence, change.sequence), (1, 2))
        self.assertEqual(alarm.event["occurred_at"], "2026-04-03T06:00:00Z")
        self.assertEqual(alarm.event["severity"], "critical")
        self.assertTrue(self.store.verify())

    def test_rejects_bad_enums_and_inconsistent_change_state(self) -> None:
        with self.assertRaises(LedgerValidationError):
            self.store.append_network_event(
                event_id="event-1",
                network_element="router-7",
                occurred_at="2026-04-03T08:00:00Z",
                event_type="unknown",
                severity="critical",
            )
        with self.assertRaises(LedgerValidationError):
            self.store.append_network_change(
                change_id="change-1",
                network_element="router-7",
                change_type="upgrade",
                scheduled_at="2026-04-03T09:00:00Z",
                status="completed",
            )
        with self.assertRaises(LedgerValidationError):
            self.store.append_network_change(
                change_id="change-2",
                network_element="router-7",
                change_type="upgrade",
                scheduled_at="2026-04-03T09:00:00.500000Z",
                status="in_progress",
                started_at="2026-04-03T09:00:00Z",
            )
        self.assertEqual(self.store.records(), [])

    def test_rows_are_append_only(self) -> None:
        self.store.append_network_event(
            event_id="event-1",
            network_element="router-7",
            occurred_at="2026-04-03T08:00:00Z",
            event_type="alarm",
            severity="high",
        )
        with self.assertRaises(sqlite3.IntegrityError):
            with closing(sqlite3.connect(DATABASE)) as connection:
                connection.execute("UPDATE events SET digest = 'forged' WHERE sequence = 1")

    def test_verification_detects_chain_tampering(self) -> None:
        self.store.append_network_event(
            event_id="event-1",
            network_element="router-7",
            occurred_at="2026-04-03T08:00:00Z",
            event_type="alarm",
            severity="high",
        )
        self.store.append_network_event(
            event_id="event-2",
            network_element="router-7",
            occurred_at="2026-04-03T08:01:00Z",
            event_type="performance",
            severity="medium",
        )
        with closing(sqlite3.connect(DATABASE)) as connection:
            with connection:
                connection.execute("DROP TRIGGER events_no_update")
                connection.execute("UPDATE events SET payload = '{}' WHERE sequence = 1")
        self.assertFalse(self.store.verify())


if __name__ == "__main__":
    unittest.main()
