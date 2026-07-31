from __future__ import annotations

from shrimpcrab.memory.migrate import acquire_migration_lock


class RecordingConnection:
    def __init__(self) -> None:
        self.calls = []

    def execute(self, statement, parameters):
        self.calls.append((statement, parameters))


def test_migrations_take_database_advisory_transaction_lock() -> None:
    connection = RecordingConnection()

    acquire_migration_lock(connection)

    assert connection.calls == [
        (
            "SELECT pg_advisory_xact_lock(%s)",
            (-7046029254386353131,),
        )
    ]
