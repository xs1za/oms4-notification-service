import unittest
from contextlib import contextmanager
from unittest import mock
from uuid import UUID, uuid4

from app.problem_event_store import ProblemEventStore


class EarlierUnresolvedShiftEventTest(unittest.TestCase):
    def setUp(self):
        self.store = ProblemEventStore()
        self.connection = mock.MagicMock()
        self.connection.execute.return_value.fetchone.return_value = None

    @contextmanager
    def _connection(self):
        yield self.connection

    def _lookup(self, problem_event):
        with mock.patch.object(self.store, "connection", self._connection):
            return self.store.earlier_unresolved_shift_event(problem_event)

    def test_accepts_uuid_instance_for_event_id(self):
        event_id = uuid4()

        result = self._lookup(
            {
                "id": event_id,
                "shift_id": str(uuid4()),
                "source_partition": 0,
                "source_offset": 7,
            }
        )

        self.assertFalse(result)
        params = self.connection.execute.call_args.args[1]
        self.assertIsInstance(params[3], UUID)
        self.assertEqual(params[3], event_id)

    def test_accepts_string_event_id(self):
        event_id = uuid4()

        result = self._lookup(
            {
                "id": str(event_id),
                "shift_id": str(uuid4()),
                "source_partition": 0,
                "source_offset": 7,
            }
        )

        self.assertFalse(result)
        params = self.connection.execute.call_args.args[1]
        self.assertEqual(params[3], event_id)

    def test_skips_lookup_for_invalid_event_id(self):
        result = self._lookup({"id": "not-a-uuid", "source_offset": 7})

        self.assertFalse(result)
        self.connection.execute.assert_not_called()

    def test_skips_lookup_without_source_offset(self):
        result = self._lookup({"id": uuid4(), "source_offset": None})

        self.assertFalse(result)
        self.connection.execute.assert_not_called()


if __name__ == "__main__":
    unittest.main()
