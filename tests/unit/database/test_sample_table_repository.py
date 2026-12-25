import unittest

from sqlalchemy import create_engine
from sqlalchemy.exc import IntegrityError

from multimodal_stream.database.sample_table_repository import (
    Base,
    PostgresSampleTableRepository,
    SampleTableRecord,
)


class PostgresSampleTableRepositoryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = create_engine("sqlite+pysqlite:///:memory:")
        Base.metadata.create_all(self.engine)
        self.repository = PostgresSampleTableRepository(engine=self.engine)
        self.addCleanup(self.engine.dispose)

    def test_create_get_list_update_and_delete(self) -> None:
        created = self.repository.create("demo-1", "first value")
        self.assertEqual(created, SampleTableRecord("demo-1", "first value"))
        self.assertEqual(
            self.repository.get("demo-1"),
            SampleTableRecord("demo-1", "first value"),
        )

        self.repository.create("demo-2", "second value")
        self.assertEqual(
            self.repository.list_all(),
            [
                SampleTableRecord("demo-1", "first value"),
                SampleTableRecord("demo-2", "second value"),
            ],
        )

        self.assertTrue(self.repository.update("demo-1", "updated value"))
        self.assertEqual(
            self.repository.get("demo-1"),
            SampleTableRecord("demo-1", "updated value"),
        )
        self.assertTrue(self.repository.delete("demo-1"))
        self.assertIsNone(self.repository.get("demo-1"))

    def test_missing_records_are_reported_without_changes(self) -> None:
        self.assertIsNone(self.repository.get("missing"))
        self.assertFalse(self.repository.update("missing", "value"))
        self.assertFalse(self.repository.delete("missing"))
        self.assertEqual(self.repository.list_all(), [])

    def test_create_rejects_duplicate_primary_key(self) -> None:
        self.repository.create("demo-1", "first value")

        with self.assertRaises(IntegrityError):
            self.repository.create("demo-1", "duplicate")
