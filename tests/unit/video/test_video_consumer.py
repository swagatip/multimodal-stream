import hashlib
import unittest
from unittest.mock import MagicMock, call, patch

from multimodal_stream.config import VIDEO_ASSEMBLED_BUCKET
from multimodal_stream.video.message_types import (
    VideoChunkMessage,
    VideoCompletedMessage,
)
from multimodal_stream.video.video_consumer import VideoConsumer


class VideoConsumerTests(unittest.TestCase):
    def setUp(self) -> None:
        self._storage_objects: dict[tuple[str, str], bytes] = {}
        self._storage = self._mock_storage(self._storage_objects)
        self._video_consumer = VideoConsumer(storage=self._storage)

    @patch("multimodal_stream.video.video_consumer.S3ObjectStorage")
    def test_close_only_closes_owned_storage(
        self,
        storage_type: MagicMock,
    ) -> None:
        owned_consumer = VideoConsumer()
        injected_storage = MagicMock()
        injected_consumer = VideoConsumer(storage=injected_storage)

        owned_consumer.close()
        injected_consumer.close()

        storage_type.return_value.close.assert_called_once_with()
        injected_storage.close.assert_not_called()

    def test_video_chunk_event_is_stored(self) -> None:
        payload = self._chunk_event()

        handled = self._video_consumer.handle_event(payload)

        self.assertTrue(handled)
        self.assertEqual(
            self._video_consumer._video_chunks,
            {
                "video-1": {
                    "chunk_count": 1,
                    "chunks": {0: payload},
                }
            },
        )

    def test_chunks_are_stored_by_index_when_received_out_of_order(self) -> None:
        first_chunk = self._chunk_event(chunk_index=0, chunk_count=2)
        second_chunk = self._chunk_event(
            chunk_index=1,
            chunk_count=2,
            offset_bytes=4,
            object_key="videos/video-1/chunks/000001",
            sha256="b" * 64,
        )

        self._video_consumer.handle_event(second_chunk)
        self._video_consumer.handle_event(first_chunk)

        self.assertEqual(
            self._video_consumer._video_chunks["video-1"],
            {
                "chunk_count": 2,
                "chunks": {
                    0: first_chunk,
                    1: second_chunk,
                },
            },
        )

    def test_chunks_for_different_videos_are_kept_separate(self) -> None:
        first_video_chunk = self._chunk_event(video_id="video-1")
        second_video_chunk = self._chunk_event(video_id="video-2")

        self._video_consumer.handle_event(first_video_chunk)
        self._video_consumer.handle_event(second_video_chunk)

        self.assertEqual(
            self._video_consumer._video_chunks,
            {
                "video-1": {
                    "chunk_count": 1,
                    "chunks": {0: first_video_chunk},
                },
                "video-2": {
                    "chunk_count": 1,
                    "chunks": {0: second_video_chunk},
                },
            },
        )

    def test_identical_duplicate_chunk_is_ignored(self) -> None:
        payload = self._chunk_event()

        self._video_consumer.handle_event(payload)
        self._video_consumer.handle_event(payload)

        self.assertEqual(
            self._video_consumer._video_chunks["video-1"]["chunks"],
            {0: payload},
        )

    def test_conflicting_duplicate_is_rejected_and_original_is_retained(self) -> None:
        original = self._chunk_event()
        conflict = self._chunk_event(
            object_key="videos/video-1/chunks/other",
        )

        self._video_consumer.handle_event(original)
        handled = self._video_consumer.handle_event(conflict)

        self.assertTrue(handled)
        self.assertEqual(
            self._video_consumer._video_chunks["video-1"]["chunks"],
            {0: original},
        )

    def test_inconsistent_chunk_count_is_not_stored(self) -> None:
        first_chunk = self._chunk_event(chunk_index=0, chunk_count=2)
        inconsistent_chunk = self._chunk_event(
            chunk_index=1,
            chunk_count=3,
            offset_bytes=4,
            object_key="videos/video-1/chunks/000001",
            sha256="b" * 64,
        )

        self._video_consumer.handle_event(first_chunk)
        handled = self._video_consumer.handle_event(inconsistent_chunk)

        self.assertTrue(handled)
        self.assertEqual(
            self._video_consumer._video_chunks["video-1"],
            {
                "chunk_count": 2,
                "chunks": {0: first_chunk},
            },
        )

    def test_invalid_chunk_is_skipped_and_later_valid_chunk_is_stored(self) -> None:
        invalid_chunk = self._chunk_event(chunk_index=-1)
        valid_chunk = self._chunk_event()

        handled = self._video_consumer.handle_event(invalid_chunk)

        self.assertTrue(handled)
        self.assertEqual(self._video_consumer._video_chunks, {})

        handled = self._video_consumer.handle_event(valid_chunk)

        self.assertTrue(handled)
        self.assertEqual(
            self._video_consumer._video_chunks["video-1"]["chunks"],
            {0: valid_chunk},
        )

    def test_missing_required_chunk_metadata_is_skipped(self) -> None:
        for field in sorted(VideoChunkMessage.__required_keys__):
            with self.subTest(field=field):
                payload = self._chunk_event()
                del payload[field]
                self._reset_consumer_storage()

                if field == "event_type":
                    self.assertFalse(self._video_consumer.handle_event(payload))
                    self.assertEqual(self._video_consumer._video_chunks, {})
                    continue

                handled = self._video_consumer.handle_event(payload)

                self.assertTrue(handled)
                self.assertEqual(self._video_consumer._video_chunks, {})

    def test_invalid_chunk_metadata_values_are_skipped(self) -> None:
        invalid_values = (
            ("schema_version", 2),
            ("schema_version", True),
            ("event_id", ""),
            ("event_id", 1),
            ("video_id", ""),
            ("video_id", 1),
            ("created_at", ""),
            ("created_at", 1),
            ("chunk_index", True),
            ("chunk_index", -1),
            ("chunk_index", "0"),
            ("chunk_index", 0.5),
            ("chunk_index", 1),
            ("chunk_count", True),
            ("chunk_count", 0),
            ("chunk_count", -1),
            ("chunk_count", "1"),
            ("bucket", ""),
            ("bucket", 1),
            ("object_key", ""),
            ("object_key", 1),
            ("offset_bytes", -1),
            ("offset_bytes", "0"),
            ("offset_bytes", 0.5),
            ("offset_bytes", True),
            ("size_bytes", 0),
            ("size_bytes", -1),
            ("size_bytes", "4"),
            ("size_bytes", True),
            ("sha256", "not-a-digest"),
            ("sha256", 1),
        )

        for field, invalid_value in invalid_values:
            with self.subTest(field=field, value=invalid_value):
                payload = self._chunk_event()
                payload[field] = invalid_value
                self._reset_consumer_storage()

                handled = self._video_consumer.handle_event(payload)

                self.assertTrue(handled)
                self.assertEqual(self._video_consumer._video_chunks, {})

    def test_video_completed_event_chunks_are_out_of_order(self) -> None:
        first_bytes = b"first-"
        second_bytes = b"second"
        source_bucket = "source-video-chunks"
        first_key = "videos/video-1/chunks/000000"
        second_key = "videos/video-1/chunks/000001"
        video_bytes = first_bytes + second_bytes
        first_chunk = self._chunk_event(
            chunk_count=2,
            bucket=source_bucket,
            object_key=first_key,
            size_bytes=len(first_bytes),
            sha256=hashlib.sha256(first_bytes).hexdigest(),
        )
        second_chunk = self._chunk_event(
            chunk_index=1,
            chunk_count=2,
            bucket=source_bucket,
            object_key=second_key,
            offset_bytes=len(first_bytes),
            size_bytes=len(second_bytes),
            sha256=hashlib.sha256(second_bytes).hexdigest(),
        )
        other_video_chunk = self._chunk_event(video_id="video-2")
        self._reset_consumer_storage(
            {
                (source_bucket, first_key): first_bytes,
                (source_bucket, second_key): second_bytes,
            }
        )
        storage = self._storage
        completion = self._completed_event(
            chunk_count=2,
            total_size_bytes=len(video_bytes),
            sha256=hashlib.sha256(video_bytes).hexdigest(),
        )

        second_chunk_handled = self._video_consumer.handle_event(second_chunk)
        first_chunk_handled = self._video_consumer.handle_event(first_chunk)
        other_video_chunk_handled = self._video_consumer.handle_event(
            other_video_chunk
        )
        completion_handled = self._video_consumer.handle_event(completion)

        self.assertTrue(second_chunk_handled)
        self.assertTrue(first_chunk_handled)
        self.assertTrue(other_video_chunk_handled)
        self.assertTrue(completion_handled)
        self.assertEqual(
            storage.get_object.call_args_list,
            [
                call(source_bucket, first_key),
                call(source_bucket, second_key),
            ],
        )
        storage.put_object.assert_called_once_with(
            VIDEO_ASSEMBLED_BUCKET,
            "videos/video-1/sample.mp4",
            video_bytes,
            content_type="video/mp4",
        )
        self.assertEqual(
            self._video_consumer._video_chunks,
            {
                "video-2": {
                    "chunk_count": 1,
                    "chunks": {0: other_video_chunk},
                }
            },
        )

    def test_empty_video_completed_event_writes_empty_object(self) -> None:
        storage = self._storage
        completion = self._completed_event(
            chunk_count=0,
            total_size_bytes=0,
            sha256=hashlib.sha256(b"").hexdigest(),
        )

        handled = self._video_consumer.handle_event(completion)

        self.assertTrue(handled)
        storage.get_object.assert_not_called()
        storage.put_object.assert_called_once_with(
            VIDEO_ASSEMBLED_BUCKET,
            "videos/video-1/sample.mp4",
            b"",
            content_type="video/mp4",
        )

    def test_incomplete_video_does_not_read_or_write_objects(self) -> None:
        storage = self._storage
        chunk = self._chunk_event(chunk_count=2)

        self._video_consumer.handle_event(chunk)
        handled = self._video_consumer.handle_event(
            self._completed_event(chunk_count=2, total_size_bytes=8)
        )

        self.assertTrue(handled)
        storage.get_object.assert_not_called()
        storage.put_object.assert_not_called()
        self.assertIn("video-1", self._video_consumer._video_chunks)

    def test_invalid_completion_does_not_read_or_write_objects(self) -> None:
        storage = self._storage
        chunk = self._chunk_event()

        self._video_consumer.handle_event(chunk)
        handled = self._video_consumer.handle_event(
            self._completed_event(total_size_bytes=-1)
        )

        self.assertTrue(handled)
        storage.get_object.assert_not_called()
        storage.put_object.assert_not_called()
        self.assertEqual(
            self._video_consumer._video_chunks.get("video-1"),
            {"chunk_count": 1, "chunks": {0: chunk}},
        )

    def test_chunk_object_read_failure_preserves_metadata_and_skips_write(
        self,
    ) -> None:
        storage = self._storage
        storage.get_object.side_effect = OSError("chunk object unavailable")
        chunk = self._chunk_event()

        self._video_consumer.handle_event(chunk)

        with self.assertRaisesRegex(OSError, "chunk object unavailable"):
            self._video_consumer.handle_event(self._completed_event())

        storage.put_object.assert_not_called()
        self.assertEqual(
            self._video_consumer._video_chunks.get("video-1"),
            {"chunk_count": 1, "chunks": {0: chunk}},
        )

    def test_assembly_checksum_failures_preserve_metadata_and_skip_write(
        self,
    ) -> None:
        video_bytes = b"chunk bytes"
        source_bucket = "source-video-chunks"
        object_key = "videos/video-1/chunks/000000"
        cases = (
            (
                "chunk checksum mismatch",
                "b" * 64,
                hashlib.sha256(video_bytes).hexdigest(),
            ),
            (
                "whole video checksum mismatch",
                hashlib.sha256(video_bytes).hexdigest(),
                "b" * 64,
            ),
        )

        for case_name, chunk_sha256, completed_sha256 in cases:
            with self.subTest(case=case_name):
                self._reset_consumer_storage(
                    {(source_bucket, object_key): video_bytes}
                )
                storage = self._storage
                chunk = self._chunk_event(
                    bucket=source_bucket,
                    object_key=object_key,
                    size_bytes=len(video_bytes),
                    sha256=chunk_sha256,
                )

                self._video_consumer.handle_event(chunk)

                with self.assertRaises(ValueError):
                    self._video_consumer.handle_event(
                        self._completed_event(
                            total_size_bytes=len(video_bytes),
                            sha256=completed_sha256,
                        )
                    )

                storage.put_object.assert_not_called()
                self.assertEqual(
                    self._video_consumer._video_chunks.get("video-1"),
                    {"chunk_count": 1, "chunks": {0: chunk}},
                )

    def test_assembled_object_write_failure_preserves_metadata(self) -> None:
        video_bytes = b"video bytes"
        source_bucket = "source-video-chunks"
        object_key = "videos/video-1/chunks/000000"
        self._reset_consumer_storage(
            {(source_bucket, object_key): video_bytes}
        )
        storage = self._storage
        storage.put_object.side_effect = OSError("assembled bucket unavailable")
        chunk = self._chunk_event(
            bucket=source_bucket,
            object_key=object_key,
            size_bytes=len(video_bytes),
            sha256=hashlib.sha256(video_bytes).hexdigest(),
        )

        self._video_consumer.handle_event(chunk)

        with self.assertRaisesRegex(OSError, "assembled bucket unavailable"):
            self._video_consumer.handle_event(
                self._completed_event(
                    total_size_bytes=len(video_bytes),
                    sha256=hashlib.sha256(video_bytes).hexdigest(),
                )
            )

        storage.put_object.assert_called_once()
        self.assertEqual(
            self._video_consumer._video_chunks.get("video-1"),
            {"chunk_count": 1, "chunks": {0: chunk}},
        )

    def test_video_completed_event_without_cached_chunks_is_rejected(self) -> None:
        handled = self._video_consumer.handle_event(self._completed_event())

        self.assertTrue(handled)
        self.assertEqual(self._video_consumer._video_chunks, {})

    def test_video_completed_event_with_missing_chunks_is_rejected(self) -> None:
        for missing_index in (0, 1, 2):
            with self.subTest(missing_index=missing_index):
                self._reset_consumer_storage()
                stored_chunks = {}
                for chunk_index in range(3):
                    if chunk_index == missing_index:
                        continue
                    chunk = self._chunk_event(
                        chunk_index=chunk_index,
                        chunk_count=3,
                        offset_bytes=chunk_index * 4,
                        object_key=(
                            f"videos/video-1/chunks/{chunk_index:06d}"
                        ),
                    )
                    stored_chunks[chunk_index] = chunk
                    self._video_consumer.handle_event(chunk)

                handled = self._video_consumer.handle_event(
                    self._completed_event(
                        chunk_count=3,
                        total_size_bytes=12,
                    )
                )

                self.assertTrue(handled)
                self.assertEqual(
                    self._video_consumer._video_chunks.get("video-1"),
                    {
                        "chunk_count": 3,
                        "chunks": stored_chunks,
                    },
                )

    def test_video_completed_event_with_mismatched_chunk_count_is_rejected(
        self,
    ) -> None:
        chunk = self._chunk_event(chunk_count=2)

        self._video_consumer.handle_event(chunk)
        handled = self._video_consumer.handle_event(
            self._completed_event(chunk_count=3, total_size_bytes=8)
        )

        self.assertTrue(handled)
        self.assertEqual(
            self._video_consumer._video_chunks.get("video-1"),
            {
                "chunk_count": 2,
                "chunks": {0: chunk},
            },
        )

    def test_video_completed_event_with_mismatched_size_is_rejected(self) -> None:
        chunk = self._chunk_event()

        self._video_consumer.handle_event(chunk)
        handled = self._video_consumer.handle_event(
            self._completed_event(total_size_bytes=5)
        )

        self.assertTrue(handled)
        self.assertEqual(
            self._video_consumer._video_chunks.get("video-1"),
            {
                "chunk_count": 1,
                "chunks": {0: chunk},
            },
        )

    def test_video_completed_event_with_noncontiguous_chunk_offsets_is_rejected(
        self,
    ) -> None:
        for invalid_offset in (3, 5):
            with self.subTest(offset_bytes=invalid_offset):
                self._reset_consumer_storage()
                first_chunk = self._chunk_event(chunk_count=2)
                second_chunk = self._chunk_event(
                    chunk_index=1,
                    chunk_count=2,
                    offset_bytes=invalid_offset,
                    object_key="videos/video-1/chunks/000001",
                    sha256="b" * 64,
                )

                self._video_consumer.handle_event(first_chunk)
                self._video_consumer.handle_event(second_chunk)

                handled = self._video_consumer.handle_event(
                    self._completed_event(
                        chunk_count=2,
                        total_size_bytes=8,
                    )
                )

                self.assertTrue(handled)
                self.assertEqual(
                    self._video_consumer._video_chunks.get("video-1"),
                    {
                        "chunk_count": 2,
                        "chunks": {0: first_chunk, 1: second_chunk},
                    },
                )

    def test_empty_video_completed_event_is_valid_without_cached_chunks(self) -> None:
        payload = self._completed_event(
            chunk_count=0,
            total_size_bytes=0,
            sha256="e3b0c44298fc1c149afbf4c8996fb924"
            "27ae41e4649b934ca495991b7852b855",
        )

        handled = self._video_consumer.handle_event(payload)

        self.assertTrue(handled)
        self.assertEqual(self._video_consumer._video_chunks, {})

    def test_empty_video_with_nonzero_size_is_rejected(self) -> None:
        handled = self._video_consumer.handle_event(
            self._completed_event(chunk_count=0, total_size_bytes=1)
        )

        self.assertTrue(handled)
        self.assertEqual(self._video_consumer._video_chunks, {})

    def test_video_completed_event_with_missing_required_fields_is_rejected(
        self,
    ) -> None:
        for field in sorted(VideoCompletedMessage.__required_keys__):
            with self.subTest(field=field):
                self._reset_consumer_storage()
                payload = self._completed_event()
                del payload[field]

                if field == "event_type":
                    self.assertFalse(self._video_consumer.handle_event(payload))
                    self.assertEqual(self._video_consumer._video_chunks, {})
                    continue

                chunk = self._chunk_event()
                self._video_consumer.handle_event(chunk)

                handled = self._video_consumer.handle_event(payload)

                self.assertTrue(handled)
                self.assertEqual(
                    self._video_consumer._video_chunks.get("video-1"),
                    {
                        "chunk_count": 1,
                        "chunks": {0: chunk},
                    },
                )

    def test_invalid_video_completed_metadata_is_rejected_and_retained(
        self,
    ) -> None:
        invalid_values = (
            ("schema_version", 2),
            ("schema_version", True),
            ("schema_version", "1"),
            ("event_id", ""),
            ("event_id", 1),
            ("video_id", ""),
            ("video_id", 1),
            ("created_at", ""),
            ("created_at", 1),
            ("file_name", ""),
            ("file_name", 1),
            ("content_type", ""),
            ("content_type", 1),
            ("total_size_bytes", -1),
            ("total_size_bytes", True),
            ("total_size_bytes", 1.5),
            ("total_size_bytes", "4"),
            ("total_size_bytes", 0),
            ("chunk_count", -1),
            ("chunk_count", True),
            ("chunk_count", 1.5),
            ("chunk_count", "1"),
            ("chunk_count", 0),
            ("sha256", ""),
            ("sha256", "a" * 63),
            ("sha256", "g" * 64),
            ("sha256", 1),
        )

        for field, invalid_value in invalid_values:
            with self.subTest(field=field, value=invalid_value):
                self._reset_consumer_storage()
                chunk = self._chunk_event()

                self._video_consumer.handle_event(chunk)

                payload = self._completed_event()
                payload[field] = invalid_value
                handled = self._video_consumer.handle_event(payload)

                self.assertTrue(handled)
                self.assertEqual(
                    self._video_consumer._video_chunks.get("video-1"),
                    {
                        "chunk_count": 1,
                        "chunks": {0: chunk},
                    },
                )

    def test_completion_with_unknown_event_type_does_not_change_state(
        self,
    ) -> None:
        chunk = self._chunk_event()

        self._video_consumer.handle_event(chunk)

        payloads = (
            self._completed_event(event_type="video.finished"),
            {
                key: value
                for key, value in self._completed_event().items()
                if key != "event_type"
            },
        )
        for payload in payloads:
            with self.subTest(payload=payload):
                self.assertFalse(self._video_consumer.handle_event(payload))
                self.assertEqual(
                    self._video_consumer._video_chunks.get("video-1"),
                    {
                        "chunk_count": 1,
                        "chunks": {0: chunk},
                    },
                )

    def test_unrecognized_event_is_not_handled(self) -> None:
        self.assertFalse(
            self._video_consumer.handle_event({"event_type": "unknown"})
        )

    def _reset_consumer_storage(
        self,
        objects: dict[tuple[str, str], bytes] | None = None,
    ) -> None:
        self._storage_objects = {} if objects is None else objects
        self._storage = self._mock_storage(self._storage_objects)
        self._video_consumer = VideoConsumer(storage=self._storage)

    @staticmethod
    def _chunk_event(
        video_id: str = "video-1",
        chunk_index: int = 0,
        chunk_count: int = 1,
        **overrides: object,
    ) -> dict[str, object]:
        payload: dict[str, object] = {
            "schema_version": 1,
            "event_type": "video.chunk",
            "event_id": f"event-{video_id}-{chunk_index}",
            "video_id": video_id,
            "created_at": "2026-01-01T00:00:00Z",
            "chunk_index": chunk_index,
            "chunk_count": chunk_count,
            "bucket": "video-chunks",
            "object_key": f"videos/{video_id}/chunks/{chunk_index:06d}",
            "offset_bytes": chunk_index * 4,
            "size_bytes": 4,
            "sha256": "a" * 64,
        }
        payload.update(overrides)
        return payload

    @staticmethod
    def _completed_event(
        video_id: str = "video-1",
        chunk_count: int = 1,
        total_size_bytes: int = 4,
        **overrides: object,
    ) -> dict[str, object]:
        payload: dict[str, object] = {
            "schema_version": 1,
            "event_type": "video.completed",
            "event_id": f"completed-{video_id}",
            "video_id": video_id,
            "created_at": "2026-01-01T00:00:00Z",
            "file_name": "sample.mp4",
            "content_type": "video/mp4",
            "total_size_bytes": total_size_bytes,
            "sha256": "a" * 64,
            "chunk_count": chunk_count,
        }
        payload.update(overrides)
        return payload

    @staticmethod
    def _mock_storage(
        objects: dict[tuple[str, str], bytes],
    ) -> MagicMock:
        storage = MagicMock()

        def get_object(bucket: str, object_key: str) -> bytes:
            return objects[(bucket, object_key)]

        storage.get_object.side_effect = get_object
        return storage
