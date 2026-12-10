import unittest

from multimodal_stream.video.message_types import (
    VideoChunkMessage,
    VideoCompletedMessage,
)
from multimodal_stream.video.video_metadata_processor import (
    ChunkErrorCode,
    VideoCompletedErrorCode,
    VideoChunkCollection,
    VideoMetadataProcessor,
)


class VideoMetadataProcessorTests(unittest.TestCase):
    def setUp(self) -> None:
        self._processor = VideoMetadataProcessor()

    def test_is_video_chunk_metadata_valid_accepts_when_video_has_no_existing_state(
        self,
    ) -> None:
        result = self._processor.is_video_chunk_metadata_valid(self._build_payload(), {})

        self.assertIsNone(result)

    def test_is_video_chunk_metadata_valid_rejects_when_required_field_is_missing(
        self,
    ) -> None:
        for field in sorted(VideoChunkMessage.__required_keys__):
            with self.subTest(field=field):
                payload = self._build_payload()
                del payload[field]
                result = self._processor.is_video_chunk_metadata_valid(payload, {})

                self.assertEqual(result, ChunkErrorCode.MISSING_REQUIRED_FIELDS)

    def test_is_video_chunk_metadata_valid_rejects_when_schema_version_is_unsupported(
        self,
    ) -> None:
        for version in (2, True, "1"):
            with self.subTest(version=version):
                result = self._processor.is_video_chunk_metadata_valid(self._build_payload(schema_version=version), {})

                self.assertEqual(result, ChunkErrorCode.UNSUPPORTED_SCHEMA_VERSION)

    def test_is_video_chunk_metadata_valid_rejects_when_event_type_is_invalid(
        self,
    ) -> None:
        result = self._processor.is_video_chunk_metadata_valid(self._build_payload(event_type="video.completed"), {})

        self.assertEqual(result, ChunkErrorCode.INVALID_EVENT_TYPE)

    def test_is_video_chunk_metadata_valid_rejects_when_string_field_is_invalid(
        self,
    ) -> None:
        invalid_fields = (
            ("event_id", "", ChunkErrorCode.INVALID_EVENT_ID),
            ("event_id", 1, ChunkErrorCode.INVALID_EVENT_ID),
            ("video_id", "", ChunkErrorCode.INVALID_VIDEO_ID),
            ("video_id", 1, ChunkErrorCode.INVALID_VIDEO_ID),
            ("created_at", "", ChunkErrorCode.INVALID_CREATED_AT),
            ("created_at", 1, ChunkErrorCode.INVALID_CREATED_AT),
            ("bucket", "", ChunkErrorCode.INVALID_BUCKET),
            ("bucket", 1, ChunkErrorCode.INVALID_BUCKET),
            ("object_key", "", ChunkErrorCode.INVALID_OBJECT_KEY),
            ("object_key", 1, ChunkErrorCode.INVALID_OBJECT_KEY),
        )
        for field, value, expected_error in invalid_fields:
            with self.subTest(field=field, value=value):
                result = self._processor.is_video_chunk_metadata_valid(self._build_payload(**{field: value}), {})
                self.assertEqual(result, expected_error)

    def test_is_video_chunk_metadata_valid_rejects_when_chunk_index_is_invalid(
        self,
    ) -> None:
        for chunk_index in (True, -1, "0", 0.5):
            with self.subTest(chunk_index=chunk_index):
                result = self._processor.is_video_chunk_metadata_valid(self._build_payload(chunk_index=chunk_index), {})
                self.assertEqual(result, ChunkErrorCode.INVALID_CHUNK_INDEX)

    def test_is_video_chunk_metadata_valid_rejects_when_chunk_index_is_out_of_range(
        self,
    ) -> None:
        result = self._processor.is_video_chunk_metadata_valid(self._build_payload(chunk_index=1, chunk_count=1), {})
        self.assertEqual(result, ChunkErrorCode.CHUNK_INDEX_OUT_OF_RANGE)

    def test_is_video_chunk_metadata_valid_rejects_when_chunk_count_is_invalid(
        self,
    ) -> None:
        for chunk_count in (True, 0, -1, "1"):
            with self.subTest(chunk_count=chunk_count):
                result = self._processor.is_video_chunk_metadata_valid(self._build_payload(chunk_count=chunk_count), {})
                self.assertEqual(result, ChunkErrorCode.INVALID_CHUNK_COUNT)

    def test_is_video_chunk_metadata_valid_rejects_when_offset_is_invalid(
        self,
    ) -> None:
        for offset_bytes in (True, -1, "0", 0.5):
            with self.subTest(offset_bytes=offset_bytes):
                result = self._processor.is_video_chunk_metadata_valid(self._build_payload(offset_bytes=offset_bytes), {})
                self.assertEqual(result, ChunkErrorCode.INVALID_OFFSET_BYTES)

    def test_is_video_chunk_metadata_valid_rejects_when_size_is_invalid(
        self,
    ) -> None:
        for size_bytes in (True, 0, -1, "4"):
            with self.subTest(size_bytes=size_bytes):
                result = self._processor.is_video_chunk_metadata_valid(self._build_payload(size_bytes=size_bytes), {})
                self.assertEqual(result, ChunkErrorCode.INVALID_SIZE_BYTES)

    def test_is_video_chunk_metadata_valid_rejects_when_sha256_is_invalid(
        self,
    ) -> None:
        for sha256 in ("a" * 63, "g" * 64, 1):
            with self.subTest(sha256=sha256):
                result = self._processor.is_video_chunk_metadata_valid(self._build_payload(sha256=sha256), {})
                self.assertEqual(result, ChunkErrorCode.INVALID_SHA256)

    def test_is_video_chunk_metadata_valid_accepts_when_sha256_is_uppercase_hex(
        self,
    ) -> None:
        result = self._processor.is_video_chunk_metadata_valid(self._build_payload(sha256="A" * 64), {})
        self.assertIsNone(result)

    def test_is_video_chunk_metadata_valid_rejects_when_chunk_count_differs_from_existing_video(
        self,
    ) -> None:
        video_chunks: dict[str, VideoChunkCollection] = {
            "video-1": {
                "chunk_count": 2,
                "chunks": {},
            }
        }
        result = self._processor.is_video_chunk_metadata_valid(self._build_payload(), video_chunks)
        self.assertEqual(result, ChunkErrorCode.INCONSISTENT_CHUNK_COUNT)

    def test_is_video_chunk_metadata_valid_rejects_when_duplicate_chunk_conflicts(
        self,
    ) -> None:
        original_chunk = self._build_payload()
        conflicting_chunk = self._build_payload(object_key="different-object-key")
        video_chunks: dict[str, VideoChunkCollection] = {
            "video-1": {
                "chunk_count": 1,
                "chunks": {0: conflicting_chunk},
            }
        }
        result = self._processor.is_video_chunk_metadata_valid(original_chunk, video_chunks)
        self.assertEqual(result, ChunkErrorCode.CONFLICTING_DUPLICATE)

    def test_is_video_chunk_metadata_valid_accepts_when_duplicate_chunk_is_identical(
        self,
    ) -> None:
        payload = self._build_payload()
        video_chunks: dict[str, VideoChunkCollection] = {
            "video-1": {
                "chunk_count": 1,
                "chunks": {0: payload},
            }
        }
        result = self._processor.is_video_chunk_metadata_valid(payload, video_chunks)
        self.assertIsNone(result)

    def test_is_video_chunk_metadata_valid_accepts_when_chunk_is_new_for_existing_video(
        self,
    ) -> None:
        first_chunk = self._build_payload(chunk_index=0, chunk_count=2)
        next_chunk = self._build_payload(
            chunk_index=1,
            chunk_count=2,
            offset_bytes=4,
            object_key="videos/video-1/chunks/000001",
        )
        video_chunks: dict[str, VideoChunkCollection] = {
            "video-1": {
                "chunk_count": 2,
                "chunks": {0: first_chunk},
            }
        }
        result = self._processor.is_video_chunk_metadata_valid(next_chunk, video_chunks)
        self.assertIsNone(result)

    def test_is_video_completed_metadata_valid_accepts_when_video_has_no_chunks(
        self,
    ) -> None:
        payload = self._build_completed_payload(chunk_count=0, total_size_bytes=0)
        result = self._processor.is_video_completed_metadata_valid(payload, {})

        self.assertIsNone(result)

    def test_is_video_completed_metadata_valid_rejects_when_required_field_is_missing(
        self,
    ) -> None:
        for field in sorted(VideoCompletedMessage.__required_keys__):
            with self.subTest(field=field):
                payload = self._build_completed_payload()
                del payload[field]
                result = self._processor.is_video_completed_metadata_valid(payload, {})
                expected = (
                    VideoCompletedErrorCode.MISSING_REQUIRED_FIELDS,
                    {"missing_fields": [field]},
                )

                self.assertEqual(result, expected)

    def test_is_video_completed_metadata_valid_rejects_when_schema_version_is_unsupported(
        self,
    ) -> None:
        for version in (2, True, "1"):
            with self.subTest(version=version):
                payload = self._build_completed_payload(schema_version=version)
                result = self._processor.is_video_completed_metadata_valid(payload, {})
                expected = (VideoCompletedErrorCode.UNSUPPORTED_SCHEMA_VERSION, {})

                self.assertEqual(result, expected)

    def test_is_video_completed_metadata_valid_rejects_when_event_type_is_invalid(
        self,
    ) -> None:
        payload = self._build_completed_payload(event_type="video.chunk")
        result = self._processor.is_video_completed_metadata_valid(payload, {})

        self.assertEqual(result, (VideoCompletedErrorCode.INVALID_EVENT_TYPE, {}))

    def test_is_video_completed_metadata_valid_rejects_when_string_field_is_invalid(
        self,
    ) -> None:
        invalid_fields = (
            ("event_id", "", VideoCompletedErrorCode.INVALID_EVENT_ID),
            ("event_id", 1, VideoCompletedErrorCode.INVALID_EVENT_ID),
            ("video_id", "", VideoCompletedErrorCode.INVALID_VIDEO_ID),
            ("video_id", 1, VideoCompletedErrorCode.INVALID_VIDEO_ID),
            ("created_at", "", VideoCompletedErrorCode.INVALID_CREATED_AT),
            ("created_at", 1, VideoCompletedErrorCode.INVALID_CREATED_AT),
            ("file_name", "", VideoCompletedErrorCode.INVALID_FILE_NAME),
            ("file_name", 1, VideoCompletedErrorCode.INVALID_FILE_NAME),
            ("content_type", "", VideoCompletedErrorCode.INVALID_CONTENT_TYPE),
            ("content_type", 1, VideoCompletedErrorCode.INVALID_CONTENT_TYPE),
        )
        for field, value, error_code in invalid_fields:
            with self.subTest(field=field, value=value):
                payload = self._build_completed_payload(**{field: value})
                result = self._processor.is_video_completed_metadata_valid(payload, {})

                self.assertEqual(result, (error_code, {}))

    def test_is_video_completed_metadata_valid_rejects_when_total_size_is_invalid(
        self,
    ) -> None:
        for total_size_bytes in (True, -1, "4", 4.0):
            with self.subTest(total_size_bytes=total_size_bytes):
                payload = self._build_completed_payload(
                    total_size_bytes=total_size_bytes
                )
                result = self._processor.is_video_completed_metadata_valid(payload, {})
                expected = (VideoCompletedErrorCode.INVALID_TOTAL_SIZE_BYTES, {})

                self.assertEqual(result, expected)

    def test_is_video_completed_metadata_valid_rejects_when_chunk_count_is_invalid(
        self,
    ) -> None:
        for chunk_count in (True, -1, "1", 1.0):
            with self.subTest(chunk_count=chunk_count):
                payload = self._build_completed_payload(chunk_count=chunk_count)
                result = self._processor.is_video_completed_metadata_valid(payload, {})
                expected = (VideoCompletedErrorCode.INVALID_CHUNK_COUNT, {})

                self.assertEqual(result, expected)

    def test_is_video_completed_metadata_valid_rejects_when_video_size_is_inconsistent(
        self,
    ) -> None:
        for chunk_count, total_size_bytes in ((0, 1), (1, 0)):
            with self.subTest(
                chunk_count=chunk_count,
                total_size_bytes=total_size_bytes,
            ):
                payload = self._build_completed_payload(
                    chunk_count=chunk_count,
                    total_size_bytes=total_size_bytes,
                )
                result = self._processor.is_video_completed_metadata_valid(payload, {})
                expected = (VideoCompletedErrorCode.INCONSISTENT_VIDEO_SIZE, {})

                self.assertEqual(result, expected)

    def test_is_video_completed_metadata_valid_rejects_when_sha256_is_invalid(
        self,
    ) -> None:
        for sha256 in ("a" * 63, "g" * 64, 1):
            with self.subTest(sha256=sha256):
                payload = self._build_completed_payload(sha256=sha256)
                result = self._processor.is_video_completed_metadata_valid(payload, {})

                self.assertEqual(result, (VideoCompletedErrorCode.INVALID_SHA256, {}))

    def test_is_video_completed_metadata_valid_rejects_when_empty_video_has_chunk_metadata(
        self,
    ) -> None:
        payload = self._build_completed_payload(chunk_count=0, total_size_bytes=0)
        video_chunks: dict[str, VideoChunkCollection] = {
            "video-1": {"chunk_count": 0, "chunks": {}}
        }
        result = self._processor.is_video_completed_metadata_valid(
            payload,
            video_chunks,
        )
        expected = (VideoCompletedErrorCode.UNEXPECTED_CHUNK_METADATA, {})

        self.assertEqual(result, expected)

    def test_is_video_completed_metadata_valid_rejects_when_chunk_metadata_is_missing(
        self,
    ) -> None:
        payload = self._build_completed_payload()
        result = self._processor.is_video_completed_metadata_valid(payload, {})

        self.assertEqual(result, (VideoCompletedErrorCode.MISSING_CHUNK_METADATA, {}))

    def test_is_video_completed_metadata_valid_rejects_when_chunk_count_differs_from_existing_video(
        self,
    ) -> None:
        payload = self._build_completed_payload(chunk_count=2, total_size_bytes=8)
        video_chunks: dict[str, VideoChunkCollection] = {
            "video-1": {"chunk_count": 1, "chunks": {}}
        }
        result = self._processor.is_video_completed_metadata_valid(
            payload,
            video_chunks,
        )
        expected = (
            VideoCompletedErrorCode.INCONSISTENT_CHUNK_COUNT,
            {"stored_chunk_count": 1},
        )

        self.assertEqual(result, expected)

    def test_is_video_completed_metadata_valid_rejects_when_chunk_index_is_missing(
        self,
    ) -> None:
        payload = self._build_completed_payload(chunk_count=2, total_size_bytes=8)
        chunk = self._build_payload(
            chunk_index=1,
            chunk_count=2,
            offset_bytes=4,
        )
        video_chunks: dict[str, VideoChunkCollection] = {
            "video-1": {"chunk_count": 2, "chunks": {1: chunk}}
        }
        result = self._processor.is_video_completed_metadata_valid(
            payload,
            video_chunks,
        )
        expected = (
            VideoCompletedErrorCode.MISSING_CHUNK_INDEX,
            {"missing_chunk_indexes": [0]},
        )

        self.assertEqual(result, expected)

    def test_is_video_completed_metadata_valid_rejects_when_chunk_offset_is_invalid(
        self,
    ) -> None:
        payload = self._build_completed_payload(chunk_count=2, total_size_bytes=8)
        first_chunk = self._build_payload(chunk_index=0, chunk_count=2)
        second_chunk = self._build_payload(
            chunk_index=1,
            chunk_count=2,
            offset_bytes=3,
        )
        video_chunks: dict[str, VideoChunkCollection] = {
            "video-1": {
                "chunk_count": 2,
                "chunks": {0: first_chunk, 1: second_chunk},
            }
        }
        result = self._processor.is_video_completed_metadata_valid(
            payload,
            video_chunks,
        )
        expected = (
            VideoCompletedErrorCode.INVALID_CHUNK_OFFSET,
            {
                "chunk_index": 1,
                "expected_offset_bytes": 4,
                "actual_offset_bytes": 3,
            },
        )

        self.assertEqual(result, expected)

    def test_is_video_completed_metadata_valid_rejects_when_total_size_differs_from_chunks(
        self,
    ) -> None:
        payload = self._build_completed_payload(total_size_bytes=5)
        video_chunks: dict[str, VideoChunkCollection] = {
            "video-1": {
                "chunk_count": 1,
                "chunks": {0: self._build_payload()},
            }
        }
        result = self._processor.is_video_completed_metadata_valid(
            payload,
            video_chunks,
        )
        expected = (
            VideoCompletedErrorCode.INCONSISTENT_TOTAL_SIZE,
            {
                "expected_total_size_bytes": 5,
                "actual_total_size_bytes": 4,
            },
        )

        self.assertEqual(result, expected)

    def test_is_video_completed_metadata_valid_accepts_when_chunks_are_complete_and_consistent(
        self,
    ) -> None:
        payload = self._build_completed_payload(chunk_count=2, total_size_bytes=8)
        first_chunk = self._build_payload(chunk_index=0, chunk_count=2)
        second_chunk = self._build_payload(
            chunk_index=1,
            chunk_count=2,
            offset_bytes=4,
        )
        video_chunks: dict[str, VideoChunkCollection] = {
            "video-1": {
                "chunk_count": 2,
                "chunks": {0: first_chunk, 1: second_chunk},
            }
        }
        result = self._processor.is_video_completed_metadata_valid(
            payload,
            video_chunks,
        )

        self.assertIsNone(result)

    @staticmethod
    def _build_payload(**overrides: object) -> dict[str, object]:
        payload: dict[str, object] = {
            "schema_version": 1,
            "event_type": "video.chunk",
            "event_id": "event-1",
            "video_id": "video-1",
            "created_at": "2025-01-01T00:00:00+00:00",
            "chunk_index": 0,
            "chunk_count": 1,
            "bucket": "video-chunks",
            "object_key": "videos/video-1/chunks/000000",
            "offset_bytes": 0,
            "size_bytes": 4,
            "sha256": "a" * 64,
        }
        payload.update(overrides)
        return payload

    @staticmethod
    def _build_completed_payload(**overrides: object) -> dict[str, object]:
        payload: dict[str, object] = {
            "schema_version": 1,
            "event_type": "video.completed",
            "event_id": "completed-event-1",
            "video_id": "video-1",
            "created_at": "2025-01-01T00:00:00+00:00",
            "file_name": "sample.mp4",
            "content_type": "video/mp4",
            "total_size_bytes": 4,
            "sha256": "a" * 64,
            "chunk_count": 1,
        }
        payload.update(overrides)
        return payload