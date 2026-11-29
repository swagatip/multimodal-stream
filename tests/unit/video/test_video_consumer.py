import unittest

from multimodal_stream.video.message_types import VideoChunkMessage
from multimodal_stream.video.video_consumer import (
    ChunkErrorCode,
    VideoConsumer,
)


class VideoConsumerTests(unittest.TestCase):
    def test_video_chunk_event_is_stored(self) -> None:
        payload = self._chunk_event()
        consumer = VideoConsumer()

        with self.assertLogs(
            "multimodal_stream.video.video_consumer",
            level="INFO",
        ) as logs:
            handled = consumer.handle_event(payload)

        self.assertTrue(handled)
        self.assertEqual(
            logs.records[0].msg,
            "Received video chunk metadata: %s",
        )
        self.assertEqual(logs.records[0].args, payload)
        self.assertEqual(
            consumer._video_chunks,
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
        consumer = VideoConsumer()

        with self.assertLogs(
            "multimodal_stream.video.video_consumer",
            level="INFO",
        ):
            consumer.handle_event(second_chunk)
            consumer.handle_event(first_chunk)

        self.assertEqual(
            consumer._video_chunks["video-1"],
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
        consumer = VideoConsumer()

        with self.assertLogs(
            "multimodal_stream.video.video_consumer",
            level="INFO",
        ):
            consumer.handle_event(first_video_chunk)
            consumer.handle_event(second_video_chunk)

        self.assertEqual(
            consumer._video_chunks,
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
        consumer = VideoConsumer()

        with self.assertLogs(
            "multimodal_stream.video.video_consumer",
            level="INFO",
        ) as logs:
            consumer.handle_event(payload)
            consumer.handle_event(payload)

        self.assertEqual(
            logs.records[-1].msg,
            "Ignoring duplicate video chunk metadata: "
            "video_id=%s chunk_index=%d.",
        )
        self.assertEqual(logs.records[-1].args, ("video-1", 0))
        self.assertEqual(
            consumer._video_chunks["video-1"]["chunks"],
            {0: payload},
        )

    def test_conflicting_duplicate_is_logged_and_original_is_retained(self) -> None:
        original = self._chunk_event()
        conflict = self._chunk_event(
            object_key="videos/video-1/chunks/other",
        )
        consumer = VideoConsumer()

        with self.assertLogs(
            "multimodal_stream.video.video_consumer",
            level="INFO",
        ):
            consumer.handle_event(original)

        with self.assertLogs(
            "multimodal_stream.video.video_consumer",
            level="ERROR",
        ) as logs:
            handled = consumer.handle_event(conflict)

        self.assertTrue(handled)
        self.assertEqual(len(logs.records), 1)
        self.assertEqual(
            logs.records[0].args[0],
            ChunkErrorCode.CONFLICTING_DUPLICATE.value,
        )
        self.assertEqual(
            logs.records[0].args[1],
            {
                "event_id": "event-video-1-0",
                "video_id": "video-1",
                "chunk_index": 0,
            },
        )
        self.assertEqual(
            consumer._video_chunks["video-1"]["chunks"],
            {0: original},
        )

    def test_inconsistent_chunk_count_is_logged_and_not_stored(self) -> None:
        first_chunk = self._chunk_event(chunk_index=0, chunk_count=2)
        inconsistent_chunk = self._chunk_event(
            chunk_index=1,
            chunk_count=3,
            offset_bytes=4,
            object_key="videos/video-1/chunks/000001",
            sha256="b" * 64,
        )
        consumer = VideoConsumer()

        with self.assertLogs(
            "multimodal_stream.video.video_consumer",
            level="INFO",
        ):
            consumer.handle_event(first_chunk)

        with self.assertLogs(
            "multimodal_stream.video.video_consumer",
            level="ERROR",
        ) as logs:
            handled = consumer.handle_event(inconsistent_chunk)

        self.assertTrue(handled)
        self.assertEqual(
            logs.records[0].args[0],
            ChunkErrorCode.INCONSISTENT_CHUNK_COUNT.value,
        )
        self.assertEqual(
            logs.records[0].args[1],
            {
                "event_id": "event-video-1-1",
                "video_id": "video-1",
                "chunk_index": 1,
            },
        )
        self.assertEqual(
            consumer._video_chunks["video-1"],
            {
                "chunk_count": 2,
                "chunks": {0: first_chunk},
            },
        )

    def test_invalid_chunk_is_skipped_and_later_valid_chunk_is_stored(self) -> None:
        invalid_chunk = self._chunk_event(chunk_index=-1)
        valid_chunk = self._chunk_event()
        consumer = VideoConsumer()

        with self.assertLogs(
            "multimodal_stream.video.video_consumer",
            level="ERROR",
        ) as logs:
            handled = consumer.handle_event(invalid_chunk)

        self.assertTrue(handled)
        self.assertEqual(
            logs.records[0].args[0],
            ChunkErrorCode.INVALID_CHUNK_INDEX.value,
        )
        self.assertEqual(
            logs.records[0].args[1],
            {
                "event_id": "event-video-1--1",
                "video_id": "video-1",
                "chunk_index": -1,
            },
        )
        self.assertEqual(consumer._video_chunks, {})

        with self.assertLogs(
            "multimodal_stream.video.video_consumer",
            level="INFO",
        ):
            handled = consumer.handle_event(valid_chunk)

        self.assertTrue(handled)
        self.assertEqual(
            consumer._video_chunks["video-1"]["chunks"],
            {0: valid_chunk},
        )

    def test_missing_required_chunk_metadata_is_logged_and_skipped(self) -> None:
        for field in sorted(VideoChunkMessage.__required_keys__):
            with self.subTest(field=field):
                payload = self._chunk_event()
                del payload[field]
                consumer = VideoConsumer()

                if field == "event_type":
                    self.assertFalse(consumer.handle_event(payload))
                    self.assertEqual(consumer._video_chunks, {})
                    continue

                with self.assertLogs(
                    "multimodal_stream.video.video_consumer",
                    level="ERROR",
                ) as logs:
                    handled = consumer.handle_event(payload)

                self.assertTrue(handled)
                self.assertEqual(
                    logs.records[0].args[0],
                    ChunkErrorCode.MISSING_REQUIRED_FIELDS.value,
                )
                self.assertEqual(
                    logs.records[0].args[1]["missing_fields"],
                    [field],
                )
                self.assertEqual(consumer._video_chunks, {})

    def test_invalid_chunk_metadata_values_are_logged_and_skipped(self) -> None:
        invalid_values = (
            (
                "schema_version",
                2,
                ChunkErrorCode.UNSUPPORTED_SCHEMA_VERSION,
            ),
            (
                "schema_version",
                True,
                ChunkErrorCode.UNSUPPORTED_SCHEMA_VERSION,
            ),
            ("event_id", "", ChunkErrorCode.INVALID_EVENT_ID),
            ("event_id", 1, ChunkErrorCode.INVALID_EVENT_ID),
            ("video_id", "", ChunkErrorCode.INVALID_VIDEO_ID),
            ("video_id", 1, ChunkErrorCode.INVALID_VIDEO_ID),
            ("created_at", "", ChunkErrorCode.INVALID_CREATED_AT),
            ("created_at", 1, ChunkErrorCode.INVALID_CREATED_AT),
            (
                "chunk_index",
                True,
                ChunkErrorCode.INVALID_CHUNK_INDEX,
            ),
            (
                "chunk_index",
                -1,
                ChunkErrorCode.INVALID_CHUNK_INDEX,
            ),
            (
                "chunk_index",
                "0",
                ChunkErrorCode.INVALID_CHUNK_INDEX,
            ),
            (
                "chunk_index",
                0.5,
                ChunkErrorCode.INVALID_CHUNK_INDEX,
            ),
            (
                "chunk_index",
                1,
                ChunkErrorCode.CHUNK_INDEX_OUT_OF_RANGE,
            ),
            (
                "chunk_count",
                True,
                ChunkErrorCode.INVALID_CHUNK_COUNT,
            ),
            (
                "chunk_count",
                0,
                ChunkErrorCode.INVALID_CHUNK_COUNT,
            ),
            (
                "chunk_count",
                -1,
                ChunkErrorCode.INVALID_CHUNK_COUNT,
            ),
            (
                "chunk_count",
                "1",
                ChunkErrorCode.INVALID_CHUNK_COUNT,
            ),
            ("bucket", "", ChunkErrorCode.INVALID_BUCKET),
            ("bucket", 1, ChunkErrorCode.INVALID_BUCKET),
            ("object_key", "", ChunkErrorCode.INVALID_OBJECT_KEY),
            ("object_key", 1, ChunkErrorCode.INVALID_OBJECT_KEY),
            (
                "offset_bytes",
                -1,
                ChunkErrorCode.INVALID_OFFSET_BYTES,
            ),
            (
                "offset_bytes",
                "0",
                ChunkErrorCode.INVALID_OFFSET_BYTES,
            ),
            (
                "offset_bytes",
                0.5,
                ChunkErrorCode.INVALID_OFFSET_BYTES,
            ),
            (
                "offset_bytes",
                True,
                ChunkErrorCode.INVALID_OFFSET_BYTES,
            ),
            ("size_bytes", 0, ChunkErrorCode.INVALID_SIZE_BYTES),
            ("size_bytes", -1, ChunkErrorCode.INVALID_SIZE_BYTES),
            ("size_bytes", "4", ChunkErrorCode.INVALID_SIZE_BYTES),
            ("size_bytes", True, ChunkErrorCode.INVALID_SIZE_BYTES),
            ("sha256", "not-a-digest", ChunkErrorCode.INVALID_SHA256),
            ("sha256", 1, ChunkErrorCode.INVALID_SHA256),
        )

        for field, invalid_value, expected_code in invalid_values:
            with self.subTest(field=field, value=invalid_value):
                payload = self._chunk_event()
                payload[field] = invalid_value
                consumer = VideoConsumer()

                with self.assertLogs(
                    "multimodal_stream.video.video_consumer",
                    level="ERROR",
                ) as logs:
                    handled = consumer.handle_event(payload)

                self.assertTrue(handled)
                self.assertEqual(logs.records[0].args[0], expected_code.value)
                self.assertEqual(consumer._video_chunks, {})

    def test_video_completed_event_is_logged_and_handled(self) -> None:
        payload = {"event_type": "video.completed"}

        with self.assertLogs(
            "multimodal_stream.video.video_consumer",
            level="INFO",
        ) as logs:
            handled = VideoConsumer().handle_event(payload)

        self.assertTrue(handled)
        self.assertEqual(
            logs.records[0].msg,
            "Received video completed metadata: %s",
        )
        self.assertEqual(logs.records[0].args, payload)

    def test_video_completed_event_releases_only_its_video_chunks(self) -> None:
        consumer = VideoConsumer()
        completed_video_chunk = self._chunk_event(video_id="video-1")
        active_video_chunk = self._chunk_event(video_id="video-2")

        with self.assertLogs(
            "multimodal_stream.video.video_consumer",
            level="INFO",
        ):
            consumer.handle_event(completed_video_chunk)
            consumer.handle_event(active_video_chunk)
            handled = consumer.handle_event(
                {
                    "event_type": "video.completed",
                    "video_id": "video-1",
                }
            )

        self.assertTrue(handled)
        self.assertEqual(
            consumer._video_chunks,
            {
                "video-2": {
                    "chunk_count": 1,
                    "chunks": {0: active_video_chunk},
                }
            },
        )

    def test_unrecognized_event_is_not_handled(self) -> None:
        self.assertFalse(VideoConsumer().handle_event({"event_type": "unknown"}))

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
