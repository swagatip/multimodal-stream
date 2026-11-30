import hashlib
import json
import os
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

import boto3
from botocore.exceptions import ClientError
from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from multimodal_stream.config import VIDEO_ASSEMBLED_BUCKET, VIDEO_CHUNKS_BUCKET
from multimodal_stream.consumer import MessageConsumer
from multimodal_stream.producer import BOOTSTRAP_SERVERS, MessageProducer
from multimodal_stream.storage.s3_object_storage import S3ObjectStorage
from multimodal_stream.video.message_types import (
    VideoChunkMessage,
    VideoCompletedMessage,
)
from multimodal_stream.video.video_producer import VideoProducer, VideoSendError

TEST_TOPIC_PREFIX = "messages.video.integration"


class VideoProducerConsumerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        endpoint_url = os.getenv("OBJECT_STORAGE_ENDPOINT_URL")
        if not endpoint_url:
            raise unittest.SkipTest(
                "Set OBJECT_STORAGE_ENDPOINT_URL to run video producer-consumer "
                "integration tests."
            )

        cls.bucket = VIDEO_CHUNKS_BUCKET
        cls.assembled_bucket = VIDEO_ASSEMBLED_BUCKET
        cls.storage = S3ObjectStorage(endpoint_url=endpoint_url)
        cls.s3_client = boto3.client(
            "s3",
            endpoint_url=endpoint_url,
            region_name=os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
        )
        cls._ensure_bucket(cls.bucket)
        cls._ensure_bucket(cls.assembled_bucket)

    @classmethod
    def tearDownClass(cls) -> None:
        try:
            cls.storage.close()
        finally:
            cls.s3_client.close()

    @classmethod
    def _ensure_bucket(cls, bucket: str) -> None:
        try:
            cls.s3_client.create_bucket(Bucket=bucket)
        except ClientError as error:
            error_code = error.response.get("Error", {}).get("Code")
            if error_code not in {"BucketAlreadyOwnedByYou", "BucketAlreadyExists"}:
                raise
            cls.s3_client.head_bucket(Bucket=bucket)

    @classmethod
    def _ensure_topic(cls, topic: str) -> None:
        admin_client = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
        if topic in admin_client.list_topics(timeout=10).topics:
            return

        topic_future = admin_client.create_topics(
            [NewTopic(topic, num_partitions=1, replication_factor=1)]
        )[topic]
        try:
            topic_future.result()
        except KafkaException as error:
            kafka_error = error.args[0]
            if (
                not isinstance(kafka_error, KafkaError)
                or kafka_error.code() != KafkaError.TOPIC_ALREADY_EXISTS
            ):
                raise

    def setUp(self) -> None:
        self._test_topics: set[str] = set()
        self.topic = self._create_test_topic()
        self.addCleanup(self._delete_topics)
        self._test_objects: set[tuple[str, str]] = set()
        self.addCleanup(self._cleanup_test_objects)
        self.message_producer: MessageProducer | None = None
        self.consumer = MessageConsumer(
            group_id=f"video-producer-consumer-test-{uuid4().hex}",
            topic=self.topic,
            auto_offset_reset="earliest",
        )
        self.consume_messages_called = False
        self.addCleanup(self._close_consumer_if_needed)

    def _create_test_topic(self) -> str:
        topic = f"{TEST_TOPIC_PREFIX}.{uuid4().hex}"
        self._ensure_topic(topic)
        self._test_topics.add(topic)
        return topic

    def _delete_topics(self) -> None:
        admin_client = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
        topic_futures = admin_client.delete_topics(
            sorted(self._test_topics),
            operation_timeout=10,
        )
        for topic_future in topic_futures.values():
            topic_future.result()

    def _cleanup_test_objects(self) -> None:
        for bucket, object_key in self._test_objects:
            self.s3_client.delete_object(Bucket=bucket, Key=object_key)

    def _track_test_object(self, bucket: str, object_key: str) -> None:
        self._test_objects.add((bucket, object_key))

    def _build_video_events(
        self,
        video_id: str,
        chunk_data: list[bytes],
        file_name: str = "sample.mp4",
    ) -> tuple[list[dict[str, object]], dict[str, object]]:
        video_data = b"".join(chunk_data)
        chunk_count = len(chunk_data)
        chunk_events: list[dict[str, object]] = []
        offset_bytes = 0

        for chunk_index, data in enumerate(chunk_data):
            object_key = f"videos/{video_id}/chunks/{chunk_index:06d}"
            self.storage.put_object(self.bucket, object_key, data)
            self._track_test_object(self.bucket, object_key)
            chunk_events.append(
                {
                    "schema_version": 1,
                    "event_type": "video.chunk",
                    "event_id": uuid4().hex,
                    "video_id": video_id,
                    "created_at": "2026-01-01T00:00:00+00:00",
                    "chunk_index": chunk_index,
                    "chunk_count": chunk_count,
                    "bucket": self.bucket,
                    "object_key": object_key,
                    "offset_bytes": offset_bytes,
                    "size_bytes": len(data),
                    "sha256": hashlib.sha256(data).hexdigest(),
                }
            )
            offset_bytes += len(data)

        completed_event: dict[str, object] = {
            "schema_version": 1,
            "event_type": "video.completed",
            "event_id": uuid4().hex,
            "video_id": video_id,
            "created_at": "2026-01-01T00:00:00+00:00",
            "file_name": file_name,
            "content_type": "video/mp4",
            "total_size_bytes": len(video_data),
            "sha256": hashlib.sha256(video_data).hexdigest(),
            "chunk_count": chunk_count,
        }
        self._track_test_object(
            self.assembled_bucket,
            f"videos/{video_id}/{file_name}",
        )
        return chunk_events, completed_event

    def _publish_event(
        self,
        event: dict[str, object],
        topic: str | None = None,
    ) -> None:
        message_producer = self.message_producer
        if message_producer is None:
            message_producer = MessageProducer()
            self.message_producer = message_producer

        video_id = event.get("video_id")
        key = video_id if isinstance(video_id, str) else None
        message_producer.send_payload(
            json.dumps(event).encode("utf-8"),
            topic or self.topic,
            key=key,
        )

    def _consume_messages(self, message_count: int) -> None:
        self.consume_messages_called = True
        self.consumer.consume_messages(max_messages=message_count)

    def _assert_assembled_video(
        self,
        video_id: str,
        expected_data: bytes,
        file_name: str = "sample.mp4",
    ) -> None:
        object_key = f"videos/{video_id}/{file_name}"
        self.assertEqual(
            self.storage.get_object(self.assembled_bucket, object_key),
            expected_data,
        )
        assembled_object = self.s3_client.head_object(
            Bucket=self.assembled_bucket,
            Key=object_key,
        )
        self.assertEqual(assembled_object["ContentType"], "video/mp4")

    def _assert_no_assembled_video(
        self,
        video_id: str,
        file_name: str = "sample.mp4",
    ) -> None:
        with self.assertRaises(ClientError) as error_context:
            self.s3_client.head_object(
                Bucket=self.assembled_bucket,
                Key=f"videos/{video_id}/{file_name}",
            )
        self.assertEqual(
            error_context.exception.response["ResponseMetadata"]["HTTPStatusCode"],
            404,
        )

    def test_video_chunks_events_and_assembled_video_round_trip(self) -> None:
        original_data = bytes(range(256)) * 512 + b"tail"
        stored_keys: list[str] = []
        video_id: str | None = None
        expected_chunk_count = (len(original_data) + 65535) // 65536

        with tempfile.TemporaryDirectory() as temp_dir:
            video_path = Path(temp_dir) / "sample.mp4"
            video_path.write_bytes(original_data)

            try:
                try:
                    video_id = VideoProducer(storage=self.storage).send_video(
                        video_path,
                        topic=self.topic,
                    )
                except VideoSendError as error:
                    video_id = error.video_id
                    stored_keys = self._get_chunk_object_keys(
                        video_id,
                        expected_chunk_count,
                    )
                    raise

                stored_keys = self._get_chunk_object_keys(
                    video_id,
                    expected_chunk_count,
                )
                with self.assertLogs(
                    "multimodal_stream.video.video_consumer",
                    level="INFO",
                ) as consumer_logs:
                    self.consume_messages_called = True
                    self.consumer.consume_messages(
                        max_messages=expected_chunk_count + 1,
                    )

                chunk_events = [
                    record.args
                    for record in consumer_logs.records
                    if record.msg == "Received video chunk metadata: %s"
                ]
                completed_events = [
                    record.args
                    for record in consumer_logs.records
                    if record.msg == "Received video completed metadata: %s"
                ]
                self.assertEqual(len(chunk_events), expected_chunk_count)
                self.assertEqual(len(completed_events), 1)
                events = chunk_events + completed_events

                self.assertEqual(
                    [event["event_type"] for event in events],
                    ["video.chunk"] * expected_chunk_count + ["video.completed"],
                )
                self.assertTrue(
                    all(event["video_id"] == video_id for event in events)
                )

                completed_event = completed_events[0]
                self._assert_chunks_match_storage(
                    chunk_events,
                    video_id,
                    expected_chunk_count,
                    original_data,
                )
                self.assertEqual(completed_event["file_name"], "sample.mp4")
                self.assertEqual(
                    completed_event["total_size_bytes"],
                    len(original_data),
                )
                self.assertEqual(
                    completed_event["sha256"],
                    hashlib.sha256(original_data).hexdigest(),
                )
                self.assertEqual(
                    completed_event["chunk_count"],
                    expected_chunk_count,
                )
                self.assertEqual(completed_event["content_type"], "video/mp4")

                assembled_key = f"videos/{video_id}/sample.mp4"
                self.assertEqual(
                    self.storage.get_object(
                        self.assembled_bucket,
                        assembled_key,
                    ),
                    original_data,
                )
                assembled_object = self.s3_client.head_object(
                    Bucket=self.assembled_bucket,
                    Key=assembled_key,
                )
                self.assertEqual(assembled_object["ContentType"], "video/mp4")
            finally:
                for object_key in set(stored_keys):
                    self.s3_client.delete_object(
                        Bucket=self.bucket,
                        Key=object_key,
                    )
                if video_id is not None:
                    self.s3_client.delete_object(
                        Bucket=self.assembled_bucket,
                        Key=f"videos/{video_id}/sample.mp4",
                    )

    def test_two_videos_with_interleaved_chunks(self) -> None:
        first_video_id = uuid4().hex
        second_video_id = uuid4().hex
        first_data = [b"first-video-start", b"first-video-end"]
        second_data = [b"second-video-start", b"second-video-end"]
        first_chunks, first_completed = self._build_video_events(
            first_video_id,
            first_data,
        )
        second_chunks, second_completed = self._build_video_events(
            second_video_id,
            second_data,
        )

        for event in (
            first_chunks[0],
            second_chunks[0],
            first_chunks[1],
            second_chunks[1],
            first_completed,
            second_completed,
        ):
            self._publish_event(event)

        self._consume_messages(6)

        self._assert_assembled_video(first_video_id, b"".join(first_data))
        self._assert_assembled_video(second_video_id, b"".join(second_data))
        # TODO: Verify recovery after video metadata persistence is implemented.

    def test_video_chunk_with_invalid_metadata(self) -> None:
        video_ids: list[str] = []
        message_count = 0

        for field in sorted(VideoChunkMessage.__required_keys__):
            with self.subTest(missing_field=field):
                video_id = uuid4().hex
                chunk_events, completed_event = self._build_video_events(
                    video_id,
                    [b"video"],
                )
                invalid_chunk = chunk_events[0].copy()
                del invalid_chunk[field]
                self._publish_event(invalid_chunk)
                self._publish_event(completed_event)
                video_ids.append(video_id)
                message_count += 2

        invalid_values = (
            ("schema_version", 2),
            ("schema_version", True),
            ("event_type", "video.other"),
            ("event_type", "video.completed"),
            ("event_id", ""),
            ("event_id", 1),
            ("video_id", ""),
            ("video_id", 1),
            ("created_at", ""),
            ("created_at", 1),
            ("chunk_index", True),
            ("chunk_index", -1),
            ("chunk_index", "0"),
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
            ("offset_bytes", True),
            ("size_bytes", 0),
            ("size_bytes", -1),
            ("size_bytes", "5"),
            ("size_bytes", True),
            ("sha256", "not-a-digest"),
            ("sha256", 1),
        )
        for field, invalid_value in invalid_values:
            with self.subTest(field=field, value=invalid_value):
                video_id = uuid4().hex
                chunk_events, completed_event = self._build_video_events(
                    video_id,
                    [b"video"],
                )
                invalid_chunk = chunk_events[0].copy()
                invalid_chunk[field] = invalid_value
                self._publish_event(invalid_chunk)
                self._publish_event(completed_event)
                video_ids.append(video_id)
                message_count += 2

        video_id = uuid4().hex
        chunk_events, completed_event = self._build_video_events(
            video_id,
            [b"first", b"second"],
        )
        inconsistent_chunk = chunk_events[1].copy()
        inconsistent_chunk["chunk_count"] = 3
        self._publish_event(chunk_events[0])
        self._publish_event(inconsistent_chunk)
        self._publish_event(completed_event)
        video_ids.append(video_id)
        message_count += 3

        self._consume_messages(message_count)

        for video_id in video_ids:
            with self.subTest(video_id=video_id):
                self._assert_no_assembled_video(video_id)

    def test_video_completed_event_with_invalid_metadata(self) -> None:
        video_ids: list[str] = []
        message_count = 0

        for field in sorted(VideoCompletedMessage.__required_keys__):
            with self.subTest(missing_field=field):
                video_id = uuid4().hex
                chunk_events, completed_event = self._build_video_events(
                    video_id,
                    [b"video"],
                )
                invalid_completed = completed_event.copy()
                del invalid_completed[field]
                self._publish_event(chunk_events[0])
                self._publish_event(invalid_completed)
                video_ids.append(video_id)
                message_count += 2

        invalid_values = (
            ("schema_version", 2),
            ("schema_version", True),
            ("event_type", "video.other"),
            ("event_type", "video.chunk"),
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
            ("chunk_count", -1),
            ("chunk_count", True),
            ("sha256", "not-a-digest"),
            ("sha256", 1),
        )
        for field, invalid_value in invalid_values:
            with self.subTest(field=field, value=invalid_value):
                video_id = uuid4().hex
                chunk_events, completed_event = self._build_video_events(
                    video_id,
                    [b"video"],
                )
                invalid_completed = completed_event.copy()
                invalid_completed[field] = invalid_value
                self._publish_event(chunk_events[0])
                self._publish_event(invalid_completed)
                video_ids.append(video_id)
                message_count += 2

        video_id = uuid4().hex
        chunk_events, completed_event = self._build_video_events(
            video_id,
            [b"video"],
        )
        invalid_completed = completed_event.copy()
        invalid_completed["chunk_count"] = 0
        invalid_completed["total_size_bytes"] = 1
        self._publish_event(chunk_events[0])
        self._publish_event(invalid_completed)
        video_ids.append(video_id)
        message_count += 2

        video_id = uuid4().hex
        chunk_events, completed_event = self._build_video_events(
            video_id,
            [b"video"],
        )
        unexpected_chunks_completed = completed_event.copy()
        unexpected_chunks_completed["chunk_count"] = 0
        unexpected_chunks_completed["total_size_bytes"] = 0
        self._publish_event(chunk_events[0])
        self._publish_event(unexpected_chunks_completed)
        video_ids.append(video_id)
        message_count += 2

        video_id = uuid4().hex
        _, missing_chunks_completed = self._build_video_events(video_id, [b"video"])
        self._publish_event(missing_chunks_completed)
        video_ids.append(video_id)
        message_count += 1

        video_id = uuid4().hex
        chunk_events, completed_event = self._build_video_events(
            video_id,
            [b"video"],
        )
        inconsistent_count_completed = completed_event.copy()
        inconsistent_count_completed["chunk_count"] = 2
        self._publish_event(chunk_events[0])
        self._publish_event(inconsistent_count_completed)
        video_ids.append(video_id)
        message_count += 2

        video_id = uuid4().hex
        chunk_events, completed_event = self._build_video_events(
            video_id,
            [b"first", b"second"],
        )
        self._publish_event(chunk_events[0])
        self._publish_event(completed_event)
        video_ids.append(video_id)
        message_count += 2

        video_id = uuid4().hex
        chunk_events, completed_event = self._build_video_events(
            video_id,
            [b"first", b"second"],
        )
        invalid_offset_chunk = chunk_events[1].copy()
        invalid_offset_chunk["offset_bytes"] = 1
        self._publish_event(chunk_events[0])
        self._publish_event(invalid_offset_chunk)
        self._publish_event(completed_event)
        video_ids.append(video_id)
        message_count += 3

        video_id = uuid4().hex
        chunk_events, completed_event = self._build_video_events(
            video_id,
            [b"video"],
        )
        inconsistent_size_completed = completed_event.copy()
        inconsistent_size_completed["total_size_bytes"] = len(b"video") + 1
        self._publish_event(chunk_events[0])
        self._publish_event(inconsistent_size_completed)
        video_ids.append(video_id)
        message_count += 2

        self._consume_messages(message_count)

        for video_id in video_ids:
            with self.subTest(video_id=video_id):
                self._assert_no_assembled_video(video_id)

    def test_video_completed_event_with_mismatched_sha256(self) -> None:
        video_id = uuid4().hex
        chunk_events, completed_event = self._build_video_events(
            video_id,
            [b"video"],
        )
        completed_event["sha256"] = hashlib.sha256(b"different").hexdigest()
        self._publish_event(chunk_events[0])
        self._publish_event(completed_event)

        with self.assertRaisesRegex(ValueError, "SHA-256"):
            self._consume_messages(2)

        self._assert_no_assembled_video(video_id)

    def test_video_chunks_without_completion_event(self) -> None:
        video_id = uuid4().hex
        chunk_events, _ = self._build_video_events(
            video_id,
            [b"first", b"second"],
        )
        for event in chunk_events:
            self._publish_event(event)

        self._consume_messages(len(chunk_events))

        self._assert_no_assembled_video(video_id)

    def test_video_completed_event_before_final_chunk(self) -> None:
        video_id = uuid4().hex
        chunk_events, completed_event = self._build_video_events(
            video_id,
            [b"first", b"second"],
        )
        self._publish_event(chunk_events[0])
        self._publish_event(completed_event)
        self._publish_event(chunk_events[1])

        self._consume_messages(3)

        self._assert_no_assembled_video(video_id)

    def test_video_with_duplicate_chunk_event(self) -> None:
        video_id = uuid4().hex
        chunk_events, completed_event = self._build_video_events(
            video_id,
            [b"first", b"second"],
        )
        conflicting_chunk = chunk_events[0].copy()
        conflicting_chunk["event_id"] = uuid4().hex
        conflicting_chunk["object_key"] = f"videos/{video_id}/conflicting-chunk"
        conflicting_chunk["sha256"] = hashlib.sha256(b"conflict").hexdigest()
        conflicting_chunk["size_bytes"] = len(b"conflict")

        for event in (
            chunk_events[0],
            chunk_events[0],
            conflicting_chunk,
            chunk_events[1],
            completed_event,
        ):
            self._publish_event(event)

        self._consume_messages(5)

        self._assert_assembled_video(video_id, b"firstsecond")

    def test_video_with_duplicate_completion_event(self) -> None:
        video_id = uuid4().hex
        chunk_events, completed_event = self._build_video_events(
            video_id,
            [b"video"],
        )
        self._publish_event(chunk_events[0])
        self._publish_event(completed_event)
        self._publish_event(completed_event)

        self._consume_messages(3)

        self._assert_assembled_video(video_id, b"video")

    def test_video_with_missing_or_corrupt_chunk_object(self) -> None:
        for scenario in ("missing", "corrupt"):
            with self.subTest(scenario=scenario):
                topic = self._create_test_topic()
                video_id = uuid4().hex
                chunk_events, completed_event = self._build_video_events(
                    video_id,
                    [b"video"],
                )
                object_key = str(chunk_events[0]["object_key"])
                if scenario == "missing":
                    self.s3_client.delete_object(
                        Bucket=self.bucket,
                        Key=object_key,
                    )
                else:
                    self.storage.put_object(
                        self.bucket,
                        object_key,
                        b"other",
                    )

                self._publish_event(chunk_events[0], topic)
                self._publish_event(completed_event, topic)
                consumer = MessageConsumer(
                    group_id=f"video-producer-consumer-test-{uuid4().hex}",
                    topic=topic,
                    auto_offset_reset="earliest",
                )
                if scenario == "missing":
                    with self.assertRaises(ClientError):
                        consumer.consume_messages(max_messages=2)
                else:
                    with self.assertRaisesRegex(ValueError, "Checksum mismatch"):
                        consumer.consume_messages(max_messages=2)

                self._assert_no_assembled_video(video_id)

    def _close_consumer_if_needed(self) -> None:
        if not self.consume_messages_called:
            self.consumer.close()

    def _assert_chunks_match_storage(
        self,
        chunk_events: list[dict[str, object]],
        video_id: str,
        expected_chunk_count: int,
        original_data: bytes,
    ) -> None:
        reconstructed = bytearray()

        for index, event in enumerate(chunk_events):
            with self.subTest(chunk_index=index):
                self.assertEqual(event["chunk_index"], index)
                self.assertEqual(event["chunk_count"], expected_chunk_count)
                self.assertEqual(event["bucket"], self.bucket)
                expected_key = f"videos/{video_id}/chunks/{index:06d}"
                self.assertEqual(event["object_key"], expected_key)
                self.assertEqual(event["offset_bytes"], len(reconstructed))

                chunk_data = self.storage.get_object(self.bucket, expected_key)
                self.assertEqual(event["size_bytes"], len(chunk_data))
                self.assertEqual(
                    event["sha256"],
                    hashlib.sha256(chunk_data).hexdigest(),
                )
                reconstructed.extend(chunk_data)

        self.assertEqual(bytes(reconstructed), original_data)

    @staticmethod
    def _get_chunk_object_keys(video_id: str, chunk_count: int) -> list[str]:
        return [
            f"videos/{video_id}/chunks/{index:06d}"
            for index in range(chunk_count)
        ]
