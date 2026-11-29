import hashlib
import os
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

import boto3
from botocore.exceptions import ClientError
from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from multimodal_stream.consumer import MessageConsumer
from multimodal_stream.producer import BOOTSTRAP_SERVERS
from multimodal_stream.storage.object_storage import ObjectStorage
from multimodal_stream.storage.s3_object_storage import S3ObjectStorage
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

        cls.bucket = os.getenv("VIDEO_CHUNKS_TEST_BUCKET", "video-chunks")
        cls.topic = f"{TEST_TOPIC_PREFIX}.{uuid4().hex}"
        cls.storage: ObjectStorage = S3ObjectStorage(endpoint_url=endpoint_url)
        cls.s3_client = boto3.client(
            "s3",
            endpoint_url=endpoint_url,
            region_name=os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
        )
        cls._ensure_bucket()
        cls._ensure_topic()

    @classmethod
    def _ensure_bucket(cls) -> None:
        try:
            cls.s3_client.create_bucket(Bucket=cls.bucket)
        except ClientError as error:
            error_code = error.response.get("Error", {}).get("Code")
            if error_code not in {"BucketAlreadyOwnedByYou", "BucketAlreadyExists"}:
                raise
            cls.s3_client.head_bucket(Bucket=cls.bucket)

    @classmethod
    def _ensure_topic(cls) -> None:
        admin_client = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
        if cls.topic in admin_client.list_topics(timeout=10).topics:
            return

        topic_future = admin_client.create_topics(
            [NewTopic(cls.topic, num_partitions=1, replication_factor=1)]
        )[cls.topic]
        try:
            topic_future.result()
        except KafkaException as error:
            kafka_error = error.args[0]
            if (
                not isinstance(kafka_error, KafkaError)
                or kafka_error.code() != KafkaError.TOPIC_ALREADY_EXISTS
            ):
                raise

    @classmethod
    def tearDownClass(cls) -> None:
        admin_client = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
        topic_future = admin_client.delete_topics(
            [cls.topic],
            operation_timeout=10,
        )[cls.topic]
        topic_future.result()

    def setUp(self) -> None:
        self.video_producer = VideoProducer(
            storage=self.storage,
            bucket=self.bucket,
        )
        self.consumer = MessageConsumer(
            group_id=f"video-producer-consumer-test-{uuid4().hex}",
            topic=self.topic,
            auto_offset_reset="earliest",
        )
        self.consume_messages_called = False
        self.addCleanup(self._close_consumer_if_needed)

    def test_video_chunks_and_events_round_trip(self) -> None:
        original_data = bytes(range(256)) * 512 + b"tail"
        stored_keys: list[str] = []
        video_id: str | None = None
        expected_chunk_count = (len(original_data) + 65535) // 65536

        with tempfile.TemporaryDirectory() as temp_dir:
            video_path = Path(temp_dir) / "sample.mp4"
            video_path.write_bytes(original_data)

            try:
                try:
                    video_id = self.video_producer.send_video(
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
            finally:
                for object_key in set(stored_keys):
                    self.s3_client.delete_object(
                        Bucket=self.bucket,
                        Key=object_key,
                    )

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
