import hashlib
import json
import unittest
from pathlib import Path
from unittest.mock import MagicMock, call, patch

from botocore.exceptions import ClientError
from confluent_kafka import KafkaError

from multimodal_stream.producer import KafkaDeliveryError
from multimodal_stream.video.video_data_types import VideoChunk
from multimodal_stream.video.video_producer import VideoProducer, VideoSendError


class VideoProducerTests(unittest.TestCase):
    def test_send_video_uploads_chunks_and_publishes_events_in_order(self) -> None:
        chunks = [
            VideoChunk(
                chunk_index=0,
                chunk_count=2,
                offset_bytes=0,
                data=b"first",
                sha256=hashlib.sha256(b"first").hexdigest(),
            ),
            VideoChunk(
                chunk_index=1,
                chunk_count=2,
                offset_bytes=5,
                data=b"second",
                sha256=hashlib.sha256(b"second").hexdigest(),
            ),
        ]
        message_producer = MagicMock()
        storage = MagicMock()
        chunker = MagicMock()
        chunker.create_chunks.return_value = iter(chunks)
        sequence = MagicMock()
        sequence.attach_mock(storage.put_object, "put_object")
        sequence.attach_mock(message_producer.send_payload, "send_payload")
        video_producer = VideoProducer(
            message_producer=message_producer,
            storage=storage,
            chunker=chunker,
            bucket="video-chunks-test",
        )

        video_id = video_producer.send_video(
            Path("sample.mp4"),
            topic="test-topic",
        )

        self.assertEqual(
            [mock_call[0] for mock_call in sequence.mock_calls],
            [
                "put_object",
                "send_payload",
                "put_object",
                "send_payload",
                "send_payload",
            ],
        )
        self.assertEqual(
            storage.put_object.call_args_list[0],
            call("video-chunks-test", f"videos/{video_id}/chunks/000000", b"first"),
        )
        self.assertEqual(
            storage.put_object.call_args_list[1],
            call("video-chunks-test", f"videos/{video_id}/chunks/000001", b"second"),
        )

        send_calls = message_producer.send_payload.call_args_list
        events = [
            json.loads(send_call.args[0].decode("utf-8"))
            for send_call in send_calls
        ]
        self.assertEqual(
            [event["event_type"] for event in events],
            ["video.chunk", "video.chunk", "video.completed"],
        )
        self.assertTrue(
            all(send_call.kwargs["key"] == video_id for send_call in send_calls)
        )
        self.assertTrue(
            all(send_call.args[1] == "test-topic" for send_call in send_calls)
        )
        self.assertEqual(events[2]["file_name"], "sample.mp4")
        self.assertEqual(events[2]["content_type"], "video/mp4")
        self.assertEqual(events[2]["total_size_bytes"], len(b"firstsecond"))
        self.assertEqual(
            events[2]["sha256"],
            hashlib.sha256(b"firstsecond").hexdigest(),
        )
        self.assertEqual(events[2]["chunk_count"], 2)

    def test_send_video_does_not_publish_when_chunk_upload_fails(self) -> None:
        chunk = VideoChunk(
            chunk_index=0,
            chunk_count=1,
            offset_bytes=0,
            data=b"video",
            sha256=hashlib.sha256(b"video").hexdigest(),
        )
        message_producer = MagicMock()
        storage = MagicMock()
        storage.put_object.side_effect = OSError("storage unavailable")
        chunker = MagicMock()
        chunker.create_chunks.return_value = iter([chunk])
        video_producer = VideoProducer(
            message_producer=message_producer,
            storage=storage,
            chunker=chunker,
            bucket="video-chunks-test",
        )

        with self.assertRaises(VideoSendError) as error_context:
            video_producer.send_video(Path("sample.mp4"))

        self.assertEqual(
            error_context.exception.operation,
            VideoProducer.UPLOAD_CHUNK_OPERATION,
        )
        self.assertEqual(error_context.exception.chunk_index, 0)
        self.assertIsInstance(error_context.exception.__cause__, OSError)
        message_producer.send_payload.assert_not_called()

    def test_transient_storage_error_retries_same_chunk_upload(self) -> None:
        chunk = VideoChunk(
            chunk_index=0,
            chunk_count=1,
            offset_bytes=0,
            data=b"video",
            sha256=hashlib.sha256(b"video").hexdigest(),
        )
        storage = MagicMock()
        storage.put_object.side_effect = [
            ClientError(
                {
                    "Error": {"Code": "SlowDown", "Message": "retry"},
                    "ResponseMetadata": {"HTTPStatusCode": 503},
                },
                "PutObject",
            ),
            ClientError(
                {
                    "Error": {"Code": "SlowDown", "Message": "retry"},
                    "ResponseMetadata": {"HTTPStatusCode": 503},
                },
                "PutObject",
            ),
            None,
        ]
        chunker = MagicMock()
        chunker.create_chunks.return_value = iter([chunk])
        message_producer = MagicMock()
        video_producer = VideoProducer(
            message_producer=message_producer,
            storage=storage,
            chunker=chunker,
            bucket="video-chunks-test",
        )

        with (
            patch("multimodal_stream.video.video_producer.time.sleep") as sleep,
            patch(
                "multimodal_stream.video.video_producer.random.uniform",
                side_effect=[0.1, 0.2],
            ) as jitter,
        ):
            video_producer.send_video(Path("sample.mp4"))

        self.assertEqual(storage.put_object.call_count, 3)
        self.assertEqual(
            storage.put_object.call_args_list[0],
            storage.put_object.call_args_list[1],
        )
        self.assertEqual(
            storage.put_object.call_args_list[1],
            storage.put_object.call_args_list[2],
        )
        self.assertEqual(jitter.call_args_list, [call(0, 0.25), call(0, 0.5)])
        self.assertEqual(sleep.call_args_list, [call(0.1), call(0.2)])
        self.assertEqual(message_producer.send_payload.call_count, 2)

    def test_transient_kafka_error_retries_identical_event(self) -> None:
        chunk = VideoChunk(
            chunk_index=0,
            chunk_count=1,
            offset_bytes=0,
            data=b"video",
            sha256=hashlib.sha256(b"video").hexdigest(),
        )
        chunker = MagicMock()
        chunker.create_chunks.return_value = iter([chunk])
        message_producer = MagicMock()
        transient_error = KafkaDeliveryError(
            KafkaError(-1, "temporary broker failure", retriable=True)
        )
        message_producer.send_payload.side_effect = [
            transient_error,
            None,
            transient_error,
            None,
        ]
        video_producer = VideoProducer(
            message_producer=message_producer,
            storage=MagicMock(),
            chunker=chunker,
            bucket="video-chunks-test",
        )

        with patch("multimodal_stream.video.video_producer.time.sleep"):
            video_producer.send_video(Path("sample.mp4"))

        send_calls = message_producer.send_payload.call_args_list
        self.assertEqual(len(send_calls), 4)
        self.assertEqual(send_calls[0].args[0], send_calls[1].args[0])
        self.assertEqual(send_calls[0].kwargs["key"], send_calls[1].kwargs["key"])
        self.assertEqual(send_calls[2].args[0], send_calls[3].args[0])
        self.assertEqual(send_calls[2].kwargs["key"], send_calls[3].kwargs["key"])
        first_event = json.loads(send_calls[0].args[0])
        retried_event = json.loads(send_calls[1].args[0])
        first_completed_event = json.loads(send_calls[2].args[0])
        retried_completed_event = json.loads(send_calls[3].args[0])
        self.assertEqual(first_event["event_id"], retried_event["event_id"])
        self.assertEqual(first_event["event_type"], "video.chunk")
        self.assertEqual(
            first_completed_event["event_id"],
            retried_completed_event["event_id"],
        )
        self.assertEqual(first_completed_event["event_type"], "video.completed")

    def test_kafka_retry_exhaustion_aborts_video_and_retains_chunk(self) -> None:
        chunk = VideoChunk(
            chunk_index=0,
            chunk_count=2,
            offset_bytes=0,
            data=b"first",
            sha256=hashlib.sha256(b"first").hexdigest(),
        )
        chunker = MagicMock()
        chunker.create_chunks.return_value = iter(
            [
                chunk,
                VideoChunk(
                    chunk_index=1,
                    chunk_count=2,
                    offset_bytes=5,
                    data=b"second",
                    sha256=hashlib.sha256(b"second").hexdigest(),
                ),
            ]
        )
        storage = MagicMock()
        message_producer = MagicMock()
        message_producer.send_payload.side_effect = KafkaDeliveryError(
            KafkaError(-1, "broker unavailable", retriable=True)
        )
        video_producer = VideoProducer(
            message_producer=message_producer,
            storage=storage,
            chunker=chunker,
            bucket="video-chunks-test",
        )

        with patch("multimodal_stream.video.video_producer.time.sleep"):
            with self.assertRaises(VideoSendError) as error_context:
                video_producer.send_video(Path("sample.mp4"))

        self.assertEqual(
            error_context.exception.operation,
            "publish video.chunk event",
        )
        self.assertEqual(error_context.exception.chunk_index, 0)
        self.assertEqual(error_context.exception.attempts, 3)
        self.assertEqual(storage.put_object.call_count, 1)
        send_calls = message_producer.send_payload.call_args_list
        self.assertEqual(len(send_calls), 3)
        self.assertEqual(len({send_call.args[0] for send_call in send_calls}), 1)
