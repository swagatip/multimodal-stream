import unittest
from typing import Any
from unittest.mock import MagicMock, patch

from confluent_kafka import KafkaError

from multimodal_stream.producer import MessageProducer


class ProducerTests(unittest.TestCase):
    @patch("multimodal_stream.producer.Producer")
    def test_send_message_encodes_text_as_utf8(
        self, producer_type: MagicMock
    ) -> None:
        producer_type.return_value.flush.return_value = 0
        producer = MessageProducer()

        producer.send_message("café", topic="test-topic")

        producer_type.return_value.produce.assert_called_once()
        args, kwargs = producer_type.return_value.produce.call_args
        self.assertEqual(args, ("test-topic",))
        self.assertEqual(kwargs["value"], "café".encode("utf-8"))

    @patch("multimodal_stream.producer.Producer")
    def test_send_payload_accepts_binary_payload_and_key(
        self,
        producer_type: MagicMock,
    ) -> None:
        producer_type.return_value.flush.return_value = 0
        producer = MessageProducer()

        producer.send_payload(b'{"event_type":"video.chunk"}', "test-topic", "video-1")

        args, kwargs = producer_type.return_value.produce.call_args
        self.assertEqual(args, ("test-topic",))
        self.assertEqual(kwargs["value"], b'{"event_type":"video.chunk"}')
        self.assertEqual(kwargs["key"], b"video-1")

    @patch("multimodal_stream.producer.Producer")
    def test_flush_timeout_raises(self, producer_type: MagicMock) -> None:
        producer_type.return_value.flush.return_value = 1
        producer = MessageProducer()

        with self.assertRaisesRegex(TimeoutError, "not delivered within 10 seconds"):
            producer.send_message("test message")

    @patch("multimodal_stream.producer.Producer")
    def test_delivery_error_raises(self, producer_type: MagicMock) -> None:
        producer = producer_type.return_value

        def fail_delivery(*args: object, **kwargs: Any) -> None:
            callback = kwargs["callback"]
            callback(
                KafkaError(-1, "simulated delivery failure", retriable=False),
                None,
            )

        producer.produce.side_effect = fail_delivery
        producer.flush.return_value = 0
        message_producer = MessageProducer()

        with self.assertRaisesRegex(RuntimeError, "Kafka message delivery failed"):
            message_producer.send_message("test message")
