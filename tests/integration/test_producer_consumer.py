from contextlib import redirect_stdout
from io import StringIO
import time
import unittest
from uuid import uuid4

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from multimodal_stream.consumer import MessageConsumer
from multimodal_stream.producer import BOOTSTRAP_SERVERS, MessageProducer

TEST_TOPIC = "messages.integration"


class ProducerConsumerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        admin_client = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
        topics = admin_client.list_topics(timeout=10).topics
        if TEST_TOPIC in topics:
            return

        topic_future = admin_client.create_topics(
            [NewTopic(TEST_TOPIC, num_partitions=1, replication_factor=1)]
        )[TEST_TOPIC]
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
        self.producer = MessageProducer()
        self.consumer = MessageConsumer(
            group_id=f"producer-consumer-test-{uuid4().hex}",
            topic=TEST_TOPIC,
            auto_offset_reset="latest",
        )
        self.consume_messages_called = False
        self.addCleanup(self._close_consumer_if_needed)
        self._wait_for_assignment()

    def test_string_message_is_received_unchanged(self) -> None:
        self._assert_round_trip("integration test message")

    def test_empty_string_is_received_as_empty_string(self) -> None:
        self._assert_round_trip("")

    def test_unicode_text_is_received_unchanged(self) -> None:
        self._assert_round_trip("café — 你好")

    def test_idle_consumer_receives_no_message(self) -> None:
        self.assertIsNone(self.consumer._poll_message(timeout=0.2))

    def _assert_round_trip(self, expected: str) -> None:
        producer_output = StringIO()
        with redirect_stdout(producer_output):
            self.producer.send_message(expected, topic=TEST_TOPIC)

        consumer_output = StringIO()
        with redirect_stdout(consumer_output):
            self.consume_messages_called = True
            self.consumer.consume_messages(max_messages=1)

        self.assertIn(
            f"Sent message to Topic: {TEST_TOPIC}",
            producer_output.getvalue(),
        )
        self.assertIn(f"Received: {expected}\n", consumer_output.getvalue())

    def _close_consumer_if_needed(self) -> None:
        if not self.consume_messages_called:
            self.consumer.close()

    def _wait_for_assignment(self) -> None:
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            message = self.consumer._poll_message(timeout=0.1)
            if message is not None:
                self.fail("Received an unexpected message before publishing.")
            if self.consumer.has_assignment():
                message = self.consumer._poll_message(timeout=0.5)
                if message is not None:
                    self.fail("Received an unexpected message before publishing.")
                return

        self.fail("Consumer was not assigned a topic partition within 15 seconds.")
