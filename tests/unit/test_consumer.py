import unittest
from unittest.mock import MagicMock, patch

from multimodal_stream.consumer import MessageConsumer


class ConsumerMessageParsingTests(unittest.TestCase):
    def test_video_chunk_event_is_dispatched(self) -> None:
        with patch("multimodal_stream.consumer.Consumer"):
            with patch(
                "multimodal_stream.consumer.VideoConsumer"
            ) as video_consumer_type:
                video_consumer_type.return_value.handle_event.return_value = True
                consumer = MessageConsumer()
                payload = {"event_type": "video.chunk"}
                consumer._parse_message('{"event_type":"video.chunk"}')

        video_consumer_type.return_value.handle_event.assert_called_once_with(payload)

    def test_video_completed_event_is_dispatched(self) -> None:
        with patch("multimodal_stream.consumer.Consumer"):
            with patch(
                "multimodal_stream.consumer.VideoConsumer"
            ) as video_consumer_type:
                video_consumer_type.return_value.handle_event.return_value = True
                consumer = MessageConsumer()
                payload = {"event_type": "video.completed"}
                consumer._parse_message('{"event_type":"video.completed"}')

        video_consumer_type.return_value.handle_event.assert_called_once_with(payload)

    def test_non_video_message_defaults_to_text(self) -> None:
        with patch("multimodal_stream.consumer.Consumer"):
            with patch(
                "multimodal_stream.consumer.VideoConsumer"
            ) as video_consumer_type:
                consumer = MessageConsumer()
                with patch.object(consumer, "_handle_text_message") as handle_text:
                    consumer._parse_message("plain text")

        video_consumer_type.return_value.handle_event.assert_not_called()
        handle_text.assert_called_once_with("plain text")

    def test_unrecognized_event_defaults_to_text(self) -> None:
        with patch("multimodal_stream.consumer.Consumer"):
            with patch(
                "multimodal_stream.consumer.VideoConsumer"
            ) as video_consumer_type:
                video_consumer_type.return_value.handle_event.return_value = False
                consumer = MessageConsumer()
                text_event = '{"event_type":"data.unknown","text":"hello"}'
                with patch.object(consumer, "_handle_text_message") as handle_text:
                    consumer._parse_message(text_event)

        video_consumer_type.return_value.handle_event.assert_called_once_with(
            {"event_type": "data.unknown", "text": "hello"}
        )
        handle_text.assert_called_once_with(text_event)

    @patch("multimodal_stream.consumer.Consumer")
    def test_consume_messages_stops_at_max_messages(
        self,
        consumer_type: MagicMock,
    ) -> None:
        message = MagicMock()
        message.error.return_value = None
        message.value.return_value = b"test message"
        consumer_type.return_value.poll.side_effect = [message, message]
        consumer = MessageConsumer()

        consumer.consume_messages(max_messages=2)

        self.assertEqual(consumer_type.return_value.poll.call_count, 2)
        consumer_type.return_value.close.assert_called_once_with()

    @patch("multimodal_stream.consumer.Consumer")
    def test_consume_messages_rejects_non_positive_max_messages(
        self,
        consumer_type: MagicMock,
    ) -> None:
        consumer = MessageConsumer()

        with self.assertRaisesRegex(ValueError, "positive integer"):
            consumer.consume_messages(max_messages=0)

        consumer_type.return_value.poll.assert_not_called()
        consumer_type.return_value.close.assert_called_once_with()

    @patch("multimodal_stream.consumer.Consumer")
    @patch("multimodal_stream.consumer.VideoConsumer")
    def test_close_closes_kafka_and_video_consumers_once(
        self,
        video_consumer_type: MagicMock,
        consumer_type: MagicMock,
    ) -> None:
        consumer = MessageConsumer()

        consumer.close()
        consumer.close()

        consumer_type.return_value.close.assert_called_once_with()
        video_consumer_type.return_value.close.assert_called_once_with()
