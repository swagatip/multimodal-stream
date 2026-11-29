import unittest
from unittest.mock import MagicMock, patch

from multimodal_stream.consumer import MessageConsumer


class ConsumerMessageParsingTests(unittest.TestCase):
    @patch("multimodal_stream.consumer.Consumer")
    def test_video_chunk_event_is_dispatched(
        self,
        consumer_type: MagicMock,
    ) -> None:
        consumer = MessageConsumer()

        with patch.object(consumer, "_handle_video_chunk") as handle_chunk:
            with patch.object(consumer, "_handle_video_completed") as handle_completed:
                consumer._parse_message('{"event_type":"video.chunk"}')

        handle_chunk.assert_called_once_with({"event_type": "video.chunk"})
        handle_completed.assert_not_called()

    @patch("multimodal_stream.consumer.Consumer")
    def test_video_completed_event_is_dispatched(
        self,
        consumer_type: MagicMock,
    ) -> None:
        consumer = MessageConsumer()

        with patch.object(consumer, "_handle_video_completed") as handle_completed:
            consumer._parse_message('{"event_type":"video.completed"}')

        handle_completed.assert_called_once_with(
            {"event_type": "video.completed"}
        )

    @patch("multimodal_stream.consumer.Consumer")
    def test_non_video_message_defaults_to_text(
        self,
        consumer_type: MagicMock,
    ) -> None:
        consumer = MessageConsumer()

        with patch.object(consumer, "_handle_text_message") as handle_text:
            consumer._parse_message("plain text")

        handle_text.assert_called_once_with("plain text")

    @patch("multimodal_stream.consumer.Consumer")
    def test_unrecognized_event_defaults_to_text(
        self,
        consumer_type: MagicMock,
    ) -> None:
        consumer = MessageConsumer()
        text_event = '{"event_type":"data.unknown","text":"hello"}'

        with patch.object(consumer, "_handle_text_message") as handle_text:
            consumer._parse_message(text_event)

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
