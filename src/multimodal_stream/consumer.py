import json
import logging

from confluent_kafka import Consumer, Message

logger = logging.getLogger(__name__)

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "messages"


class MessageConsumer:
    def __init__(
        self,
        group_id: str = "multimodal-stream-local",
        topic: str = TOPIC,
        auto_offset_reset: str = "earliest",
    ) -> None:
        self.topic = topic
        self._consumer = Consumer(
            {
                "bootstrap.servers": BOOTSTRAP_SERVERS,
                "group.id": group_id,
                "auto.offset.reset": auto_offset_reset,
            }
        )
        self._consumer.subscribe([self.topic])

    def consume_messages(self, max_messages: int | None = None) -> None:
        try:
            if max_messages is not None and (
                not isinstance(max_messages, int)
                or isinstance(max_messages, bool)
                or max_messages <= 0
            ):
                raise ValueError("max_messages must be a positive integer or None.")

            print(f"Listening for messages on {self.topic}. Press Ctrl+C to stop.")
            consumed_messages = 0
            while max_messages is None or consumed_messages < max_messages:
                message = self._poll_message()
                if message is None:
                    continue

                consumed_messages += 1
                value = self._decode_message(message)
                if value is None:
                    print("Received an empty message.")
                    continue

                self._parse_message(value)
        except KeyboardInterrupt:
            print("Stopping consumer.")
        finally:
            self.close()

    def has_assignment(self) -> bool:
        return bool(self._consumer.assignment())

    def _poll_message(self, timeout: float = 1.0) -> Message | None:
        message = self._consumer.poll(timeout=timeout)
        if message is not None and message.error() is not None:
            raise RuntimeError(f"Kafka consumer error: {message.error()}")
        return message

    @staticmethod
    def _decode_message(message: Message) -> str | None:
        value = message.value()
        if value is None:
            return None
        return value.decode("utf-8")

    def _parse_message(self, value: str) -> None:
        try:
            payload = json.loads(value)
        except json.JSONDecodeError:
            self._handle_text_message(value)
            return

        if isinstance(payload, dict):
            event_type = payload.get("event_type")
            if event_type == "video.chunk":
                self._handle_video_chunk(payload)
                return
            if event_type == "video.completed":
                self._handle_video_completed(payload)
                return

        self._handle_text_message(value)

    def _handle_video_chunk(self, payload: dict[str, object]) -> None:
        logger.info("Received video chunk metadata: %s", payload)

    def _handle_video_completed(self, payload: dict[str, object]) -> None:
        logger.info("Received video completed metadata: %s", payload)

    @staticmethod
    def _handle_text_message(message_text: str) -> None:
        print(f"Received: {message_text}")

    def close(self) -> None:
        self._consumer.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    consumer = MessageConsumer()
    consumer.consume_messages()


if __name__ == "__main__":
    main()