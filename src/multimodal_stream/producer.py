import logging

from confluent_kafka import KafkaError, Message, Producer

logger = logging.getLogger(__name__)

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "messages"
MESSAGE = "Hello from the Python producer!"
FLUSH_TIMEOUT_SECONDS = 10


class KafkaDeliveryError(RuntimeError):
    def __init__(self, error: KafkaError) -> None:
        self.kafka_error = error
        super().__init__(f"Kafka message delivery failed: {error}")

    @property
    def retriable(self) -> bool:
        return self.kafka_error.retriable()


class MessageProducer:
    def __init__(self) -> None:
        self._producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
        self._delivery_errors: list[KafkaError] = []

    def report_delivery(self, error: KafkaError | None, message: Message) -> None:
        if error is not None:
            self._delivery_errors.append(error)
            return

        logger.debug(
            "Producer: Message Delivered to Topic %s [%d]!",
            message.topic(),
            message.partition(),
        )

    def send_message(self, message_text: str, topic: str = TOPIC) -> None:
        logger.info("Producer: Sending Text message [%s]", message_text)
        self.send_payload(message_text.encode("utf-8"), topic)

    def send_payload(
        self,
        payload: bytes,
        topic: str = TOPIC,
        key: str | None = None,
    ) -> None:
        self._delivery_errors.clear()
        self._producer.produce(
            topic,
            key=key.encode("utf-8") if key is not None else None,
            value=payload,
            callback=self.report_delivery,
        )
        remaining_messages = self._producer.flush(timeout=FLUSH_TIMEOUT_SECONDS)

        if remaining_messages:
            raise TimeoutError(
                f"{remaining_messages} message(s) were not delivered within "
                f"{FLUSH_TIMEOUT_SECONDS} seconds."
            )
        if self._delivery_errors:
            raise KafkaDeliveryError(self._delivery_errors[0])


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    logger.setLevel(logging.DEBUG)
    producer = MessageProducer()
    producer.send_message(MESSAGE)


if __name__ == "__main__":
    main()