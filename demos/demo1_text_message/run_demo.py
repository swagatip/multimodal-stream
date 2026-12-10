import io
import logging
from contextlib import redirect_stdout
from uuid import uuid4

from confluent_kafka.admin import AdminClient, NewTopic

from multimodal_stream.consumer import MessageConsumer
from multimodal_stream.producer import BOOTSTRAP_SERVERS, MessageProducer


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    logging.getLogger("multimodal_stream.producer").setLevel(logging.DEBUG)

    run_id = uuid4().hex[:8]
    topic = f"demo1.text.{run_id}"
    admin_client = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    consumer: MessageConsumer | None = None
    topic_created = False

    try:
        topic_future = admin_client.create_topics(
            [NewTopic(topic, num_partitions=1, replication_factor=1)]
        )[topic]
        topic_future.result()
        topic_created = True

        consumer = MessageConsumer(
            group_id=f"{topic}.consumer",
            topic=topic,
            auto_offset_reset="earliest",
        )

        message = f"Hello from demo 1 - {run_id}"
        MessageProducer().send_message(message, topic=topic)

        consumer_output = io.StringIO()
        with redirect_stdout(consumer_output):
            consumer.consume_messages(max_messages=1)

        received_output = consumer_output.getvalue()
        expected_output = f"Received: {message}"
        if expected_output not in received_output:
            raise AssertionError(
                f"Expected consumer output {expected_output!r}; "
                f"received {received_output!r}."
            )

        print(received_output, end="")
        print("Demo 1 passed: the consumer received the producer's message.")
    finally:
        try:
            if consumer is not None:
                consumer.close()
        finally:
            if topic_created:
                admin_client.delete_topics([topic])[topic].result()


if __name__ == "__main__":
    main()
