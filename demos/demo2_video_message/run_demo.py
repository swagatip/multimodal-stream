import hashlib
import json
import logging
import os
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path
from uuid import uuid4

import boto3
from botocore.client import BaseClient
from botocore.config import Config
from botocore.exceptions import ClientError
from confluent_kafka import Consumer
from confluent_kafka.admin import AdminClient, NewTopic

from multimodal_stream.config import VIDEO_ASSEMBLED_BUCKET, VIDEO_CHUNKS_BUCKET
from multimodal_stream.producer import BOOTSTRAP_SERVERS
from multimodal_stream.storage.s3_object_storage import S3ObjectStorage
from multimodal_stream.video.video_consumer import VideoConsumer
from multimodal_stream.video.video_chunker import VideoChunker
from multimodal_stream.video.video_producer import VideoProducer

ASSIGNMENT_TIMEOUT_SECONDS = 30
CONSUME_TIMEOUT_SECONDS = 300
logger = logging.getLogger(__name__)


def _ensure_bucket(s3_client: BaseClient, bucket: str) -> None:
    try:
        s3_client.create_bucket(Bucket=bucket)
    except ClientError as error:
        error_code = error.response.get("Error", {}).get("Code")
        if error_code not in {"BucketAlreadyOwnedByYou", "BucketAlreadyExists"}:
            raise
        s3_client.head_bucket(Bucket=bucket)


def _wait_for_assignment(consumer: Consumer) -> None:
    deadline = time.monotonic() + ASSIGNMENT_TIMEOUT_SECONDS
    while not consumer.assignment():
        if time.monotonic() >= deadline:
            raise TimeoutError("Kafka consumer was not assigned a partition in time.")

        message = consumer.poll(timeout=1.0)
        if message is not None and message.error() is not None:
            raise RuntimeError(f"Kafka consumer error: {message.error()}")


def _consume_video(
    consumer: Consumer,
    video_consumer: VideoConsumer,
    expected_video_id: str,
    total_events: int,
) -> None:
    deadline = time.monotonic() + CONSUME_TIMEOUT_SECONDS
    consumed_events = 0
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Timed out waiting for the completed video event.")

        message = consumer.poll(timeout=min(1.0, remaining))
        if message is None:
            continue
        if message.error() is not None:
            raise RuntimeError(f"Kafka consumer error: {message.error()}")

        value = message.value()
        if value is None:
            raise RuntimeError("Received an empty Kafka message.")

        payload = json.loads(value.decode("utf-8"))
        if not isinstance(payload, dict):
            raise RuntimeError("Received an unrecognized video event.")

        is_completed_event = payload.get("event_type") == "video.completed"
        if is_completed_event:
            if payload.get("video_id") != expected_video_id:
                raise RuntimeError("Received a completion event for an unexpected video.")
            logger.info(
                f"Consumer: received completion event after "
                f"{consumed_events + 1}/{total_events} events; assembling video."
            )

        if not video_consumer.handle_event(payload):
            raise RuntimeError("Received an unrecognized video event.")

        consumed_events += 1
        if is_completed_event:
            logger.info("Consumer: assembly and object-storage upload complete.")
            return
        if consumed_events % 32 == 0:
            logger.info("Consumer: processed %d/%d events.", consumed_events, total_events)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source_file:
        while data := source_file.read(1024 * 1024):
            digest.update(data)
    return digest.hexdigest()


def _write_verified_output(
    storage: S3ObjectStorage,
    video_id: str,
    source_path: Path,
    output_path: Path,
) -> None:
    object_key = f"videos/{video_id}/{source_path.name}"
    assembled_video = storage.get_object(VIDEO_ASSEMBLED_BUCKET, object_key)

    with tempfile.NamedTemporaryFile(
        dir=source_path.parent,
        prefix=f".{output_path.name}.",
        suffix=".tmp",
        delete=False,
    ) as temporary_file:
        temporary_path = Path(temporary_file.name)
        temporary_file.write(assembled_video)

    try:
        if _sha256_file(temporary_path) != _sha256_file(source_path):
            raise ValueError("The received video does not match the source file.")
        temporary_path.replace(output_path)
    finally:
        if temporary_path.exists():
            temporary_path.unlink()


def _delete_video_objects(s3_client: BaseClient, video_id: str) -> None:
    prefix = f"videos/{video_id}/"
    for bucket in (VIDEO_CHUNKS_BUCKET, VIDEO_ASSEMBLED_BUCKET):
        paginator = s3_client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            objects = [{"Key": item["Key"]} for item in page.get("Contents", [])]
            if not objects:
                continue

            response = s3_client.delete_objects(
                Bucket=bucket,
                Delete={"Objects": objects, "Quiet": True},
            )
            errors = response.get("Errors", [])
            if errors:
                raise RuntimeError(
                    f"Could not clean up video objects from bucket {bucket}: {errors}"
                )


def main() -> None:
    logging.basicConfig(
        level=logging.WARNING,
        format="%(levelname)s:%(name)s:%(message)s",
    )
    logger.setLevel(logging.INFO)
    logging.getLogger("multimodal_stream.video.video_producer").setLevel(
        logging.DEBUG
    )

    source_path = Path(__file__).resolve().with_name("autumn_leaves.mp4")
    if not source_path.is_file():
        raise FileNotFoundError(f"Demo video not found: {source_path}")

    source_size = source_path.stat().st_size
    chunk_count = (
        source_size + VideoChunker.DEFAULT_CHUNK_SIZE_BYTES - 1
    ) // VideoChunker.DEFAULT_CHUNK_SIZE_BYTES
    total_events = chunk_count + 1
    output_path = source_path.with_name(
        f"{source_path.stem}_received{source_path.suffix}"
    )
    run_id = uuid4().hex[:8]
    topic = f"demo2.video.{run_id}"
    logger.info("Demo 2: preparing %s (%s bytes).", source_path.name, f"{source_size:,}")
    logger.info("Creating temporary Kafka topic %s...", topic)
    admin_client = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    topic_future = admin_client.create_topics(
        [NewTopic(topic, num_partitions=1, replication_factor=1)]
    )[topic]
    topic_future.result()
    logger.info("Kafka topic ready.")

    with ExitStack() as cleanup:
        cleanup.callback(
            lambda: admin_client.delete_topics([topic])[topic].result()
        )

        endpoint_url = os.getenv("OBJECT_STORAGE_ENDPOINT_URL")
        s3_options: dict[str, object] = {
            "region_name": os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
        }
        if endpoint_url:
            s3_options["endpoint_url"] = endpoint_url
            s3_options["config"] = Config(s3={"addressing_style": "path"})

        s3_client = boto3.client("s3", **s3_options)
        cleanup.callback(s3_client.close)
        logger.info("Checking object-storage buckets...")
        for bucket in (VIDEO_CHUNKS_BUCKET, VIDEO_ASSEMBLED_BUCKET):
            _ensure_bucket(s3_client, bucket)

        storage = S3ObjectStorage(endpoint_url=endpoint_url)
        cleanup.callback(storage.close)

        consumer = Consumer(
            {
                "bootstrap.servers": BOOTSTRAP_SERVERS,
                "group.id": f"{topic}.consumer",
                "auto.offset.reset": "earliest",
            }
        )
        cleanup.callback(consumer.close)
        consumer.subscribe([topic])
        logger.info("Waiting for the Kafka consumer to join the topic...")
        _wait_for_assignment(consumer)
        logger.info("Consumer ready; starting video upload.")

        video_consumer = VideoConsumer(storage=storage)
        cleanup.callback(video_consumer.close)

        video_id = VideoProducer(storage=storage).send_video(
            source_path,
            topic=topic,
        )
        cleanup.callback(_delete_video_objects, s3_client, video_id)

        logger.info("Producer finished; waiting for the consumer to assemble the video.")
        _consume_video(consumer, video_consumer, video_id, total_events)
        logger.info("Downloading assembled video and verifying its checksum...")
        _write_verified_output(storage, video_id, source_path, output_path)

        logger.info("Cleaning up the temporary topic and object-storage data...")

    logger.info("Sent and received: %s", source_path.name)
    logger.info("Verified output: %s", output_path.name)
    logger.info("Demo 2 passed: the received video matches the source.")


if __name__ == "__main__":
    main()
