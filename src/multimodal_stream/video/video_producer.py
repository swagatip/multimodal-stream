import hashlib
import json
import logging
import mimetypes
import random
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable
from uuid import uuid4

import botocore.exceptions
from confluent_kafka import KafkaError, KafkaException

from multimodal_stream.config import VIDEO_CHUNKS_BUCKET
from multimodal_stream.producer import KafkaDeliveryError, TOPIC, MessageProducer
from multimodal_stream.storage.object_storage import ObjectStorage
from multimodal_stream.storage.s3_object_storage import S3ObjectStorage
from multimodal_stream.video.message_types import (
    VideoChunkMessage,
    VideoCompletedMessage,
)
from multimodal_stream.video.video_chunker import VideoChunker
from multimodal_stream.video.video_data_types import VideoChunk

logger = logging.getLogger(__name__)

MAX_OPERATION_ATTEMPTS = 3
RETRY_BASE_DELAY_SECONDS = 0.25
RETRY_MAX_DELAY_SECONDS = 5.0
EVENT_PROGRESS_LOG_INTERVAL = 32
RETRYABLE_S3_ERROR_CODES = {
    "InternalError",
    "RequestTimeout",
    "RequestTimeoutException",
    "ServiceUnavailable",
    "SlowDown",
    "Throttling",
    "ThrottlingException",
}


class VideoSendError(RuntimeError):
    def __init__(
        self,
        video_id: str,
        operation: str,
        chunk_index: int | None,
        attempts: int,
    ) -> None:
        self.video_id = video_id
        self.operation = operation
        self.chunk_index = chunk_index
        self.attempts = attempts
        chunk_context = (
            f", chunk_index={chunk_index}" if chunk_index is not None else ""
        )
        super().__init__(
            f"Video {video_id} failed during {operation}{chunk_context} "
            f"after {attempts} attempt(s)."
        )


class VideoProducer:
    UPLOAD_CHUNK_OPERATION = "upload chunk to object storage"

    def __init__(
        self,
        message_producer: MessageProducer | None = None,
        storage: ObjectStorage | None = None,
        chunker: VideoChunker | None = None,
    ) -> None:
        self._message_producer = (
            message_producer if message_producer is not None else MessageProducer()
        )
        self._storage = storage if storage is not None else S3ObjectStorage()
        self._chunker = chunker if chunker is not None else VideoChunker()

    def send_video(self, video_path: Path, topic: str = TOPIC) -> str:
        video_path = Path(video_path)
        video_id = uuid4().hex
        full_sha256 = hashlib.sha256()
        total_size_bytes = 0
        chunk_count = 0
        debug_progress_enabled = logger.isEnabledFor(logging.DEBUG)
        events_sent = 0
        total_event_count = 1

        for chunk in self._chunker.create_chunks(video_path):
            if debug_progress_enabled:
                total_event_count = chunk.chunk_count + 1
            self._send_video_chunk(video_id, chunk, topic)
            if debug_progress_enabled:
                events_sent += 1
            full_sha256.update(chunk.data)
            total_size_bytes += chunk.size_bytes
            chunk_count += 1
            if (debug_progress_enabled and events_sent % EVENT_PROGRESS_LOG_INTERVAL == 0):
                logger.debug(
                    "Video events sent: video_id=%s sent_events=%d total_events=%d",
                    video_id,
                    events_sent,
                    total_event_count,
                )

        self._send_video_completed(
            video_id,
            video_path,
            total_size_bytes,
            full_sha256.hexdigest(),
            chunk_count,
            topic,
        )
        
        if debug_progress_enabled:
            events_sent += 1
            logger.debug(
                "Video events sent: video_id=%s sent_events=%d total_events=%d",
                video_id,
                events_sent,
                total_event_count,
            )
        return video_id

    def _send_video_chunk(
        self,
        video_id: str,
        chunk: VideoChunk,
        topic: str,
    ) -> None:
        object_key = f"videos/{video_id}/chunks/{chunk.chunk_index:06d}"
        self._retry_operation(
            lambda: self._storage.put_object(
                VIDEO_CHUNKS_BUCKET,
                object_key,
                chunk.data,
            ),
            video_id,
            self.UPLOAD_CHUNK_OPERATION,
            chunk.chunk_index,
        )

        event: VideoChunkMessage = {
            "schema_version": 1,
            "event_type": "video.chunk",
            "event_id": uuid4().hex,
            "video_id": video_id,
            "created_at": self._utc_now(),
            "chunk_index": chunk.chunk_index,
            "chunk_count": chunk.chunk_count,
            "bucket": VIDEO_CHUNKS_BUCKET,
            "object_key": object_key,
            "offset_bytes": chunk.offset_bytes,
            "size_bytes": chunk.size_bytes,
            "sha256": chunk.sha256,
        }
        self._send_event(event, topic, video_id, chunk.chunk_index)

    def _send_video_completed(
        self,
        video_id: str,
        video_path: Path,
        total_size_bytes: int,
        sha256: str,
        chunk_count: int,
        topic: str,
    ) -> None:
        content_type = mimetypes.guess_type(video_path.name)[0]
        event: VideoCompletedMessage = {
            "schema_version": 1,
            "event_type": "video.completed",
            "event_id": uuid4().hex,
            "video_id": video_id,
            "created_at": self._utc_now(),
            "file_name": video_path.name,
            "content_type": content_type or "application/octet-stream",
            "total_size_bytes": total_size_bytes,
            "sha256": sha256,
            "chunk_count": chunk_count,
        }
        self._send_event(event, topic, video_id)

    def _send_event(
        self,
        event: VideoChunkMessage | VideoCompletedMessage,
        topic: str,
        key: str,
        chunk_index: int | None = None,
    ) -> None:
        payload = json.dumps(event, separators=(",", ":")).encode("utf-8")
        self._retry_operation(
            lambda: self._message_producer.send_payload(payload, topic, key=key),
            key,
            f"publish {event['event_type']} event",
            chunk_index,
        )
        
    @staticmethod
    def _is_retryable(error: Exception) -> bool:
        if isinstance(error, KafkaDeliveryError):
            return error.retriable

        if isinstance(error, KafkaException):
            return any(
                isinstance(kafka_error, KafkaError) and kafka_error.retriable()
                for kafka_error in error.args
            )

        if isinstance(error, (BufferError, TimeoutError)):
            return True

        if isinstance(error, botocore.exceptions.ClientError):
            response = error.response
            error_code = response.get("Error", {}).get("Code")
            status_code = response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            return (
                error_code in RETRYABLE_S3_ERROR_CODES
                or status_code in {408, 429}
                or (isinstance(status_code, int) and status_code >= 500)
            )

        return isinstance(
            error,
            (
                botocore.exceptions.ConnectionClosedError,
                botocore.exceptions.ConnectTimeoutError,
                botocore.exceptions.EndpointConnectionError,
                botocore.exceptions.HTTPClientError,
                botocore.exceptions.ReadTimeoutError,
            ),
        )

    def _retry_operation(
        self,
        operation: Callable[[], None],
        video_id: str,
        operation_name: str,
        chunk_index: int | None = None,
    ) -> None:
        for attempt in range(1, MAX_OPERATION_ATTEMPTS + 1):
            try:
                operation()
                return
            except Exception as error:
                retryable = self._is_retryable(error)
                if not retryable or attempt == MAX_OPERATION_ATTEMPTS:
                    logger.error(
                        "Video operation failed: video_id=%s operation=%s "
                        "chunk_index=%s attempts=%d retryable=%s",
                        video_id,
                        operation_name,
                        chunk_index,
                        attempt,
                        retryable,
                        exc_info=True,
                    )
                    raise VideoSendError(
                        video_id,
                        operation_name,
                        chunk_index,
                        attempt,
                    ) from error

                delay_ceiling = min(
                    RETRY_MAX_DELAY_SECONDS,
                    RETRY_BASE_DELAY_SECONDS * (2 ** (attempt - 1)),
                )
                delay = random.uniform(0, delay_ceiling)
                logger.warning(
                    "Retrying video operation: video_id=%s operation=%s "
                    "chunk_index=%s attempt=%d/%d delay_seconds=%.3f error=%s",
                    video_id,
                    operation_name,
                    chunk_index,
                    attempt,
                    MAX_OPERATION_ATTEMPTS,
                    delay,
                    error,
                )
                time.sleep(delay)

    @staticmethod
    def _utc_now() -> str:
        return datetime.now(timezone.utc).isoformat()
