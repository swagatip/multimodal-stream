import logging
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import cast

from multimodal_stream.config import VIDEO_ASSEMBLED_BUCKET
from multimodal_stream.storage.object_storage import ObjectStorage
from multimodal_stream.storage.s3_object_storage import S3ObjectStorage
from multimodal_stream.video.message_types import (
    VideoChunkMessage,
    VideoCompletedMessage,
)
from multimodal_stream.video.video_assembler import VideoAssembler
from multimodal_stream.video.video_data_types import VideoChunk
from multimodal_stream.video.video_metadata_processor import (
    ChunkErrorCode,
    VideoChunkCollection,
    VideoCompletedErrorCode,
    VideoMetadataProcessor,
)

logger = logging.getLogger(__name__)


class VideoConsumer:
    def __init__(
        self,
        storage: ObjectStorage | None = None,
        assembler: VideoAssembler | None = None,
    ) -> None:
        self._owned_storage: S3ObjectStorage | None = None
        if storage is None:
            self._owned_storage = S3ObjectStorage()
            self._storage: ObjectStorage = self._owned_storage
        else:
            self._storage = storage
        self._assembler = assembler if assembler is not None else VideoAssembler()
        self._metadata_processor = VideoMetadataProcessor()
        self._video_chunks: dict[str, VideoChunkCollection] = {}

    def close(self) -> None:
        if self._owned_storage is not None:
            self._owned_storage.close()
            self._owned_storage = None

    def handle_event(self, payload: dict[str, object]) -> bool:
        event_type = payload.get("event_type")
        if event_type == "video.chunk":
            self._handle_video_chunk(payload)
            return True
        if event_type == "video.completed":
            self._handle_video_completed(payload)
            return True
        return False

    def _handle_video_chunk(self, payload: dict[str, object]) -> None:
        error_code = self._metadata_processor.is_video_chunk_metadata_valid(
            payload,
            self._video_chunks,
        )
        if error_code is not None:
            error_context: dict[str, object] = {}
            for field in ("event_id", "video_id", "chunk_index"):
                value = payload.get(field)
                if isinstance(value, str) or (
                    isinstance(value, int) and not isinstance(value, bool)
                ):
                    error_context[field] = value

            if error_code is ChunkErrorCode.MISSING_REQUIRED_FIELDS:
                error_context["missing_fields"] = sorted(
                    VideoChunkMessage.__required_keys__.difference(payload)
                )
            logger.error(
                "Ignoring video chunk metadata: code=%s context=%r",
                error_code.value,
                error_context,
            )
            return

        chunk_message = cast(VideoChunkMessage, payload)
        video_id = chunk_message["video_id"]
        chunk_index = chunk_message["chunk_index"]
        chunk_count = chunk_message["chunk_count"]
        video_metadata = self._extract_or_create_video_metadata(video_id, chunk_count)

        if chunk_index in video_metadata["chunks"]:
            logger.info("Ignoring duplicate video chunk metadata: video_id=%s chunk_index=%d.",
                video_id, chunk_index)
            return

        video_metadata["chunks"][chunk_index] = dict(chunk_message)
        logger.info("Received video chunk metadata: %s", payload)

    def _extract_or_create_video_metadata(
        self,
        video_id: str,
        chunk_count: int,
    ) -> VideoChunkCollection:
        video_metadata = self._video_chunks.get(video_id)
        if video_metadata is not None:
            return video_metadata

        video_metadata = {
            "chunk_count": chunk_count,
            "chunks": {},
        }
        self._video_chunks[video_id] = video_metadata
        return video_metadata

    def _handle_video_completed(self, payload: dict[str, object]) -> None:
        validation_error = self._metadata_processor.is_video_completed_metadata_valid(
            payload,
            self._video_chunks,
        )
        if validation_error is not None:
            error_code, error_details = validation_error
            self._log_video_completed_error(error_code, payload, error_details)
            return

        valid_message = cast(VideoCompletedMessage, payload)
        video_id = valid_message["video_id"]
        logger.info("Received video completed metadata: %s", payload)

        chunks = self._fetch_video_chunks(
            video_id,
            valid_message["chunk_count"],
        )

        with TemporaryDirectory() as temporary_directory:
            output_path = Path(temporary_directory) / "assembled-video"
            assembled_path = self._assembler.stitch_chunks(
                chunks,
                output_path,
                expected_size_bytes=valid_message["total_size_bytes"],
                expected_sha256=valid_message["sha256"],
                expected_chunk_count=valid_message["chunk_count"],
            )
            logger.info(
                "Video with video_id=%s was assembled",
                video_id,
            )
            object_key = f"videos/{video_id}/{valid_message['file_name']}"
            self._storage.put_object(
                VIDEO_ASSEMBLED_BUCKET,
                object_key,
                assembled_path.read_bytes(),
                content_type=valid_message["content_type"],
            )
            logger.info(
                "Video with video_id=%s was successfully stored at "
                "bucket=%s object_key=%s",
                video_id,
                VIDEO_ASSEMBLED_BUCKET,
                object_key,
            )

        self._video_chunks.pop(video_id, None)

    def _fetch_video_chunks(
        self,
        video_id: str,
        chunk_count: int,
    ) -> list[VideoChunk]:
        video_metadata = self._video_chunks.get(video_id)
        if video_metadata is None:
            return []

        chunks: list[VideoChunk] = []
        for chunk_index in range(chunk_count):
            chunk_metadata = cast(
                VideoChunkMessage,
                video_metadata["chunks"][chunk_index],
            )
            chunk_data = self._storage.get_object(
                chunk_metadata["bucket"],
                chunk_metadata["object_key"],
            )
            chunks.append(
                VideoChunk(
                    chunk_index=chunk_metadata["chunk_index"],
                    chunk_count=chunk_metadata["chunk_count"],
                    offset_bytes=chunk_metadata["offset_bytes"],
                    data=chunk_data,
                    sha256=chunk_metadata["sha256"],
                )
            )
        return chunks

    @staticmethod
    def _log_video_completed_error(
        error_code: VideoCompletedErrorCode,
        payload: dict[str, object],
        details: dict[str, object] | None = None,
    ) -> None:
        error_context: dict[str, object] = {}
        for field in ("event_id", "video_id", "chunk_count", "total_size_bytes"):
            value = payload.get(field)
            if isinstance(value, str) or (
                isinstance(value, int) and not isinstance(value, bool)
            ):
                error_context[field] = value

        if details is not None:
            error_context.update(details)

        logger.error(
            "Ignoring video completed metadata: code=%s context=%r",
            error_code.value,
            error_context,
        )
