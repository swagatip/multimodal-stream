import logging
from enum import Enum
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TypedDict, cast

from multimodal_stream.config import VIDEO_ASSEMBLED_BUCKET
from multimodal_stream.storage.object_storage import ObjectStorage
from multimodal_stream.storage.s3_object_storage import S3ObjectStorage
from multimodal_stream.video.message_types import (
    VideoChunkMessage,
    VideoCompletedMessage,
)
from multimodal_stream.video.video_assembler import VideoAssembler
from multimodal_stream.video.video_data_types import VideoChunk

logger = logging.getLogger(__name__)


class ChunkErrorCode(str, Enum):
    MISSING_REQUIRED_FIELDS = "missing_required_fields"
    UNSUPPORTED_SCHEMA_VERSION = "unsupported_schema_version"
    INVALID_EVENT_TYPE = "invalid_event_type"
    INVALID_EVENT_ID = "invalid_event_id"
    INVALID_VIDEO_ID = "invalid_video_id"
    INVALID_CREATED_AT = "invalid_created_at"
    INVALID_CHUNK_INDEX = "invalid_chunk_index"
    INVALID_CHUNK_COUNT = "invalid_chunk_count"
    CHUNK_INDEX_OUT_OF_RANGE = "chunk_index_out_of_range"
    INVALID_BUCKET = "invalid_bucket"
    INVALID_OBJECT_KEY = "invalid_object_key"
    INVALID_OFFSET_BYTES = "invalid_offset_bytes"
    INVALID_SIZE_BYTES = "invalid_size_bytes"
    INVALID_SHA256 = "invalid_sha256"
    INCONSISTENT_CHUNK_COUNT = "inconsistent_chunk_count"
    CONFLICTING_DUPLICATE = "conflicting_duplicate"


class VideoCompletedErrorCode(str, Enum):
    MISSING_REQUIRED_FIELDS = "missing_required_fields"
    UNSUPPORTED_SCHEMA_VERSION = "unsupported_schema_version"
    INVALID_EVENT_TYPE = "invalid_event_type"
    INVALID_EVENT_ID = "invalid_event_id"
    INVALID_VIDEO_ID = "invalid_video_id"
    INVALID_CREATED_AT = "invalid_created_at"
    INVALID_FILE_NAME = "invalid_file_name"
    INVALID_CONTENT_TYPE = "invalid_content_type"
    INVALID_TOTAL_SIZE_BYTES = "invalid_total_size_bytes"
    INVALID_CHUNK_COUNT = "invalid_chunk_count"
    INVALID_SHA256 = "invalid_sha256"
    INCONSISTENT_VIDEO_SIZE = "inconsistent_video_size"
    UNEXPECTED_CHUNK_METADATA = "unexpected_chunk_metadata"
    MISSING_CHUNK_METADATA = "missing_chunk_metadata"
    INCONSISTENT_CHUNK_COUNT = "inconsistent_chunk_count"
    MISSING_CHUNK_INDEX = "missing_chunk_index"
    INVALID_CHUNK_OFFSET = "invalid_chunk_offset"
    INCONSISTENT_TOTAL_SIZE = "inconsistent_total_size"


class _VideoChunkCollection(TypedDict):
    chunk_count: int
    chunks: dict[int, dict[str, object]]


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
        self._video_chunks: dict[str, _VideoChunkCollection] = {}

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
        error_code = self._is_metadata_valid(payload)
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
    ) -> _VideoChunkCollection:
        video_metadata = self._video_chunks.get(video_id)
        if video_metadata is not None:
            return video_metadata

        video_metadata = {
            "chunk_count": chunk_count,
            "chunks": {},
        }
        self._video_chunks[video_id] = video_metadata
        return video_metadata

    def _is_metadata_valid(
        self,
        payload: dict[str, object],
    ) -> ChunkErrorCode | None:
        if VideoChunkMessage.__required_keys__.difference(payload):
            return ChunkErrorCode.MISSING_REQUIRED_FIELDS

        schema_version = payload["schema_version"]
        if (
            not isinstance(schema_version, int)
            or isinstance(schema_version, bool)
            or schema_version != 1
        ):
            return ChunkErrorCode.UNSUPPORTED_SCHEMA_VERSION

        if payload["event_type"] != "video.chunk":
            return ChunkErrorCode.INVALID_EVENT_TYPE

        for field, error_code in (
            ("event_id", ChunkErrorCode.INVALID_EVENT_ID),
            ("video_id", ChunkErrorCode.INVALID_VIDEO_ID),
            ("created_at", ChunkErrorCode.INVALID_CREATED_AT),
            ("bucket", ChunkErrorCode.INVALID_BUCKET),
            ("object_key", ChunkErrorCode.INVALID_OBJECT_KEY),
        ):
            value = payload[field]
            if not isinstance(value, str) or not value:
                return error_code

        chunk_index = payload["chunk_index"]
        if (
            not isinstance(chunk_index, int)
            or isinstance(chunk_index, bool)
            or chunk_index < 0
        ):
            return ChunkErrorCode.INVALID_CHUNK_INDEX

        chunk_count = payload["chunk_count"]
        if (
            not isinstance(chunk_count, int)
            or isinstance(chunk_count, bool)
            or chunk_count <= 0
        ):
            return ChunkErrorCode.INVALID_CHUNK_COUNT

        if chunk_index >= chunk_count:
            return ChunkErrorCode.CHUNK_INDEX_OUT_OF_RANGE

        offset_bytes = payload["offset_bytes"]
        if (
            not isinstance(offset_bytes, int)
            or isinstance(offset_bytes, bool)
            or offset_bytes < 0
        ):
            return ChunkErrorCode.INVALID_OFFSET_BYTES

        size_bytes = payload["size_bytes"]
        if (
            not isinstance(size_bytes, int)
            or isinstance(size_bytes, bool)
            or size_bytes <= 0
        ):
            return ChunkErrorCode.INVALID_SIZE_BYTES

        sha256 = payload["sha256"]
        if not isinstance(sha256, str) or len(sha256) != 64 or any(
            character not in "0123456789abcdefABCDEF" for character in sha256
        ):
            return ChunkErrorCode.INVALID_SHA256

        video_id = payload["video_id"]
        video_metadata = self._video_chunks.get(video_id)
        if video_metadata is None:
            return None

        if video_metadata["chunk_count"] != chunk_count:
            return ChunkErrorCode.INCONSISTENT_CHUNK_COUNT

        existing_chunk = video_metadata["chunks"].get(chunk_index)
        if existing_chunk is not None and existing_chunk != payload:
            return ChunkErrorCode.CONFLICTING_DUPLICATE

        return None

    def _handle_video_completed(self, payload: dict[str, object]) -> None:
        validation_error = self._is_video_completed_metadata_valid(payload)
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

    def _is_video_completed_metadata_valid(
        self,
        payload: dict[str, object],
    ) -> tuple[VideoCompletedErrorCode, dict[str, object]] | None:
        missing_fields = VideoCompletedMessage.__required_keys__.difference(payload)
        if missing_fields:
            return (
                VideoCompletedErrorCode.MISSING_REQUIRED_FIELDS,
                {"missing_fields": sorted(missing_fields)},
            )

        schema_version = payload["schema_version"]
        if (
            not isinstance(schema_version, int)
            or isinstance(schema_version, bool)
            or schema_version != 1
        ):
            return VideoCompletedErrorCode.UNSUPPORTED_SCHEMA_VERSION, {}

        if payload["event_type"] != "video.completed":
            return VideoCompletedErrorCode.INVALID_EVENT_TYPE, {}

        for field, error_code in (
            ("event_id", VideoCompletedErrorCode.INVALID_EVENT_ID),
            ("video_id", VideoCompletedErrorCode.INVALID_VIDEO_ID),
            ("created_at", VideoCompletedErrorCode.INVALID_CREATED_AT),
            ("file_name", VideoCompletedErrorCode.INVALID_FILE_NAME),
            ("content_type", VideoCompletedErrorCode.INVALID_CONTENT_TYPE),
        ):
            value = payload[field]
            if not isinstance(value, str) or not value:
                return error_code, {}

        total_size_bytes = payload["total_size_bytes"]
        if (
            not isinstance(total_size_bytes, int)
            or isinstance(total_size_bytes, bool)
            or total_size_bytes < 0
        ):
            return VideoCompletedErrorCode.INVALID_TOTAL_SIZE_BYTES, {}

        chunk_count = payload["chunk_count"]
        if (
            not isinstance(chunk_count, int)
            or isinstance(chunk_count, bool)
            or chunk_count < 0
        ):
            return VideoCompletedErrorCode.INVALID_CHUNK_COUNT, {}

        if (chunk_count == 0) != (total_size_bytes == 0):
            return VideoCompletedErrorCode.INCONSISTENT_VIDEO_SIZE, {}

        sha256 = payload["sha256"]
        if not isinstance(sha256, str) or len(sha256) != 64 or any(
            character not in "0123456789abcdefABCDEF" for character in sha256
        ):
            return VideoCompletedErrorCode.INVALID_SHA256, {}

        completed_message = cast(VideoCompletedMessage, payload)
        video_id = completed_message["video_id"]
        video_metadata = self._video_chunks.get(video_id)

        if chunk_count == 0:
            if video_metadata is not None:
                return VideoCompletedErrorCode.UNEXPECTED_CHUNK_METADATA, {}
            return None

        if video_metadata is None:
            return VideoCompletedErrorCode.MISSING_CHUNK_METADATA, {}

        if video_metadata["chunk_count"] != chunk_count:
            return (
                VideoCompletedErrorCode.INCONSISTENT_CHUNK_COUNT,
                {"stored_chunk_count": video_metadata["chunk_count"]},
            )

        missing_chunk_indexes = sorted(
            set(range(chunk_count)).difference(video_metadata["chunks"])
        )
        if missing_chunk_indexes:
            return (
                VideoCompletedErrorCode.MISSING_CHUNK_INDEX,
                {"missing_chunk_indexes": missing_chunk_indexes},
            )

        assembled_size_bytes = 0
        for chunk_index in range(chunk_count):
            chunk = cast(
                VideoChunkMessage,
                video_metadata["chunks"][chunk_index],
            )
            if chunk["offset_bytes"] != assembled_size_bytes:
                return (
                    VideoCompletedErrorCode.INVALID_CHUNK_OFFSET,
                    {
                        "chunk_index": chunk_index,
                        "expected_offset_bytes": assembled_size_bytes,
                        "actual_offset_bytes": chunk["offset_bytes"],
                    },
                )
            assembled_size_bytes += chunk["size_bytes"]

        if assembled_size_bytes != total_size_bytes:
            return (
                VideoCompletedErrorCode.INCONSISTENT_TOTAL_SIZE,
                {
                    "expected_total_size_bytes": total_size_bytes,
                    "actual_total_size_bytes": assembled_size_bytes,
                },
            )

        return None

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
