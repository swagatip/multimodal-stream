import logging
from enum import Enum
from typing import TypedDict, cast

from multimodal_stream.video.message_types import VideoChunkMessage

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


class _VideoChunkCollection(TypedDict):
    chunk_count: int
    chunks: dict[int, dict[str, object]]


class VideoConsumer:
    def __init__(self) -> None:
        self._video_chunks: dict[str, _VideoChunkCollection] = {}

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
        logger.info("Received video completed metadata: %s", payload)
        video_id = payload.get("video_id")
        if isinstance(video_id, str):
            # TODO add logic to process the event and stitch the chunks

            self._video_chunks.pop(video_id, None)
